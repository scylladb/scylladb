#!/usr/bin/env python3

import os
import glob
import json
import sys
import time
import secrets
import shutil
import signal
import subprocess
import atexit
import ctypes
import requests

# run_with_temporary_dir() is a utility function for running a process, such
# as Scylla and Cassandra, inside its own new temporary directory,
# and ensure that on exit for any reason - success, failure, signal or
# exception - the subprocess is killed and its temporary directory is deleted.
#
# The parameter to run_with_temporary_dir() is a function which receives the
# new process id and the new temporary directory's path, and builds the
# command line to run and map of extra environment variables. This function
# can put files in the directory (which already exists when it is called).
# See below the example run_scylla_cmd.

# The children of this script - the tested server and pytest - each run in
# their own session (see os.setsid() below), so they don't get the signals
# sent to this script's process group. cleanup_all() below kills them when
# this script exits normally, on an exception, or on SIGTERM or SIGHUP. But
# if this script is killed with SIGKILL (e.g., by a timeout of whatever ran
# it, or by the OOM killer), cleanup_all() can't run, and the children would
# keep running forever - a Scylla process, or a Cassandra Docker container
# with its "docker run" client. So each child calls die_with_parent() right
# after the fork, which asks the kernel to send it a SIGTERM when this
# script dies, however it dies. parent_pid is this script's process id: if
# it already died before the request, the child exits.
PR_SET_PDEATHSIG = 1
def die_with_parent(parent_pid):
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.prctl(PR_SET_PDEATHSIG, signal.SIGTERM) != 0:
        return
    if os.getppid() != parent_pid:
        os._exit(1)

def pid_to_dir(pid):
    return os.path.join(os.getenv('TMPDIR', '/tmp'), 'scylla-test-'+str(pid))

def run_with_generated_dir(run_cmd_generator, run_dir_generator):
    global run_with_temporary_dir_pids
    global run_pytest_pids
    # Below, there is a small time window, after we fork and the child
    # started running but before we save this child's process id in
    # run_with_temporary_dir_pids. In that small time window, a signal may
    # kill the parent process but not cleanup the child. So we use sigmask
    # to postpone signal delivery during that time window:
    mask = signal.pthread_sigmask(signal.SIG_BLOCK, {})
    signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGINT, signal.SIGQUIT, signal.SIGTERM})
    sys.stdout.flush()
    sys.stderr.flush()
    parent_pid = os.getpid()
    pid = os.fork()
    if pid == 0:
        # Child
        die_with_parent(parent_pid)
        run_with_temporary_dir_pids = set() # no children to clean up on child
        run_pytest_pids = set()
        pid = os.getpid()
        dir = run_dir_generator(pid)
        (cmd, env) = run_cmd_generator(pid, dir)
        # redirect stdout and stderr to log file, as in a shell's >log 2>&1:
        log = os.path.join(dir, 'log')
        fd = os.open(log, os.O_WRONLY | os.O_CREAT | os.O_APPEND, mode=0o666)
        sys.stdout.flush()
        os.close(1)
        os.dup2(fd, 1)
        sys.stderr.flush()
        os.close(2)
        os.dup2(fd, 2)
        # Detach child from parent's "session", so that a SIGINT will be
        # delivered just to the parent, not to the child. Instead, the parent
        # will eventually deliver a SIGKILL as part of cleanup_all().
        os.setsid()
        # The child got the blocked signals of the parent (see above), and
        # execve keeps them blocked. Unblock them, else the SIGTERM of
        # die_with_parent() stays pending in a program that does not unblock
        # it itself, such as /bin/sh. With the default action, a signal that
        # is already pending ends the child here. For SIGINT, the handler of
        # Python would instead raise KeyboardInterrupt, and the child would
        # continue as a second copy of this script.
        for sig in [signal.SIGTERM, signal.SIGHUP, signal.SIGINT]:
            signal.signal(sig, signal.SIG_DFL)
        signal.pthread_sigmask(signal.SIG_SETMASK, mask)
        os.execve(cmd[0], cmd, dict(os.environ, **env))
        # execve will not return. If it cannot run the program, it will raise
        # an exception.
    # Parent
    run_with_temporary_dir_pids.add(pid)
    signal.pthread_sigmask(signal.SIG_SETMASK, mask)
    return pid

def make_new_tempdir(pid):
    dir = pid_to_dir(pid)
    os.mkdir(dir)
    return dir

def run_with_temporary_dir(run_cmd_generator):
    return run_with_generated_dir(run_cmd_generator, make_new_tempdir)

def restart_with_dir(old_pid, run_cmd_generator, dir):
    try:
        os.killpg(old_pid, 2)
        os.waitpid(old_pid, 0)
    except ProcessLookupError:
        pass

    scylla_link = os.path.join(dir, 'test_scylla')
    os.unlink(scylla_link)
    return run_with_generated_dir(run_cmd_generator, lambda pid : dir)

# run_with_temporary_dir_pids is a set of process ids previously created
# by run_with_temporary_dir(). On exit, the processes listed here are
# cleaned up. Note that there is a known mapping (pid_to_dir()) from each
# pid to the temporary directory - which will also be removed.
run_with_temporary_dir_pids = set()

# killpg_retry() behaves like killpg() (kill process-group), excepts that
# after trying the given signal (sig), if the main process (pid) doesn't
# exit within a given timeout, it is killed again with SIGKILL. In any case,
# the other processes in the process group besides pid itself are killed
# with SIGKILL at the end.
def killpg_retry(pid, sig, timeout):
    os.killpg(pid, sig)
    deadline = time.time() + timeout
    sleeptime = 0.01
    while time.time() < deadline:
        # To check if the process died, we need to first get rid of the
        # zombie (if it exists) with waitpid, and then check if the process
        # still exists, with kill.
        try:
            os.waitpid(pid, os.WNOHANG)
            os.kill(pid, 0)
        except (ProcessLookupError, ChildProcessError):
            # The process is dead, we're done. But just in case the process
            # itself is dead but other processes in its process group survived,
            # kill them all again with SIGKILL.
            try:
                os.killpg(pid, signal.SIGKILL)
            except (ProcessLookupError, ChildProcessError):
                pass
            return
        time.sleep(sleeptime)
        sleeptime = sleeptime * 2
    # The gentle signal didn't work (or didn't work quickly enough).
    # Fall back to killing with SIGKILL, that is guaranteed to work.
    try:
        os.killpg(pid, signal.SIGKILL)
    except (ProcessLookupError, ChildProcessError):
        pass

# abort_run_with_temporary_dir() kills a process started earlier by
# run_with_temporary_directory, and and removes its temporary directory.
# Currently, the log file is opened and returned so the caller can show
# it to the standard output even after the directory is removed. In the
# future we may want to change this - and save the log somewhere instead
# of copying it to stdout.
def abort_run_with_dir(pid, tmpdir):
    try:
        # We can use os.killpg(pid, signal.SIGKILL) to always kill Scylla
        # immediately with SIGKILL, but trying SIGTERM first has a tiny
        # overhead (0.02 seconds), and allows testing the shutdown path
        # and flushing test-coverage data in a coverage run.
        killpg_retry(pid, signal.SIGTERM, 10)
        os.waitpid(pid, 0) # don't leave an annoying zombie
    except (ProcessLookupError, ChildProcessError):
        pass
    # We want to read tmpdir/log to stdout, but if stdout is piped, this can
    # take a long time and be interrupted. We don't want the rmtree() below
    # to not happen in that case. So we need to open the log file first,
    # delete the directory (the open file will not be really deleted unti we
    # close it) - and only then start showing the log file.
    f = open(os.path.join(tmpdir, 'log'), 'rb')
    # Be paranoid about rmtree accidentally removing the entire disk...
    # TODO: check tmpdir is actually in TMPDIR and refuse to remove it
    # if not.
    if tmpdir != '/':
        shutil.rmtree(tmpdir)
    return f

def abort_run_with_temporary_dir(pid):
    return abort_run_with_dir(pid, pid_to_dir(pid))

if omit_scylla_output := "--omit-scylla-output" in sys.argv:
    sys.argv.remove("--omit-scylla-output")  # don't pass this option to pytest
summary=''
run_pytest_pids = set()

def cleanup_all():
    global omit_scylla_output
    global summary
    global run_with_temporary_dir_pids
    global run_pytest_pids
    # Kill pytest first, before killing the tested server, so we don't
    # continue to get a barrage of errors when the test runs with the
    # server killed.
    for pid in run_pytest_pids:
        try:
            os.killpg(pid, 9)
            os.waitpid(pid, 0) # don't leave an annoying zombie
        except (ProcessLookupError, ChildProcessError):
            # ProcessLookupError: nothing is left in pytest's process group.
            # ChildProcessError: run_pytest() already waited for pytest, but
            # the group still had processes (e.g., a subprocess some test
            # started and didn't wait for). We must not let this stop us
            # from killing the servers below.
            pass
    for pid in run_with_temporary_dir_pids:
        f = abort_run_with_temporary_dir(pid)
        if not omit_scylla_output:
            print('\nSubprocess output:\n')
            sys.stdout.flush()
            shutil.copyfileobj(f, sys.stdout.buffer)
        f.close()
    print(summary)

# We run the cleanup_all() function on exit for any reason - successful finish
# of the script, an uncaught exception, or a signal. It ensures that the
# subprocesses (e.g., Scylla) is killed and its temporary storage directory
# is deleted. It also shows the subprocesses's output log.
atexit.register(cleanup_all)

# If Python doesn't catch a particular signal, the atexit handler will not
# get called. By default SIGINT is caught, but SIGTERM and SIGHUP are not,
# so let's catch them explicitly:
for sig in [signal.SIGTERM, signal.SIGHUP]:
    signal.signal(sig, lambda sig, frame:
        sys.exit(f'Received signal {signal.Signals(sig).name}. Exiting.'))

##############################

# When we run a server - e.g., Scylla or Cassandra - we want to
# have it listen on a unique IP address so it doesn't collide with other
# servers run by other concurrent tests. Luckily, Linux allows us to use any
# IP address in the range 127/8 (i.e., 127.*.*.*). If we pick an IP address
# based on the server's main process id, we know two servers will not
# get the same IP address. We avoid 127.0.*.* because CCM (a different test
# framework) assumes it will be available for it to run Scylla instances.
# 127.255.255.255 is also illegal. So we use 127.{1-254}.*.*.
# This gives us a total of 253*255*255 possible IP addresses - which is
# significantly more than /proc/sys/kernel/pid_max on any system I know.
def pid_to_ip(pid):
    bytes = pid.to_bytes(3, byteorder='big')
    return '127.' + str(bytes[0]+1) + '.' + str(bytes[1]) + '.' + str(bytes[2])

##############################

# Specific code for running *Scylla*:

import cassandra.cluster
import ssl

# Find a Scylla executable. By default, we take the build/*/scylla
# executable next to the location of this script, provided it's the
# only one that matches this wildcard, but this can be overridden
# by setting a SCYLLA environment variable:
source_path = os.path.realpath(os.path.join(__file__, '../../..'))
if source_path not in sys.path:
    sys.path.append(source_path)
from test import asan_options, ubsan_options
from test.pylib.driver_utils import merge_initial_cluster_config, safe_driver_shutdown

scylla = None
def find_scylla():
    global scylla
    global source_path
    if scylla:
        return scylla
    if os.getenv('SCYLLA'):
        scylla = os.path.abspath(os.getenv('SCYLLA'))
    else:
        scyllas = glob.glob(os.path.join(source_path, 'build/*/scylla'))
        if not scyllas:
            print("Can't find a Scylla executable in {}.\nPlease build Scylla or set SCYLLA to the path of a Scylla executable.".format(source_path))
            exit(1)
        if len(scyllas) > 1:
            print("Found several scylla executables and cannot chose one.\nPlease set SCYLLA to one of the following paths:\n{}".format('\n'.join(scyllas)))
            exit(1)
        scylla = scyllas[0]
    if not os.access(scylla, os.X_OK):
        print("Cannot execute '{}'.\nPlease set SCYLLA to the path of a Scylla executable.".format(scylla))
        exit(1)
    return scylla

# Cluster config options the Scylla started by test/cqlpy/run and
# test/alternator/run creates its cluster with, on top of
# conf/initial-cluster-config.cql. A None value drops an option of that file.
initial_cluster_config = {}

def run_scylla_cmd(pid, dir):
    ip = pid_to_ip(pid)
    print('Booting Scylla on ' + ip + ' in ' + dir + '...')
    global scylla
    global source_path
    # To make things easier for users of "killall", "top", and similar,
    # we want the Scylla executable which we run during the test to have
    # a different name from manual runs of Scylla. Unfortunately, using
    # execve() to change just argv[0] isn't good enough - because killall
    # inspects the actual executable filename in /proc/<pid>/stat. So we
    # need to name the executable differently. Luckily, using a symbolic
    # link is good enough.
    scylla_link = os.path.join(dir, 'test_scylla')
    os.symlink(scylla, scylla_link)
    # When running a Scylla build with sanitizers enabled, we should
    # configure them to fail on real errors, and ignore spurious errors.
    env = {
        'UBSAN_OPTIONS': ubsan_options(),
        'ASAN_OPTIONS': asan_options(),
    }
    cmd = [scylla_link,
        '--options-file',  source_path + '/conf/scylla.yaml',
        # api_doc_dir defaults to a path relative to the current directory,
        # which is wherever this script happened to be started from, so spell
        # it out - the same way install.sh points it at the installed copy.
        # Without it every /api-doc record the server advertises is unusable.
        '--api-doc-dir', source_path + '/api/api-doc/',
        '--developer-mode', '1',
        '--ring-delay-ms', '0',
        '--smp', '2',
        '-m', '1G',
        '--overprovisioned',
        '--max-networking-io-control-blocks=1000',
        '--unsafe-bypass-fsync', '1',
        '--kernel-page-cache=1',
        '--commitlog-use-o-dsync', '0',
        '--flush-schema-tables-after-modification=false',
        '--api-address', ip,
        '--rpc-address', ip,
        '--listen-address', ip,
        '--prometheus-address', ip,
        '--seed-provider-parameters', 'seeds=' + ip,
        '--workdir', dir,
        '--auto-snapshot', '0',
        '--skip-wait-for-gossip-to-settle', '0',
        '--logger-log-level', 'compaction=warn',
        '--logger-log-level', 'migration_manager=warn',
        # Use lower settings for some parameters to allow faster testing
        '--num-tokens', '16',
        '--query-tombstone-page-limit=1000',
        # Significantly increase default timeouts to allow running tests
        # on a very slow setup (but without network losses). Note that these
        # are server-side timeouts: The client should also avoid timing out
        # its own requests - for this reason we increase the CQL driver's
        # client-side timeout in conftest.py.
        '--range-request-timeout-in-ms', '300000',
        '--read-request-timeout-in-ms', '300000',
        '--counter-write-request-timeout-in-ms', '300000',
        '--cas-contention-timeout-in-ms', '300000',
        '--truncate-request-timeout-in-ms', '300000',
        '--write-request-timeout-in-ms', '300000',
        '--request-timeout-in-ms', '300000',
        '--user-defined-function-time-limit-ms', '1000',
        '--group0-raft-op-timeout-in-ms=300000',
        # Allow testing experimental features. Following issue #9467, we need
        # to add here specific experimental features as they are introduced.
        # Note that Alternator-specific experimental features are listed in
        # test/alternator/run.
        '--experimental-features=udf',
        '--experimental-features=views-with-tablets',
        '--experimental-features=logstor',
        '--experimental-features=strongly-consistent-tables',
        '--enable-tablets=true',
        '--enable-user-defined-functions', '1',
        # Views with tablets refuse to work if this option is not on :-(
        '--rf-rack-valid-keyspaces=1',
        # Set up authentication in order to allow testing this module
        # and other modules dependent on it: e.g. service levels
        '--authenticator', 'PasswordAuthenticator',
        '--authorizer', 'CassandraAuthorizer',
        '--auth-superuser-name=cassandra',
        # password is "cassandra"
        '--auth-superuser-salted-password=$6$x7IFjiX5VCpvNiFk$2IfjTvSyGL7zerpV.wbY7mJjaRCrJ/68dtT3UpT.sSmNYz1bPjtn3mH.kJKFvaZ2T4SbVeBijjmwGjcb83LlV/',
        '--strict-allow-filtering=true',
        '--strict-is-not-null-in-views=true',
        '--permissions-update-interval-in-ms', '100',
        '--permissions-validity-in-ms', '5',
        '--shutdown-announce-in-ms', '0',
        '--maintenance-socket=workdir',
        '--service-levels-interval-ms=500',
        '--tablets-initial-scale-factor=1',
        # Avoid unhelpful "guardrails" warnings
        '--minimum-replication-factor-warn-threshold=-1',
        # The expiration scanner's period (started for Alternator but
        # now also CQL)
        '--alternator-ttl-period-in-seconds=0.5',
        '--logstor-disk-size-in-mb=8',
        '--logstor-file-size-in-mb=4',
        # Don't waste disk space and I/O on formatting logstor files
        '--logstor-sparse-files=true',
        ]
    with open(source_path + '/conf/initial-cluster-config.cql') as f:
        statements = merge_initial_cluster_config(f.read(), initial_cluster_config)
    if statements:
        path = os.path.join(dir, 'initial-cluster-config.cql')
        with open(path, 'w') as f:
            f.write(statements)
        cmd += ['--initial-cluster-config-file', path]
    return (cmd, env)

# Same as run_scylla_cmd, just use SSL encryption for the CQL port (same
# port number as default - replacing the unencrypted server)
def run_scylla_ssl_cql_cmd(pid, dir):
    (cmd, env) = run_scylla_cmd(pid, dir)
    setup_ssl_certificate(dir)
    cmd += ['--client-encryption-options', 'enabled=true',
            '--client-encryption-options', f'keyfile={dir}/scylla.key',
            '--client-encryption-options', f'certificate={dir}/scylla.crt',
    ]
    return (cmd, env)

# Download the requested precompiled Scylla release using fetch_scylla.py,
# and cache it in a subdirectory of <source_path>/build whose name is
# the specific release actually download.
# This function returns a path of the executable to run Scylla (actually,
# a shell-script wrapper that sets the LD_LIBRARY_PATH appropriately).
def download_precompiled_scylla(release):
    import fetch_scylla
    return fetch_scylla.download_scylla(release, os.path.join(source_path, 'build'))

# Instead of run_scylla_cmd, which runs Scylla executable compiled in this
# build directory, run_precompiled_scylla_cmd runs a release of Scylla
# downloaded by fetch_precompiled_scylla:
def run_precompiled_scylla_cmd(exe, pid, dir):
    (cmd, env) = run_scylla_cmd(pid, dir)
    # run_scylla_cmd linked "test_scylla" to the built Scylla, we want to
    # link it to the wrapper script we just downloaded:
    scylla_link = os.path.join(dir, 'test_scylla')
    os.unlink(scylla_link)
    os.symlink(exe, scylla_link)
    # Unfortunately, earlier Scylla versions required different command line
    # options to run, so for some old versions we need to drop some of the
    # command line options added above in run_scylla_cmd, or add more
    # options.  We do this hard-coded for particular versions, which is
    # kind of ugly and high-maintenance :-( Maybe in the future we could
    # detect this automatically by using "--help" or something.
    version = os.path.basename(os.path.dirname(exe)).split('~')[0].split('.')
    major = [int(version[0]), int(version[1])]
    enterprise = major[0] > 2000
    if major[0] < 6 or (enterprise and major <= [2024,1]):
        cmd.remove('--enable-tablets=true')
        cmd.remove('--maintenance-socket=workdir')
        cmd.remove('--service-levels-interval-ms=500')
    if major < [5,4] or (enterprise and major <= [2023,1]):
        cmd.remove('--strict-is-not-null-in-views=true')
        cmd.remove('--minimum-replication-factor-warn-threshold=-1')
        cmd.remove('--auth-superuser-name=cassandra')
        cmd.remove('--auth-superuser-salted-password=$6$x7IFjiX5VCpvNiFk$2IfjTvSyGL7zerpV.wbY7mJjaRCrJ/68dtT3UpT.sSmNYz1bPjtn3mH.kJKFvaZ2T4SbVeBijjmwGjcb83LlV/')
    if major <= [5,1] or (enterprise and major <= [2022,2]):
        cmd.remove('--query-tombstone-page-limit=1000')
    if major <= [4,5] or (enterprise and major <= [2021,1]):
        cmd.remove('--kernel-page-cache=1')
        cmd.remove('--flush-schema-tables-after-modification=false')
        cmd.remove('--strict-allow-filtering=true')
    if major <= [6,2] or (enterprise and major < [2025,1]):
        cmd.remove('--experimental-features=views-with-tablets')
    if major <= [4,5]:
        cmd.remove('--max-networking-io-control-blocks=1000')
    if major == [5,4] or major == [2024,1]:
        cmd.append('--force-schema-commit-log=true')
    if major < [2025,1]:
        cmd.remove('--tablets-initial-scale-factor=1')
        cmd.remove('--rf-rack-valid-keyspaces=1')
    if major < [2025,2]:
        cmd.remove('--group0-raft-op-timeout-in-ms=300000')
    if major < [2026,2]:
        cmd.remove('--experimental-features=logstor')
        cmd.remove('--logstor-disk-size-in-mb=8')
        cmd.remove('--logstor-file-size-in-mb=4')
    if major < [2026,4]:
        cmd.remove('--logstor-sparse-files=true')
        # Before 2026.4 the feature turns tablet balancing off in the whole cluster.
        cmd.remove('--experimental-features=strongly-consistent-tables')
    # No release knows initial_cluster_config_file yet, nor the options in it.
    if '--initial-cluster-config-file' in cmd:
        i = cmd.index('--initial-cluster-config-file')
        del cmd[i:i+2]
    return (cmd, env)

# Get a Cluster object to connect to CQL at the given IP address (and with
# the appropriate username and password). It's important to shutdown() this
# Cluster object when done with it, otherwise we can get errors at the end
# of the run when background tasks continue to spawn futures after exit.
def get_cql_cluster(ip, ssl_context=None):
    auth_provider = cassandra.auth.PlainTextAuthProvider(username='cassandra', password='cassandra')
    return cassandra.cluster.Cluster([ip],
        auth_provider=auth_provider,
        ssl_context=ssl_context,
        # The default timeout for new connections is 5 seconds, and for
        # requests made by the control connection is 2 seconds. These should
        # have been more than enough, but in some extreme cases with a very
        # slow debug build running on a very busy machine, they may not be.
        # so let's increase them to 60 seconds. See issue #13239.
        connect_timeout = 60,
        control_connection_timeout = 60)

## Test that CQL is serving, for wait_for_services() below.
def check_cql(ip, ssl_context=None):
    try:
        cluster = get_cql_cluster(ip, ssl_context)
        cluster.connect()
        safe_driver_shutdown(cluster)
    except cassandra.cluster.NoHostAvailable:
        raise NotYetUp
    # Any other exception may indicate a problem, and is passed to the caller.
def check_ssl_cql(ip):
    ssl_context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    # PROTOCOL_TLS_CLIENT verifies the server's certificate and host name by
    # default, but Scylla here uses a self-signed certificate generated by
    # setup_ssl_certificate(), so we must disable these checks.
    ssl_context.check_hostname = False
    ssl_context.verify_mode = ssl.CERT_NONE
    check_cql(ip, ssl_context)

# Test that an HTTP server (by default the Scylla REST API) is serving.
# Can be used as a checker function with wait_for_services() below.
def check_rest_api(ip, port=10000, timeout=None):
    try:
        requests.get(f"http://{ip}:{port}/", timeout=timeout)
        # getting "/" returns error status 404 but we don't care
        # as long as the server returns it
    except (requests.exceptions.ConnectionError, requests.exceptions.Timeout):
        raise NotYetUp
    # Any other exception may indicate a problem, and is passed to the caller.

# wait_for_services() waits for scylla to finish booting successfully and
# listen to services checked by the given "checkers". Raises an exception
# if we know Scylla did not boot properly (as soon as we know - not waiting
# for a timeout).
#
# Each checker is a function which returns successfully if the service it
# checks is up, or throws an exception if it is not. If the service is not
# *yet* up, it should throw the NotYetUp exception, indicating that
# wait_for_services() should continue to retry. Any other exceptions means
# an unrecoverable error was detected, and retry would be hopeless.
#
# wait_for_services has a hard-coded timeout of 200 seconds.
class NotYetUp(Exception):
    pass
def wait_for_services(pid, checkers):
    start_time = time.time()
    ready = False
    while time.time() < start_time + 200:
        time.sleep(0.1)
        # To check if Scylla died already (i.e., failed to boot), we need
        # to first get rid of the zombie (if it exists) with waitpid, and
        # then check if the process still exists, with kill.
        try:
            os.waitpid(pid, os.WNOHANG)
            os.kill(pid, 0)
        except (ProcessLookupError, ChildProcessError):
            # Scylla is dead, we cannot recover
            break
        try:
            for checker in checkers:
                checker()
            # If all checkers passed, we're finally done
            ready = True
            break
        except NotYetUp:
            pass
    duration = str(round(time.time() - start_time, 1)) + ' seconds'
    if not ready:
        print(f'Boot failed after {duration}.')
        # Run the checkers again, not catching NotYetUp, to show exception
        # traces of which of the checks failed and how.
        os.waitpid(pid, os.WNOHANG)
        os.kill(pid, 0)
        for checker in checkers:
            checker()
    print(f'Boot successful ({duration}).')
    sys.stdout.flush()

def wait_for_cql(pid, ip):
    wait_for_services(pid, [lambda: check_cql(ip)])

##############################

# Specific code for running a *Vector Store* alongside Scylla, used by the
# "--vs" option of test/cqlpy/run and test/alternator/run.
#
# To get the vector store, do
#     git clone git@github.com:scylladb/vector-store.git
#     cargo build --release
# next to the Scylla working directory.

# The vector store runs on the same IP address as Scylla, on this port.
# Scylla is told to find it with the option that vector_store_scylla_options()
# returns.
VECTOR_STORE_PORT = 6080

def vector_store_scylla_options(ip):
    return ['--vector-store-primary-uri', f'http://{ip}:{VECTOR_STORE_PORT}']

# Find the vector-store executable. We look for it in the vector-store/
# directory next to the Scylla working directory, taking the newest built
# executable, but it can also be specified by the user by setting the
# VECTOR_STORE environment variable to the path of the executable.
def find_vector_store():
    if os.getenv('VECTOR_STORE'):
        vector_store_executable = os.path.abspath(os.getenv('VECTOR_STORE'))
    else:
        vector_store_dir = os.path.join(os.path.dirname(source_path), 'vector-store')
        vector_stores = glob.glob(os.path.join(vector_store_dir, 'target/*/vector-store'))
        if not vector_stores:
            print(f"Can't find a compiled Vector Store in {vector_store_dir}.\nPlease build Vector Store or set VECTOR_STORE to the path of a Vector Store executable.")
            exit(1)
        vector_store_executable = max(vector_stores, key=os.path.getmtime)
    if not os.access(vector_store_executable, os.X_OK):
        print(f"Cannot execute '{vector_store_executable}'.\nPlease set VECTOR_STORE to the path of a Vector Store executable.")
        exit(1)
    return vector_store_executable

# Run the vector store, connected to the Scylla running on the given IP
# address (which was started with vector_store_scylla_options(ip)). The
# vector store is run in its own temporary directory, but on the same IP
# address as Scylla (otherwise, the first of the two which we will run will
# not know where to find the second). It logs in to Scylla as the superuser
# "cassandra" which run_scylla_cmd() sets up.
def run_vector_store(ip):
    vector_store_executable = find_vector_store()
    print(f"Vector Store is: {vector_store_executable}.")
    def run_vector_store_cmd(pid, dir):
        print('Booting Vector Store on ' + ip + ' in ' + dir + '...')
        with open(f'{dir}/.password', 'w') as f:
            print('cassandra', file=f)
        env = {
            'VECTOR_STORE_URI': f'{ip}:{VECTOR_STORE_PORT}',
            'VECTOR_STORE_SCYLLADB_URI': f'{ip}:9042',
            'VECTOR_STORE_SCYLLADB_USERNAME': 'cassandra',
            'VECTOR_STORE_SCYLLADB_PASSWORD_FILE': f'{dir}/.password',
            # Reduce the vector store's default sleep intervals, to make tests
            # notice changes faster, and pass faster.
            'VECTOR_STORE_MONITOR_INDEXES_INTERVAL': '50ms',
            'VECTOR_STORE_CDC_FINE_SLEEP_INTERVAL': '50ms',
            'VECTOR_STORE_INDEX_STATUS_UPDATE_INTERVAL': '50ms',
        }
        return ([vector_store_executable], env)
    return run_with_temporary_dir(run_vector_store_cmd)


##############################

# Start an S3 server for Scylla and the tests, and return its URL. Must be called
# before Scylla is started. The server runs in the container of
# test/pylib/s3mock_server.py, so this needs podman or docker. As under test.py,
# the tests find the server through S3_SERVER_ADDRESS_FOR_TEST and
# S3_SERVER_PORT_FOR_TEST, and the bucket that the server has at start through
# S3_BUCKET_FOR_TEST. Scylla and the tests sign their requests with the key pair
# in AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY.
def run_s3_server():
    # s3mock_server imports boto3, which a run without an S3 server does not need.
    import boto3
    from test.pylib.s3mock_server import S3MockServer, create_bucket

    container_runtime = shutil.which('podman') or shutil.which('docker')
    if not container_runtime:
        print('The "--mock-s3" option needs podman or docker to run an S3 server.\n'
              'Please install one of them, or drop the option to run the tests without an S3 server.')
        exit(1)
    # The key pair of the tests and of the server root account. Always a new
    # random pair: credentials from the environment (maybe real AWS ones)
    # must not reach the container. A session token or a profile from the
    # environment would not match this pair, so drop them, also in the older
    # names that boto3 reads.
    os.environ['AWS_ACCESS_KEY_ID'] = secrets.token_hex(8)
    os.environ['AWS_SECRET_ACCESS_KEY'] = secrets.token_hex(16)
    for var in ['AWS_SESSION_TOKEN', 'AWS_SECURITY_TOKEN', 'AWS_PROFILE', 'AWS_DEFAULT_PROFILE']:
        os.environ.pop(var, None)
    # We run the S3 server the same as Scylla, with run_with_temporary_dir().
    # On exit, cleanup_all() kills it, shows its log and deletes the directory.
    # "podman run" (or "docker run") stops and removes the container when it gets
    # a signal. If this script is killed with SIGKILL, the kernel sends a SIGTERM
    # to the process that we started (see die_with_parent()). Rootless podman does
    # not get this SIGTERM: it changes its credentials at start, and this clears
    # the request of die_with_parent(). So a shell starts "podman run", and on
    # SIGTERM, sends a SIGTERM to it and waits for its end. "podman run" can end
    # before that, because cleanup_all() sends its signals to both processes. So
    # the trap ignores the errors of a child that is gone.
    def run_s3_cmd(pid, dir):
        ip = pid_to_ip(pid)
        print(f'Booting S3 server on {ip} in {dir}...')
        # The values of the variables that S3MockServer.DOCKER_ARGS names.
        env = {'ROOT_ACCESS_KEY': os.environ['AWS_ACCESS_KEY_ID'],
               'ROOT_SECRET_KEY': os.environ['AWS_SECRET_ACCESS_KEY']}
        cmd = [container_runtime, 'run', '--rm', '--name', f's3mock-{pid}',
            # Each process has its own IP address, so the port is free.
            '-p', f'{ip}:{S3MockServer.IMAGE_PORT}:{S3MockServer.IMAGE_PORT}',
            # With podman, "rm -f" (see remove_s3_container()) kills a gateway that
            # ignores SIGTERM.
            '--stop-timeout', '2',
            *S3MockServer.DOCKER_ARGS, S3MockServer.IMAGE, *S3MockServer.IMAGE_ARGS]
        shell = "trap '{ kill -TERM $!; wait $!; } 2>/dev/null; exit' TERM; \"$@\" & wait $!"
        return (['/bin/sh', '-c', shell, 'sh', *cmd], env)
    s3_pid = run_with_temporary_dir(run_s3_cmd)
    # A SIGKILL of the "podman run" client does not stop the container, so
    # remove the container by its name on exit. atexit calls this before
    # cleanup_all(), which was registered earlier. The timeout lets cleanup_all()
    # run if the container runtime does not answer.
    def remove_s3_container():
        name = f's3mock-{s3_pid}'
        try:
            result = subprocess.run([container_runtime, 'rm', '-f', name], capture_output=True, text=True, timeout=60)
        except subprocess.TimeoutExpired:
            print(f'Failed to remove the S3 server container {name}: no answer from {container_runtime} in 60 seconds')
            return
        if result.returncode != 0 and 'no such container' not in result.stderr.lower():
            print(f'Failed to remove the S3 server container {name}: {result.stderr.strip()}')
    atexit.register(remove_s3_container)
    s3_ip = pid_to_ip(s3_pid)
    # A server can accept the connection and not answer. Without a timeout, one
    # probe then blocks forever, because wait_for_services() checks its deadline
    # (200 seconds) only between probes. So the timeout ends only the probe, and
    # wait_for_services() decides when to give up.
    wait_for_services(s3_pid, [lambda: check_rest_api(s3_ip, S3MockServer.IMAGE_PORT, timeout=5)])
    s3_endpoint = f"http://{s3_ip}:{S3MockServer.IMAGE_PORT}"
    # The same bucket as under test.py.
    create_bucket(boto3.resource('s3', endpoint_url=s3_endpoint, region_name=S3MockServer.DEFAULT_REGION,
                                 config=boto3.session.Config(signature_version='s3v4')),
                  S3MockServer.BUCKET_NAME)
    # A test finds the server through these variables, as under test.py.
    os.environ[S3MockServer.ENV_ADDRESS] = s3_ip
    os.environ[S3MockServer.ENV_PORT] = str(S3MockServer.IMAGE_PORT)
    os.environ[S3MockServer.ENV_BUCKET] = S3MockServer.BUCKET_NAME
    print(f'S3 server is: {s3_endpoint}.')
    return s3_endpoint

# The options that tell Scylla to use the S3 server that run_s3_server() started.
# If Scylla is an older release, "release" is its version.
def s3_scylla_options(s3_endpoint, release=None):
    from test.pylib.s3mock_server import S3MockServer, create_conf
    # Older releases do not accept object_storage_endpoints on the command line. They run
    # without the S3 server in their configuration.
    if release and [int(x) for x in release.split('~')[0].split('.')[:2]] < [2027,1]:
        print(f'Warning: release {release} does not accept --object-storage-endpoints. Scylla runs without the S3 server.')
        return []
    return ['--object-storage-endpoints', json.dumps(create_conf(s3_endpoint, S3MockServer.DEFAULT_REGION))]


def _has_marker_expression(pytest_args: list[str]) -> bool:
    """Return True when *pytest_args* already defines a pytest marker expression."""
    for i, arg in enumerate(pytest_args):
        if arg == "-m":
            return i + 1 < len(pytest_args)
        if arg.startswith("-m="):
            return True
    return False


def _prepare_pytest_args(pytest_args: list[str]) -> list[str]:
    """Prepare pytest arguments for runpy wrappers.

    By default, runpy wrappers skip tests marked ``tier2`` to keep
    local and per-PR runs focused and fast.

    Marker policy:
    * if no marker expression is provided, add ``-m 'not tier2'``;
    * if marker expression is provided, keep it unchanged.
    """
    prepared_args = list(pytest_args)
    if _has_marker_expression(prepared_args):
        return prepared_args
    return ["-m", "not tier2"] + prepared_args

def run_pytest(pytest_dir, additional_parameters):
    global run_with_temporary_dir_pids
    global run_pytest_pids
    sys.stdout.flush()
    sys.stderr.flush()
    additional_parameters = _prepare_pytest_args(additional_parameters)
    parent_pid = os.getpid()
    pid = os.fork()
    if pid == 0:
        # child:
        die_with_parent(parent_pid)
        run_with_temporary_dir_pids = set() # no children to clean up on child
        run_pytest_pids = set()
        os.environ.setdefault('SCYLLA_TEST_RUNNER', 'runpy')
        os.chdir(pytest_dir)
        os.setsid()
        os.execvp('pytest', ['pytest',
            '-o', 'junit_family=xunit2'] + additional_parameters)
        exit(1)
    # parent:
    run_pytest_pids.add(pid)
    if os.waitpid(pid, 0)[1]:
        return False
    else:
        return True

# Set up self-signed SSL certificate in dir/scylla.key, dir/scylla.crt.
# These can be used for setting up an HTTPS server for Alternator, or for
# any other part of Scylla which needs SSL.
def setup_ssl_certificate(dir):
    assert os.system(f'openssl ecparam -name prime256v1 -genkey -noout > "{dir}/scylla.key"') == 0
    assert os.system(f'openssl req -new -x509 -nodes -sha256 -days 365 -subj "/C=IL/ST=None/L=None/O=None/OU=None/CN=example.com" -key "{dir}/scylla.key" -out "{dir}/scylla.crt"') == 0

# Set up mTLS (mutual TLS) certificates for testing client certificate
# authentication. Creates:
#   dir/ca.key, dir/ca.crt    - a self-signed CA certificate
#   dir/client.key, dir/client.crt - a client certificate with CN "cassandra",
#                                    signed by the above CA
# The CA certificate (dir/ca.crt) should be passed to Scylla as the truststore
# so that Scylla can verify client certificates. The client key and certificate
# can be used by test clients to authenticate themselves.
def setup_mtls_certificate(dir):
    # Create a self-signed CA certificate
    assert os.system(f'openssl ecparam -name prime256v1 -genkey -noout > "{dir}/ca.key"') == 0
    assert os.system(f'openssl req -new -x509 -nodes -sha256 -days 365 -subj "/CN=TestCA" -key "{dir}/ca.key" -out "{dir}/ca.crt"') == 0
    # Create a client key and a certificate signing request with CN "cassandra",
    # matching the role already used in Alternator tests.
    assert os.system(f'openssl ecparam -name prime256v1 -genkey -noout > "{dir}/client.key"') == 0
    assert os.system(f'openssl req -new -sha256 -subj "/CN=cassandra" -key "{dir}/client.key" -out "{dir}/client.csr"') == 0
    # Sign the client certificate with the CA
    assert os.system(f'openssl x509 -req -sha256 -days 365 -in "{dir}/client.csr" -CA "{dir}/ca.crt" -CAkey "{dir}/ca.key" -CAcreateserial -out "{dir}/client.crt"') == 0
