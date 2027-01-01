#  Copyright (C) 2017-present ScyllaDB

# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

import configparser
import io
import os
import platform
import re
import stat
import subprocess
import tempfile
import yaml
import sys
import time
from pathlib import Path, PurePath
from subprocess import run, DEVNULL, PIPE, CalledProcessError
from datetime import datetime, timedelta

import distro
from scylla_sysconfdir import SYSCONFDIR

from multiprocessing import cpu_count

import traceback
import traceback_with_variables
import logging

DEBUG_LOG_DIR = '/var/tmp/scylla'


def debug_log_dir():
    """Return a directory for debug logs that no other user can write to.

    /var/tmp is world-writable, so another local user may have created
    DEBUG_LOG_DIR first, or made it a symlink, and could then plant symlinks
    where a script running as root writes its log. Use DEBUG_LOG_DIR only if
    it is a real directory owned by root or by us that nobody else can write
    to; otherwise use a new private directory.
    """
    try:
        os.makedirs(DEBUG_LOG_DIR, mode=0o755, exist_ok=True)
    except FileExistsError:  # not a directory; the lstat check below rejects it
        pass
    st = os.lstat(DEBUG_LOG_DIR)
    if stat.S_ISDIR(st.st_mode) and st.st_uid in (0, os.geteuid()) and not st.st_mode & 0o022:
        return DEBUG_LOG_DIR
    print(f'{DEBUG_LOG_DIR} is not a private directory owned by root or by us; ignoring it')
    return tempfile.mkdtemp(prefix='scylla-', dir=os.path.dirname(DEBUG_LOG_DIR))


def scylla_excepthook(etype, value, tb):
    traceback.print_exception(etype, value, tb)
    exc_logger = logging.getLogger(__name__)
    exc_logger.setLevel(logging.DEBUG)
    exc_logger_file = f'{debug_log_dir()}/{os.path.basename(sys.argv[0])}-{os.getpid()}-debug.log'
    # The log holds local variables, so keep it private, and never follow a symlink.
    fd = os.open(exc_logger_file, os.O_WRONLY | os.O_CREAT | os.O_APPEND | os.O_NOFOLLOW, 0o600)
    # The mode above applies only to a new file; an older version may have left this one 0644.
    os.fchmod(fd, 0o600)
    # scylla_prepare calls this hook directly and keeps running, so remove the handler
    # afterwards, or a later exception would log through it twice.
    handler = logging.StreamHandler(os.fdopen(fd, 'a'))
    exc_logger.addHandler(handler)
    try:
        traceback_with_variables.print_exc(e=value, file_=traceback_with_variables.LoggerAsFile(exc_logger))
    finally:
        exc_logger.removeHandler(handler)
        handler.close()
        handler.stream.close()
    print(f'Debug log created: {exc_logger_file}')

sys.excepthook = scylla_excepthook


def out(cmd, shell=True, timeout=None, encoding='utf-8', ignore_error=False, user=None, group=None):
    res = subprocess.run(cmd, capture_output=True, shell=shell, timeout=timeout, check=False, encoding=encoding, user=user, group=group)
    if not ignore_error and res.returncode != 0:
        print(f'Command \'{cmd}\' returned non-zero exit status: {res.returncode}')
        print('----------  stdout  ----------')
        print(res.stdout, end='')
        print('------------------------------')
        print('----------  stderr  ----------')
        print(res.stderr, end='')
        print('------------------------------')
        res.check_returncode()
    return res.stdout.strip()


def scriptsdir_p():
    p = Path(sys.argv[0]).resolve()
    if p.parent.name == 'libexec':
        return p.parents[1]
    return p.parent

def scylladir_p():
    p = scriptsdir_p()
    return p.parent

def is_nonroot():
    return Path(scylladir_p() / 'SCYLLA-NONROOT-FILE').exists()

def is_offline():
    return Path(scylladir_p() / 'SCYLLA-OFFLINE-FILE').exists()

def is_container():
    return Path(scylladir_p() / 'SCYLLA-CONTAINER-FILE').exists()

def bindir_p():
    if is_nonroot():
        return scylladir_p() / 'bin'
    else:
        return Path('/usr/bin')

def etcdir_p():
    if is_nonroot():
        return scylladir_p() / 'etc'
    else:
        return Path('/etc')

def datadir_p():
    if is_nonroot():
        return scylladir_p()
    else:
        return Path('/var/lib/scylla')

def scyllabindir_p():
    return scylladir_p() / 'bin'

def sysconfdir_p():
    return Path(SYSCONFDIR)

def scriptsdir():
    return str(scriptsdir_p())

def scylladir():
    return str(scylladir_p())

def bindir():
    return str(bindir_p())

def etcdir():
    return str(etcdir_p())

def datadir():
    return str(datadir_p())

def scyllabindir():
    return str(scyllabindir_p())

def sysconfdir():
    return str(sysconfdir_p())

def get_id_like():
    like = distro.like()
    if not like:
        return None
    return like.split(' ')

def is_debian_variant():
    d = get_id_like() if get_id_like() else distro.id()
    return ('debian' in d)

def is_redhat_variant():
    d = get_id_like() if get_id_like() else distro.id()
    return ('rhel' in d) or ('fedora' in d) or ('oracle') in d

def is_gentoo():
    return ('gentoo' in distro.id())

def is_arch():
    return ('arch' in distro.id())

def is_amzn2():
    return ('amzn' in distro.id()) and ('2' in distro.version())

def is_suse_variant():
    d = get_id_like() if get_id_like() else distro.id()
    return ('suse' in d)

def is_developer_mode():
    # non-advancing comment matcher
    _nocomment = r"^\s*(?!#)"
    # non-capturing grouping
    _scyllaeq = r"(?:\s*|=)"
    f = open(etcdir() + "/scylla.d/dev-mode.conf", "r")
    pattern = re.compile(_nocomment + r".*developer-mode" + _scyllaeq + "(1|true)")
    return len([x for x in f if pattern.match(x)]) >= 1

def get_text_from_path(fpath):
    board_vendor_path = Path(fpath)
    if board_vendor_path.exists():
        return board_vendor_path.read_text().strip()
    return ""

def match_patterns_in_files(list_of_patterns_files):
    for pattern, fpath in list_of_patterns_files:
        if re.match(pattern, get_text_from_path(fpath), flags=re.IGNORECASE):
            return True
    return False

def hex2list(hex_str):
    hex_str2 = hex_str.replace("0x", "").replace(",", "")
    hex_int = int(hex_str2, 16)
    bin_str = "{0:b}".format(hex_int)
    bin_len = len(bin_str)
    cpu_list = []
    i = 0
    while i < bin_len:
        if 1 << i & hex_int:
            j = i
            while j + 1 < bin_len and 1 << j + 1 & hex_int:
                j += 1
            if j == i:
                cpu_list.append(str(i))
            else:
                cpu_list.append("{0}-{1}".format(i, j))
                i = j
        i += 1
    return ",".join(cpu_list)

def parse_cpu_list(cpu_list):
    """Expand a cpu list like '0,2-7,17-24' into a set of CPU ids."""
    cpus = set()
    for group in cpu_list.split(','):
        group = group.strip()
        if not group:
            continue
        beg, _, end = group.partition('-')
        cpus.update(range(int(beg), int(end or beg) + 1))
    return cpus

def cpu_list_to_str(cpus):
    """Collapse a set of CPU ids into a cpu list like '0,2-7,17-24'."""
    groups = []
    for cpu in sorted(cpus):
        if groups and groups[-1][1] == cpu - 1:
            groups[-1][1] = cpu
        else:
            groups.append([cpu, cpu])
    return ','.join(str(beg) if beg == end else f'{beg}-{end}' for beg, end in groups)

def systemd_version():
    """Major version of the running systemd, e.g. 254."""
    return int(out('systemctl --version', timeout=SYSTEMCTL_TIMEOUT).split()[1])

# AllowedCPUs= needs systemd v244 and the cgroup v2 cpuset controller.
ALLOWED_CPUS_MIN_SYSTEMD = 244

# scylla_prepare runs these before Scylla starts. A stuck systemctl must not
# block the start.
SYSTEMCTL_TIMEOUT = 30

def parse_cpuset_conf(text):
    """Parse the text of cpuset.conf. Return (cpuset, smp): the --cpuset value
    as a cpu list like '0,2-7' and the --smp value as an int. Each is None when
    the option is not set or its value is not valid, so that
    scylla_cpuset_setup sees a change and rewrites a broken value. The last
    CPUSET= line wins, as in systemd's EnvironmentFile=."""
    lines = re.findall(r'^\s*CPUSET=(.*)$', text, flags=re.MULTILINE)
    if not lines:
        return None, None

    def value(option, pattern):
        match = re.search(rf'--{option}(?:=|\s+)([^\s"\']+)', lines[-1])
        if match and re.fullmatch(pattern, match.group(1)):
            return match.group(1)
        return None

    cpuset = value('cpuset', r'\d+(?:-\d+)?(?:,\d+(?:-\d+)?)*')
    smp = value('smp', r'\d+')
    return cpuset, int(smp) if smp else None

def cpuset_conf_cpus(root='/', strict=False):
    """The --cpuset value of /etc/scylla.d/cpuset.conf, or None when the file
    is missing or does not pin Scylla to a cpuset. With strict=True, raise
    ValueError when the last CPUSET= line has a --cpuset option with a value
    that is not valid, instead of returning None."""
    conf = Path(root) / 'etc/scylla.d/cpuset.conf'
    if not conf.exists():
        return None
    text = conf.read_text()
    cpuset = parse_cpuset_conf(text)[0]
    if strict and cpuset is None:
        lines = re.findall(r'^\s*CPUSET=(.*)$', text, flags=re.MULTILINE)
        if lines and re.search(r'--cpuset(?![\w-])', lines[-1]):
            raise ValueError(f'{conf}: the --cpuset value is not valid: {lines[-1].strip()}')
    return cpuset

# The units to pin to the CPUs outside Scylla's cpuset, as (drop-in under
# /etc/systemd/system, unit file section). journald stays in system.slice:
# Scylla logs through syslog() on the reactor thread, so the memory and IO
# limits of scylla-helper.slice on journald could stall Scylla.
SPARE_CPU_DROPINS = (
    ('scylla-helper.slice.d/cpuset.conf', 'Slice'),
    ('systemd-journald.service.d/scylla-cpuset.conf', 'Service'),
)

def setup_spare_cpu_pinning(cpuset, root='/', always_reload=True):
    """Pin scylla-helper.slice and systemd-journald to the CPUs outside
    Scylla's cpuset, with an AllowedCPUs= drop-in for each.

    cpuset is the --cpuset value of cpuset.conf, or None when Scylla is not
    pinned. Without a spare CPU, give an existing drop-in every online CPU
    instead of removing it: when AllowedCPUs= goes away, the kernel leaves the
    running processes on the old CPUs. Without systemd v244 or the cgroup v2
    cpuset controller, AllowedCPUs= cannot apply, so remove the drop-ins. Do
    nothing in a container or without a running systemd: a container with the
    host's /run mounted could reload the host's systemd.

    With always_reload=False, run daemon-reload only when a drop-in changed.
    """
    root = Path(root)
    if is_container() or not (root / 'run/systemd/system').is_dir():
        return
    dropins = [(root / 'etc/systemd/system' / path, section)
               for path, section in SPARE_CPU_DROPINS]
    old = {dropin: dropin.read_text() if dropin.exists() else None
           for dropin, _ in dropins}
    online = parse_cpu_list((root / 'sys/devices/system/cpu/online').read_text())
    free_cpus = online - parse_cpu_list(cpuset) if cpuset else set()
    controllers = root / 'sys/fs/cgroup/cgroup.controllers'
    can_apply = ((free_cpus or any(text is not None for text in old.values()))
                 and controllers.exists() and 'cpuset' in controllers.read_text().split()
                 and systemd_version() >= ALLOWED_CPUS_MIN_SYSTEMD)
    changed = False
    write_error = None
    created_dirs = set()
    for dropin, section in dropins:
        # A failure on one drop-in must not keep the other from applying.
        try:
            if can_apply and (free_cpus or old[dropin] is not None):
                new = f'[{section}]\nAllowedCPUs={cpu_list_to_str(free_cpus or online)}\n'
                if new != old[dropin]:
                    if not dropin.parent.exists():
                        created_dirs.add(dropin.parent)
                    dropin.parent.mkdir(parents=True, exist_ok=True)
                    dropin.write_text(new)
                    changed = True
            elif old[dropin] is not None:
                dropin.unlink()
                changed = True
        except OSError as e:
            write_error = write_error or e
    # The limits apply to the running processes on daemon-reload.
    if always_reload or changed:
        try:
            systemd_unit.reload(timeout=SYSTEMCTL_TIMEOUT)
        except CalledProcessError:
            # Put the old drop-ins back, so that the next run sees a change
            # and reloads again. Remove the directories this run made.
            # On a timeout, keep the new drop-ins: only systemctl stops, and
            # systemd can still apply the new drop-ins.
            for dropin, text in old.items():
                try:
                    if text is None:
                        dropin.unlink(missing_ok=True)
                        if dropin.parent in created_dirs:
                            dropin.parent.rmdir()
                    else:
                        dropin.write_text(text)
                except OSError:
                    pass
            raise
    if write_error:
        raise write_error

SYSTEM_PARTITION_UUIDS = [
        '21686148-6449-6e6f-744e-656564454649', # BIOS boot partition
        'c12a7328-f81f-11d2-ba4b-00a0c93ec93b', # EFI system partition
        '024dee41-33e7-11d3-9d69-0008c781f39f'  # MBR partition scheme
]

def get_partition_uuid(dev):
    return out(f'lsblk -n -oPARTTYPE {dev}')

def is_system_partition(dev):
    uuid = get_partition_uuid(dev)
    return (uuid in SYSTEM_PARTITION_UUIDS)

def is_unused_disk(dev):
    # resolve symlink to real path
    dev = os.path.realpath(dev)
    # dev is not in /sys/class/block/, like /dev/nvme[0-9]+
    if not os.path.isdir('/sys/class/block/{dev}'.format(dev=dev.replace('/dev/', ''))):
        return False
    try:
        fd = os.open(dev, os.O_EXCL)
        os.close(fd)
        # dev is not reserved for system
        return not is_system_partition(dev)
    except OSError:
        return False


CONCOLORS = {'green': '\033[1;32m', 'red': '\033[1;31m', 'nocolor': '\033[0m'}


def colorprint(msg, **kwargs):
    fmt = dict(CONCOLORS)
    fmt.update(kwargs)
    print(msg.format(**fmt))


def parse_scylla_dirs_with_default(conf='/etc/scylla/scylla.yaml'):
    y = yaml.safe_load(open(conf))
    if 'workdir' not in y or not y['workdir']:
        y['workdir'] = datadir()
    if 'data_file_directories' not in y or \
            not y['data_file_directories'] or \
            not len(y['data_file_directories']) or \
            not " ".join(y['data_file_directories']).strip():
        y['data_file_directories'] = [os.path.join(y['workdir'], 'data')]
    for t in [ "commitlog", "schema_commitlog", "hints", "view_hints", "saved_caches" ]:
        key = "%s_directory" % t
        if key not in y or not y[key]:
            y[key] = os.path.join(y['workdir'], t)
    return y


def get_scylla_dirs():
    """
    Returns a list of scylla directories configured in /etc/scylla/scylla.yaml.
    Verifies that mandatory parameters are set.
    """
    y = parse_scylla_dirs_with_default()

    dirs = []
    dirs.extend(y['data_file_directories'])
    dirs.append(y['commitlog_directory'])
    dirs.append(y['schema_commitlog_directory'])

    if 'hints_directory' in y and y['hints_directory']:
        dirs.append(y['hints_directory'])
    if 'view_hints_directory' in y and y['view_hints_directory']:
        dirs.append(y['view_hints_directory'])

    return [d for d in dirs if d is not None]


def perftune_base_command():
    disk_tune_param = "--tune disks " + " ".join("--dir {}".format(d) for d in get_scylla_dirs())
    return '/opt/scylladb/scripts/perftune.py {}'.format(disk_tune_param)


def is_valid_nic(nic):
    if len(nic) == 0:
        return False
    return os.path.exists('/sys/class/net/{}'.format(nic))


# Remove this when we do not support SET_NIC configuration value anymore
def get_set_nic_and_disks_config_value(cfg):
    """
    Get the SET_NIC_AND_DISKS configuration value.
    Return the SET_NIC configuration value if SET_NIC_AND_DISKS is not found (old releases case).
    :param cfg: sysconfig_parser object
    :return configuration value
    :except If the configuration value is not found
    """

    # Sanity check
    if cfg.has_option('SET_NIC_AND_DISKS') and cfg.has_option('SET_NIC'):
        raise Exception("Only one of 'SET_NIC_AND_DISKS' and 'SET_NIC' is allowed to be present")

    try:
        return cfg.get('SET_NIC_AND_DISKS')
    except Exception:
        # For backwards compatibility
        return cfg.get('SET_NIC')


def kstrtobool(value):
    """The kernel's kstrtobool(): True, False, or None for a value the kernel rejects."""
    value = value.lower()
    if value[:1] in ('y', 't', '1', 'e') or value[:2] == 'on':
        return True
    if value[:1] in ('n', 'f', '0', 'd') or value[:2] == 'of':
        return False
    return None


def kho_enabled():
    """Whether Kexec HandOver (KHO) is enabled in the running kernel.

    KHO keeps "scratch" memory (gigabytes on large machines) that only takes
    movable pages, so the kernel can't use it for slab, page tables or I/O
    buffers.  It is on by default in kernels built with
    CONFIG_KEXEC_HANDOVER_ENABLE_DEFAULT=y (e.g. Linux 7.0 in Ubuntu 26.04).
    kho= on the command line overrides the default; the kernel applies each
    valid occurrence in order and ignores invalid ones.
    """
    try:
        with open(f'/boot/config-{platform.release()}') as f:
            config = f.read().splitlines()
    except FileNotFoundError:
        config = None
    if config is not None and 'CONFIG_KEXEC_HANDOVER=y' not in config:
        return False
    enabled = config is not None and 'CONFIG_KEXEC_HANDOVER_ENABLE_DEFAULT=y' in config
    try:
        with open('/proc/cmdline') as f:
            cmdline = f.read().split()
    except FileNotFoundError:
        cmdline = []
    for arg in cmdline:
        if arg.startswith('kho='):
            value = kstrtobool(arg[len('kho='):])
            if value is not None:
                enabled = value
    return enabled


def swap_exists():
    swaps = out('swapon --noheadings --raw')
    return True if swaps != '' else False

def check_sysfs_numa_topology_is_valid():
    # Verify that the sysfs entry exists correctly, same as the checks
    # performed by hwloc code (check_sysfs_cpu_path() on topology-linux.c)
    if os.path.isdir("/sys/devices/system/cpu"):
        if os.path.exists("/sys/devices/system/cpu/cpu0/topology/package_cpus") or os.path.exists("/sys/devices/system/cpu/cpu0/topology/core_cpus"):
            return True
        if os.path.exists("/sys/devices/system/cpu/cpu0/topology/core_siblings") or os.path.exists("/sys/devices/system/cpu/cpu0/topology/thread_siblings"):
            return True
    return False

def pkg_error_exit(pkg, offline_exit=True):
    print(f'Package "{pkg}" required.')
    if offline_exit:
        sys.exit(1)

def yum_install(pkg, offline_exit=True):
    if is_offline():
        pkg_error_exit(pkg, offline_exit)
    return run(f'yum install -y {pkg}', shell=True, check=True)

def apt_is_updated():
    if os.path.exists('/var/lib/apt/periodic/update-success-stamp'):
        cache_mtime = os.stat('/var/lib/apt/periodic/update-success-stamp').st_mtime
    elif os.path.exists('/var/lib/apt/lists'):
        cache_mtime = os.stat('/var/lib/apt/lists').st_mtime
    else:
        return False
    return datetime.now() - datetime.fromtimestamp(cache_mtime) <= timedelta(days=1)

APT_GET_UPDATE_NUM_RETRY = 30
APT_GET_UPDATE_RETRY_INTERVAL = 10
def apt_install(pkg, offline_exit=True):
    if is_offline():
        pkg_error_exit(pkg, offline_exit)

    # The lock for update and install/remove are different, and
    # DPkg::Lock::Timeout will only wait for install/remove lock.
    # So we need to manually retry apt-get update.
    for i in range(APT_GET_UPDATE_NUM_RETRY):
        if apt_is_updated():
            break
        try:
            run('apt-get update', shell=True, check=True, stderr=PIPE, encoding='utf-8')
            break
        except CalledProcessError as e:
            print(e.stderr, end='')
            # if error is "Could not get lock", wait a while and retry
            match = re.match('^E: Could not get lock ', e.stderr, re.MULTILINE)
            if match:
                print('Sleep 10 seconds to wait for apt lock...')
                time.sleep(APT_GET_UPDATE_RETRY_INTERVAL)
                # if this is last time to retry, re-raise exception
                if i == APT_GET_UPDATE_NUM_RETRY - 1:
                    raise
            # if error is not "Could not get lock", re-raise Exception
            else:
                raise

    apt_env = os.environ.copy()
    apt_env['DEBIAN_FRONTEND'] = 'noninteractive'
    return run(f'apt-get -o DPkg::Lock::Timeout=300 install -y {pkg}', shell=True, check=True, env=apt_env)

def emerge_install(pkg, offline_exit=True):
    if is_offline():
        pkg_error_exit(pkg, offline_exit)
    return run(f'emerge -uq {pkg}', shell=True, check=True)

def zypper_install(pkg, offline_exit=True):
    if is_offline():
        pkg_error_exit(pkg, offline_exit)
    return run(f'zypper install -y {pkg}', shell=True, check=True)

def pkg_distro():
    if is_debian_variant():
        return 'debian'
    if is_suse_variant():
        return 'suse'
    elif is_amzn2():
        return 'amzn2'
    else:
        return distro.id()

pkg_xlat = {'cpupowerutils': {'debian': 'linux-cpupower', 'gentoo':'sys-power/cpupower', 'arch':'cpupower', 'suse': 'cpupower'},
            'policycoreutils-python-utils': {'amzn2': 'policycoreutils-python'}}

def pkg_install(pkg, offline_exit=True):
    if pkg in pkg_xlat and pkg_distro() in pkg_xlat[pkg]:
        pkg = pkg_xlat[pkg][pkg_distro()]
    if is_redhat_variant():
        return yum_install(pkg, offline_exit)
    elif is_debian_variant():
        return apt_install(pkg, offline_exit)
    elif is_gentoo():
        return emerge_install(pkg, offline_exit)
    elif is_suse_variant():
        return zypper_install(pkg, offline_exit)
    else:
        pkg_error_exit(pkg)

def yum_uninstall(pkg):
    return run(f'yum remove -y {pkg}', shell=True, check=True)

def apt_uninstall(pkg):
    apt_env = os.environ.copy()
    apt_env['DEBIAN_FRONTEND'] = 'noninteractive'
    return run(f'apt-get -o DPkg::Lock::Timeout=300 remove -y {pkg}', shell=True, check=True, env=apt_env)

def emerge_uninstall(pkg):
    return run(f'emerge --deselect {pkg}', shell=True, check=True)

def pkg_uninstall(pkg):
    if is_redhat_variant():
        return yum_uninstall(pkg)
    elif is_debian_variant():
        return apt_uninstall(pkg)
    elif is_gentoo():
        return emerge_uninstall(pkg)
    else:
        print(f'WARNING: Package "{pkg}" should be removed.')

class SystemdException(Exception):
    pass


class systemd_unit:
    def __init__(self, unit):
        if is_nonroot():
            self.ctlparam = '--user'
        else:
            self.ctlparam = ''
        try:
            run('systemctl {} cat {}'.format(self.ctlparam, unit), shell=True, check=True, stdout=DEVNULL, stderr=DEVNULL)
        except subprocess.CalledProcessError:
            raise SystemdException('unit {} is not found or invalid'.format(unit))
        self._unit = unit

    def __str__(self):
        return self._unit

    def start(self):
        return run('systemctl {} start {}'.format(self.ctlparam, self._unit), shell=True, check=True)

    def stop(self):
        return run('systemctl {} stop {}'.format(self.ctlparam, self._unit), shell=True, check=True)

    def restart(self):
        return run('systemctl {} restart {}'.format(self.ctlparam, self._unit), shell=True, check=True)

    def enable(self):
        return run('systemctl {} enable {}'.format(self.ctlparam, self._unit), shell=True, check=True)

    def disable(self):
        return run('systemctl {} disable {}'.format(self.ctlparam, self._unit), shell=True, check=True)

    def is_active(self):
        return out('systemctl {} is-active {}'.format(self.ctlparam, self._unit), ignore_error=True)

    def mask(self):
        return run('systemctl {} mask {}'.format(self.ctlparam, self._unit), shell=True, check=True)

    def unmask(self):
        return run('systemctl {} unmask {}'.format(self.ctlparam, self._unit), shell=True, check=True)

    @classmethod
    def reload(cls, timeout=None):
        run(['systemctl', 'daemon-reload'], check=True, timeout=timeout)

    @classmethod
    def available(cls, unit):
        res = run('systemctl cat {}'.format(unit), shell=True, check=False, stdout=DEVNULL, stderr=DEVNULL)
        return res.returncode == 0


class sysconfig_parser:
    def __load(self):
        f = io.StringIO('[global]\n{}'.format(self._data))
        self._cfg = configparser.ConfigParser()
        self._cfg.optionxform = str
        self._cfg.read_file(f)

    def __escape(self, val):
        return val.replace('\\', '\\\\').replace('"', '\\"')

    def __unescape(self, val):
        return re.sub(r'\\(["\\])', r'\1', val)

    def __format_line(self, key, val):
        need_quotes = any([ch.isspace() for ch in val])
        esc_val = self.__escape(val)
        return f'{key}="{esc_val}"' if need_quotes else f'{key}={esc_val}'

    def __add(self, key, val):
        self._data += self.__format_line(key, val) + '\n'
        self.__load()

    def __init__(self, filename):
        if isinstance(filename, PurePath):
            self._filename = str(filename)
        else:
            self._filename = filename
        if not os.path.exists(filename):
            open(filename, 'a').close()
        with open(filename) as f:
            self._data = f.read()
        self.__load()

    def get(self, key):
        val = self._cfg.get('global', key)
        # remove the enclosing quotes, but not an escaped closing one (after an odd number of backslashes)
        val = val.removeprefix('"')
        if re.search(r'(?<!\\)(\\\\)*"$', val):
            val = val[:-1]
        return self.__unescape(val)

    def has_option(self, key):
        return self._cfg.has_option('global', key)

    def set(self, key, val):
        if not self.has_option(key):
            return self.__add(key, val)
        new_line = self.__format_line(key, val)
        self._data = re.sub(f'^{key}=[^\n]*$', lambda m: new_line, self._data, flags=re.MULTILINE)
        self.__load()

    def commit(self):
        with open(self._filename, 'w') as f:
            f.write(self._data)

def get_product(dir):
    if dir is None:
        dir = etcdir()
    try:
        with open(os.path.join(dir, 'SCYLLA-PRODUCT-FILE')) as f:
            return f.read().strip()
    except FileNotFoundError:
        return 'scylla'
