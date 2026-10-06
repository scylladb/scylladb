#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
import pytest

from test.dist_test.conftest import SCRIPTS_DIR

# The shipped default, read before pyfakefs hides the real filesystem.
SYSCONFIG = (SCRIPTS_DIR.parent / 'sysconfig' / 'scylla-server').read_text()
NUMA = '/sys/devices/system/cpu/cpu0/topology/core_cpus'
# The flags scylla_prepare requires: x86-64-v3, plus PCLMUL and AES-NI.
CPU_FLAGS = 'fpu sse4_2 pclmulqdq aes avx avx2 bmi1 bmi2 f16c fma abm movbe xsave'
# /proc/cpuinfo of a Neoverse N1 (AWS Graviton2).
ARM_CPU_FEATURES = ('fp asimd evtstrm aes pmull sha1 sha2 crc32 atomics fphp asimdhp cpuid asimdrdm lrcpc '
                    'dcpop asimddp ssbs')


def sysconfig(**overrides):
    lines = SYSCONFIG.splitlines()
    for key, val in overrides.items():
        lines = [f'{key}={val}' if l.startswith(f'{key}=') else l for l in lines]
        if val is None:
            lines = [l for l in lines if not l.startswith(f'{key}=')]
    return '\n'.join(lines) + '\n'


@pytest.fixture
def prepare(scripts, monkeypatch):
    """A machine scylla_prepare can tune: x86 CPU with the needed flags, a scylla.yaml and valid NUMA sysfs."""
    monkeypatch.setattr('platform.machine', lambda: 'x86_64')
    scripts.file('/proc/cpuinfo', f'processor\t: 0\nflags\t\t: {CPU_FLAGS}\n')
    scripts.file('/etc/scylla/scylla.yaml', 'data_file_directories: [/var/lib/scylla/data]\n')
    scripts.file(NUMA)
    return scripts


@pytest.mark.parametrize('flag', ['pclmulqdq', 'aes'])
def test_prepare_missing_cpu_flags(prepare, capsys, flag):
    """A CPU without a needed flag can't run Scylla, so prepare must stop and name it."""
    prepare.fs.remove('/proc/cpuinfo')
    flags = ' '.join(f for f in CPU_FLAGS.split() if f != flag)
    prepare.file('/proc/cpuinfo', f'flags\t\t: {flags}\n')
    assert prepare.run('scylla_prepare') == 1
    assert f'lacks the following features: {flag}' in capsys.readouterr().out


@pytest.mark.parametrize('flag', ['atomics', 'lrcpc', 'asimddp', 'crc32', 'aes', 'pmull', 'sha1', 'sha2', 'asimdrdm'])
def test_prepare_missing_arm_cpu_features(prepare, monkeypatch, capsys, flag):
    """An ARM CPU below the build's baseline can't run Scylla, so prepare must stop and name what is missing."""
    monkeypatch.setattr('platform.machine', lambda: 'aarch64')
    prepare.fs.remove('/proc/cpuinfo')
    features = ' '.join(f for f in ARM_CPU_FEATURES.split() if f != flag)
    prepare.file('/proc/cpuinfo', f'processor\t: 0\nFeatures\t: {features}\n')
    assert prepare.run('scylla_prepare') == 1
    assert f'lacks the following features: {flag}\n' in capsys.readouterr().out


def test_prepare_supported_arm_cpu(prepare, monkeypatch):
    """A Graviton2 has everything the build needs, so prepare must accept it."""
    monkeypatch.setattr('platform.machine', lambda: 'aarch64')
    prepare.fs.remove('/proc/cpuinfo')
    prepare.file('/proc/cpuinfo', f'processor\t: 0\nFeatures\t: {ARM_CPU_FEATURES}\n')
    prepare.file('/etc/sysconfig/scylla-server', sysconfig())
    assert prepare.run('scylla_prepare') == 0


def test_prepare_virtio(prepare):
    """virtio mode must recreate the tap device and hand /dev/vhost-net to the scylla user."""
    prepare.file('/etc/sysconfig/scylla-server', sysconfig(NETWORK_MODE='virtio'))
    assert prepare.run('scylla_prepare') == 0
    assert prepare.cmd.calls == ['ip tuntap del mode tap dev tap0',
                                 'ip tuntap add mode tap dev tap0 user scylla one_queue vnet_hdr',
                                 'ip link set dev tap0 up',
                                 'ip link set dev tap0 master virbr0',
                                 'chown scylla.scylla /dev/vhost-net']


@pytest.mark.parametrize('distro_name', ['Ubuntu', 'CentOS'])
def test_prepare_dpdk(prepare, distro_name):
    """dpdk mode must bind the NIC to uio and reserve hugepages; only Ubuntu needs hugeadm mounts."""
    prepare.distro(distro_name)
    prepare.file('/etc/sysconfig/scylla-server', sysconfig(NETWORK_MODE='dpdk', ETHPCIID='0000:00:03.0'))
    hugepages = prepare.file('/sys/devices/system/node/node0/hugepages/hugepages-2048kB/nr_hugepages')
    assert prepare.run('scylla_prepare') == 0
    assert '/opt/scylladb/scripts/dpdk-devbind.py --force --bind=uio_pci_generic 0000:00:03.0' in prepare.cmd
    assert hugepages.contents == '64'
    assert ('hugeadm --create-mounts' in prepare.cmd) == (distro_name == 'Ubuntu')


PERFTUNE_RUN = ('/opt/scylladb/scripts/perftune.py --tune disks --dir /var/lib/scylla/data '
                '--dir /var/lib/scylla/commitlog --dir /var/lib/scylla/schema_commitlog '
                '--dir /var/lib/scylla/hints --dir /var/lib/scylla/view_hints '
                '--options-file /etc/scylla.d/perftune.yaml')


@pytest.mark.parametrize('irq_mask,expected_mask', [('0x0000fff0', '0x0000fff0'), ('0x0,,0x0', '0x0000ffff')],
                         ids=['irq-mask', 'empty-irq-mask'])
def test_prepare_posix_creates_perftune_yaml(prepare, irq_mask, expected_mask):
    """Without perftune.yaml, prepare must generate it from the IRQ CPU mask (all CPUs if empty) and apply it."""
    prepare.file('/etc/sysconfig/scylla-server',
                 sysconfig(IFNAME='', SET_NIC_AND_DISKS='yes', SET_CLOCKSOURCE='yes', DISABLE_WRITEBACK_CACHE='yes'))
    prepare.file('/etc/scylla.d/cpuset.conf', 'CPUSET="--cpuset 0,2-3 "\n')
    prepare.cmd.set('hwloc-calc --pi all ~PU:0 ~PU:2-3', irq_mask)
    prepare.cmd.set('hwloc-calc all', '0x0000ffff')
    prepare.cmd.set('--dump-options-file', 'tune: [net]')
    assert prepare.run('scylla_prepare') == 0
    assert (f'/opt/scylladb/scripts/perftune.py --tune net --nic "eth0" --irq-cpu-mask "{expected_mask}" '
            '--tune system --tune-clock --write-back-cache=false --dump-options-file') in prepare.cmd
    assert prepare.read('/etc/scylla.d/perftune.yaml') == 'tune: [net]'
    assert prepare.cmd.calls[-1] == PERFTUNE_RUN


def test_prepare_posix_existing_perftune_yaml(prepare):
    """An existing perftune.yaml is the user's tuning and must be applied as is, not regenerated."""
    prepare.file('/etc/sysconfig/scylla-server', sysconfig(SET_CLOCKSOURCE='yes'))
    prepare.file('/etc/scylla.d/perftune.yaml', 'mine')
    assert prepare.run('scylla_prepare') == 0
    assert prepare.cmd.calls == [PERFTUNE_RUN]
    assert prepare.read('/etc/scylla.d/perftune.yaml') == 'mine'


def test_prepare_posix_nothing_to_tune(prepare):
    """With every tuning option off, prepare must not run perftune at all."""
    prepare.file('/etc/sysconfig/scylla-server', sysconfig())
    assert prepare.run('scylla_prepare') == 0
    assert prepare.cmd.calls == []


@pytest.mark.parametrize('overrides', [dict(SET_NIC_AND_DISKS='yes'), dict(SET_CLOCKSOURCE='yes')],
                         ids=['nic-and-disks', 'clocksource'])
def test_prepare_posix_corrupted_numa(prepare, capsys, overrides):
    """On broken NUMA sysfs perftune would crash, so prepare must warn and skip tuning without failing the boot."""
    prepare.fs.remove(NUMA)
    prepare.file('/etc/sysconfig/scylla-server', sysconfig(**overrides))
    assert prepare.run('scylla_prepare') == 0
    assert 'NUMA topology information is corrupted' in capsys.readouterr().out
    assert prepare.cmd.calls == []


def test_prepare_posix_missing_cpuset_conf(prepare, capsys):
    """NIC tuning needs cpuset.conf; without it prepare must fail and point to scylla_setup."""
    prepare.file('/etc/sysconfig/scylla-server', sysconfig(SET_NIC_AND_DISKS='yes'))
    assert prepare.run('scylla_prepare') == 1
    assert 'please re-run scylla_setup' in capsys.readouterr().out


def test_prepare_posix_perftune_fails(prepare, capsys):
    """A perftune failure must fail scylla-server startup, not be ignored."""
    prepare.file('/etc/sysconfig/scylla-server', sysconfig(SET_CLOCKSOURCE='yes'))
    prepare.file('/etc/scylla.d/perftune.yaml')
    prepare.cmd.set('--options-file /etc/scylla.d/perftune.yaml', returncode=1)
    assert prepare.run('scylla_prepare') == 1
    assert 'while tuning system using perftune.yaml' in capsys.readouterr().out


@pytest.fixture
def sysconfig_setup(scripts):
    """A machine with a scylla.yaml and valid NUMA sysfs, for scylla_sysconfig_setup."""
    scripts.file('/etc/scylla/scylla.yaml', 'data_file_directories: [/var/lib/scylla/data]\n')
    scripts.file(NUMA)
    return scripts


def test_sysconfig_setup_no_change(sysconfig_setup):
    """Running without options must leave the sysconfig file unchanged."""
    sysconfig_setup.file('/etc/sysconfig/scylla-server', SYSCONFIG)
    assert sysconfig_setup.run('scylla_sysconfig_setup') == 0
    assert sysconfig_setup.read('/etc/sysconfig/scylla-server') == SYSCONFIG


def test_sysconfig_setup_all_options(sysconfig_setup, capsys):
    """Every option must land in the sysconfig file, with the cpuset taken from perftune's mask past its warnings."""
    sysconfig_setup.file('/etc/sysconfig/scylla-server', SYSCONFIG)
    sysconfig_setup.file('/sys/class/net/eth1')
    sysconfig_setup.cmd.set('--get-cpu-mask', 'WARNING: some perftune warning\n0x00000006')
    assert sysconfig_setup.run('scylla_sysconfig_setup', '--nic', 'eth1', '--mode', 'posix',
                               '--user', 'u', '--group', 'g', '--homedir', '/h', '--confdir', '/c',
                               '--setup-nic-and-disks', '--set-clocksource', '--disable-writeback-cache') == 0
    assert 'WARNING: some perftune warning' in capsys.readouterr().out
    assert '/opt/scylladb/scripts/scylla_cpuset_setup --cpuset 1-2' in sysconfig_setup.cmd
    assert sysconfig_setup.read('/etc/sysconfig/scylla-server') == sysconfig(
        IFNAME='eth1', USER='u', GROUP='g', SCYLLA_HOME='/h', SCYLLA_CONF='/c',
        SET_NIC_AND_DISKS='yes', SET_CLOCKSOURCE='yes', DISABLE_WRITEBACK_CACHE='yes')


def test_sysconfig_setup_bad_cpu_mask(sysconfig_setup):
    """Unparsable perftune output must fail loudly instead of writing a bogus cpuset."""
    sysconfig_setup.file('/etc/sysconfig/scylla-server', SYSCONFIG)
    sysconfig_setup.cmd.set('--get-cpu-mask', 'garbage')
    with pytest.raises(Exception, match='Failed to retrieve CPU mask: garbage'):
        sysconfig_setup.run('scylla_sysconfig_setup', '--setup-nic-and-disks')


def test_sysconfig_setup_invalid_nic(sysconfig_setup, capsys):
    """An unknown --nic must be rejected before anything is written."""
    sysconfig_setup.file('/etc/sysconfig/scylla-server', SYSCONFIG)
    assert sysconfig_setup.run('scylla_sysconfig_setup', '--nic', 'eth9') == 1
    assert 'NIC eth9 not found.' in capsys.readouterr().out


@pytest.mark.parametrize('arg', ['--setup-nic-and-disks', '--set-clocksource'])
def test_sysconfig_setup_corrupted_numa(sysconfig_setup, arg):
    """On broken NUMA sysfs, NIC and clock tuning must be refused with exit code 3."""
    sysconfig_setup.fs.remove(NUMA)
    sysconfig_setup.file('/etc/sysconfig/scylla-server', SYSCONFIG)
    assert sysconfig_setup.run('scylla_sysconfig_setup', arg) == 3


def test_sysconfig_setup_dpdk(sysconfig_setup):
    """dpdk mode must record the NIC's current driver and PCI id, so scylla_stop can restore them."""
    sysconfig_setup.file('/etc/sysconfig/scylla-server', SYSCONFIG)
    sysconfig_setup.cmd.set('dpdk-devbind.py --status',
                            '0000:00:03.0 \'Virtio network device\' if=eth0 drv=virtio-pci unused=\n')
    assert sysconfig_setup.run('scylla_sysconfig_setup', '--mode', 'dpdk') == 0
    assert sysconfig_setup.read('/etc/sysconfig/scylla-server') == sysconfig(
        NETWORK_MODE='dpdk', ETHDRV='virtio-pci', ETHPCIID='0000:00:03.0')


def test_sysconfig_setup_legacy_options(sysconfig_setup):
    """Pre SET_NIC_AND_DISKS sysconfig: SET_NIC, no SET_CLOCKSOURCE/DISABLE_WRITEBACK_CACHE."""
    legacy = sysconfig(SET_NIC_AND_DISKS=None, SET_CLOCKSOURCE=None, DISABLE_WRITEBACK_CACHE=None)
    sysconfig_setup.file('/etc/sysconfig/scylla-server', legacy + 'SET_NIC=no\n')
    sysconfig_setup.cmd.set('--get-cpu-mask', '0x00000001')
    assert sysconfig_setup.run('scylla_sysconfig_setup', '--setup-nic-and-disks') == 0
    assert '/opt/scylladb/scripts/scylla_cpuset_setup --cpuset 0' in sysconfig_setup.cmd
    assert sysconfig_setup.read('/etc/sysconfig/scylla-server') == legacy + 'SET_NIC=yes\n'


def test_sysconfig_setup_nr_hugepages(sysconfig_setup):
    """--nr-hugepages must be written to the sysconfig file (it used to crash with TypeError)."""
    sysconfig_setup.file('/etc/sysconfig/scylla-server', SYSCONFIG)
    assert sysconfig_setup.run('scylla_sysconfig_setup', '--nr-hugepages', '128') == 0
    assert sysconfig_setup.read('/etc/sysconfig/scylla-server') == sysconfig(NR_HUGEPAGES='128')


def test_sysconfig_setup_nr_hugepages_zero(sysconfig_setup):
    """--nr-hugepages 0 is a value (no hugepages), not "unset": it must replace the shipped 64."""
    sysconfig_setup.file('/etc/sysconfig/scylla-server', SYSCONFIG)
    assert sysconfig_setup.run('scylla_sysconfig_setup', '--nr-hugepages', '0') == 0
    assert sysconfig_setup.read('/etc/sysconfig/scylla-server') == sysconfig(NR_HUGEPAGES='0')


KHO_RELEASE = '7.0.0-1014-aws'


@pytest.fixture
def kho(prepare, monkeypatch):
    """A running kernel with Kexec HandOver enabled by default; virtio mode, so prepare otherwise succeeds."""
    monkeypatch.setattr('platform.release', lambda: KHO_RELEASE)
    prepare.file(f'/boot/config-{KHO_RELEASE}', 'CONFIG_KEXEC_HANDOVER=y\nCONFIG_KEXEC_HANDOVER_ENABLE_DEFAULT=y\n')
    prepare.file('/proc/cmdline', 'BOOT_IMAGE=/vmlinuz ro\n')
    prepare.file('/etc/sysconfig/scylla-server', sysconfig(NETWORK_MODE='virtio'))
    return prepare


@pytest.mark.parametrize('mem_conf', [None, '--lock-memory=1'], ids=['no-memory-conf', 'lock-memory'])
def test_prepare_refuses_kexec_handover(kho, capsys, mem_conf):
    """With KHO enabled, Scylla would be OOM-killed (SCYLLADB-6105), so prepare refuses to start and says how to fix it."""
    if mem_conf:
        kho.file('/etc/scylla.d/memory.conf', f'MEM_CONF={mem_conf}\n')
    assert kho.run('scylla_prepare') == 1
    out = capsys.readouterr().out
    assert 'Kexec HandOver is enabled in the running kernel' in out
    assert 'scylla_kernel_memory_setup' in out
    assert not kho.cmd.calls


@pytest.mark.parametrize('mem_conf,scylla_args', [
    ('"--lock-memory=1 --reserve-memory=20G"', None),
    ('--memory=100G', None),
    ('"-m 100G"', None),
    (None, '"--log-to-syslog 1 --memory 100G"'),
], ids=['reserve-memory', 'memory', 'short-m', 'scylla-args'])
def test_prepare_kexec_handover_explicit_memory(kho, mem_conf, scylla_args):
    """Memory sized explicitly by the user is left to them: prepare goes on even with KHO enabled."""
    if mem_conf:
        kho.file('/etc/scylla.d/memory.conf', f'MEM_CONF={mem_conf}\n')
    if scylla_args:
        kho.fs.remove('/etc/sysconfig/scylla-server')
        kho.file('/etc/sysconfig/scylla-server', sysconfig(NETWORK_MODE='virtio', SCYLLA_ARGS=scylla_args))
    assert kho.run('scylla_prepare') == 0


def test_prepare_kexec_handover_off(kho):
    """After the reboot that applies kho=off, prepare goes on as usual."""
    kho.fs.remove('/proc/cmdline')
    kho.file('/proc/cmdline', 'BOOT_IMAGE=/vmlinuz ro kho=off\n')
    assert kho.run('scylla_prepare') == 0
