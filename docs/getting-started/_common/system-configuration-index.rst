Configure ScyllaDB
==================

After you install ScyllaDB from the RPM or DEB packages, you must run the ``scylla_setup`` script.
The script performs the system configuration steps described on this page.

ScyllaDB cloud images (such as AMIs) run these steps automatically, but only for the recommended instance types.
If you use another instance type, run ``scylla_setup`` yourself.
In ScyllaDB Operator deployments, you don't run ``scylla_setup``.
The ScyllaDB Docker image runs a subset of the steps, and node-level configuration is handled by ScyllaDB Operator.
See the `ScyllaDB Operator documentation <https://operator.docs.scylladb.com/>`_ for details.

.. _system-configuration-files-and-scripts:

System Configuration Files and Scripts
--------------------------------------
Several system configuration settings should be applied. For ease of use, the necessary scripts and configuration files are provided. Files are under :code:`dist/common` and :code:`seastar/scripts` in the ScyllaDB source code and installed in the appropriate system locations. (For information on ScyllaDB’s own configuration file, see ScyllaDB Configuration.)

.. list-table:: System Configuration Files
   :widths: 50 50
   :header-rows: 1

   * - File Name
     - Description
   * - scylla.conf
     - Remove system resource limits
   * - scylla-server
     - Server startup options
   * - (written by ``scylla_coredump_setup``, below)
     - Configure core dumps to use the ``scylla_save_coredump`` script

.. _system-configuration-scripts:

ScyllaDB Scripts
----------------

The following scripts are available for you to run for configuring ScyllaDB. Some of these scripts are included in the scylla_setup script. This script is used for configuring ScyllaDB the first time, or when the system hardware changes.


.. list-table:: ScyllaDB Setup Scripts
   :widths: 40 60
   :header-rows: 1

   * - perftune.py
     - Configures various system parameters in order to improve the Seastar application performance
   * - scylla_bootparam_setup
     - Sets the kernel options in the bootloader.  In addition, it tunes Linux boot-time parameters for the node that ScyllaDB is running on (e.g. huge page setup).
   * - scylla_coredump_setup
     - Sets up coredump facilities for ScyllaDB. This may include uninstalling existing crash reporting software for compatibility reasons.
   * - scylla_io_setup
     - Benchmarks the disks and generates the io.conf and io_properties.yaml files.
   * - scylla_kernel_memory_setup
     - Configures the kernel so it can use the memory ScyllaDB leaves to it: sets ``vm.lowmem_reserve_ratio`` to 0, and adds ``kho=off`` to the kernel command line, disabling Kexec HandOver (enabled by default on Linux 7.0 in Ubuntu 26.04). Installing or upgrading the ScyllaDB packages also adds ``kho=off`` when Kexec HandOver is enabled in the running kernel. ``kho=off`` takes effect after a reboot; until then, unless ``--memory`` or ``--reserve-memory`` is set, ScyllaDB leaves the memory Kexec HandOver keeps (``CmaTotal`` in ``/proc/meminfo``) to the kernel, on top of its usual reserve, and runs with that much less memory.
   * - scylla_ntp_setup
     - Configures Network Time Protocol
   * - scylla_prepare
     - This script is run automatically every time ScyllaDB starts and the machine needs to be tuned.
   * - scylla_raid_setup
     - Configures RAID and makes an XFS filesystem.
   * - scylla_save_coredump
     - Compresses a core dump file (Ubuntu only)
   * - scylla_setup
     - Sets up the ScyllaDB configuration. Many of these scripts are included in the setup script.
   * - scylla_stop
     - Resets network mode if running in virtio or DPDK mode.
   * - scylla_swap_setup
     - Configures a swap space on the host.
   * - scylla_sysconfig_setup
     - Rewrites the /etc/sysconfig/scylla file.


.. list-table:: ScyllaDB Scripts (Not included with ScyllaDB-Setup)
   :widths: 40 60
   :header-rows: 1

   * - Script Name
     - Description
   * - node_health_check
     - Gathers metrics and information on the node, checking that the node is configured correctly.
   * - scylla-blocktune
     - Tunes the filesystem and block layer (e.g. block size I/O scheduler configuration) for ScyllaDB.
   * - scylla_cpuscaling_setup
     - Configures the CPU frequency scaling (IOW, puts the CPU in "performance" mode, instead of the slower "powersave" mode).
   * - scylla_cpuset_setup
     - Configures which CPUs the ScyllaDB server threads run on.
   * - scylla_fstrim
     - Runs ``fstrim``, which cleans up unused blocks of data from your SSD storage device. It runs automatically if you run scylla_fstrim_set up (see below).
   * - scylla_fstrim_setup
     - Configures a job so that ``fstrim`` runs automatically.
   * - scylla_rsyslog_setup
     - Configures the "rsyslog" service, which is used to send logs to a remote server.
   * - scylla_selinux_setup
     - Disables SELinux for ScyllaDB.

.. _note-io:

.. include:: /getting-started/_common/note-io.rst

Bootloader Settings
-------------------
If ScyllaDB is installed on an Amazon AMI, the bootloader should provide the :code:`clocksource=tsc` and :code:`tsc=reliable` options. This enables an accurate, high-resolution `Time Stamp Counter (TSC) <https://software.intel.com/en-us/blogs/2013/06/20/eliminate-the-dreaded-clocksource-is-unstable-message-switch-to-tsc-for-a-stable>`_ for setting the system time.

This configuration is provided in the file :code:`/usr/lib/scylla/scylla_bootparam_setup`.

Remove Crash Reporting Software
-------------------------------
Remove the :code:`apport-noui` or :code:`abrt` packages if present, and set up a location and file name pattern for core dumps.

This configuration is provided in the file :code:`/usr/lib/scylla/scylla_bootparam_setup`.

Set Up Network Time Synchronization
-----------------------------------
It is highly recommended to enforce time synchronization between ScyllaDB servers.

Run :code:`ntpstat` on all nodes to check that system time is synchronized. If you are running in a virtualized environment and your system time is set on the host, you may not need to run NTP on the guest. Check the documentation for your platform.

If you have your own time servers shared with an application using ScyllaDB, use the same NTP configuration as for your application servers. The script :code:`/usr/lib/scylla/scylla_ntp_setup` provides sensible defaults, using Amazon NTP servers if installed on the Amazon cloud, and other pool NTP servers otherwise.

Set Up RAID and Filesystem
--------------------------
XFS is the recommended file system for ScyllaDB's data in production. ScyllaDB is tested primarily on XFS, which handles asynchronous appending writes better than ext4 and btrfs. Outside developer mode, :code:`scylla_io_setup` refuses a data directory on a file system that makes asynchronous direct I/O writes wait, such as btrfs; see :doc:`this article </troubleshooting/error-messages/kb-fs-not-qualified-aio>`.

The script :code:`/usr/lib/scylla/scylla_raid_setup` performs the necessary RAID configuration and XFS filesystem creation for ScyllaDB.

Arguments to the script are

* :code:`-d` specify disks for RAID
* :code:`-r` MD device name for RAID
* :code:`-u` update /etc/fstab for RAID

On the ScyllaDB AMI, the RAID configuration is handled automatically in the :code:`/usr/lib/scylla/scylla_prepare script`.

CPU Pinning
-----------

After you install ScyllaDB, run the :ref:`scylla_setup <system-configuration-scripts>` script.
ScyllaDB should not share CPUs with any CPU consuming process. In addition, when running ScyllaDB on AWS, we recommend pinning all NIC IRQs to CPU0 (due to the same reason). As a result, ScyllaDB should be prevented from running on CPU0 and its hyper-threading siblings. To verify that ScyllaDB is pinning CPU0, use the command below:
If the node has four or fewer CPUs, don't use this option.

To verify:

.. code-block:: shell

   cat /etc/scylla.d/cpuset.conf 


Example output:

.. code-block:: shell

   --cpuset `1-15,17-31`

Networking
----------
 
 To configure networking, we recommend running the ``perftune.py`` script with 
 the following parameters:
 
 * ``--tune net``
 * ``--nic <your network interface name>``

See :doc:`Seastar Perftune </operating-scylla/admin-tools/perftune>` for details.

Configuring ScyllaDB
--------------------
Configuration for ScyllaDB itself is in the :ref:`ScyllaDB Configuration <admin-scylla-configuration>` section of the administration guide.

Development System Configuration
--------------------------------
*The following item is not required in production.*

When working on DPDK support for ScyllaDB, enable hugepages.

.. code-block:: shell

   NR_HUGEPAGES=128
   mount -t hugetlbfs -o pagesize=2097152 none /mnt/huge
   mount -t hugetlbfs -o pagesize=2097152 none /dev/hugepages/
   for n in /sys/devices/system/node/node?; do
       echo $NR_HUGEPAGES > $n/hugepages/hugepages-2048kB/nr_hugepages;
   done

Huge page configuration is written to :code:`/etc/sysconfig/scylla-server` by the script :code:`/usr/lib/scylla/sysconfig_setup`




Related Topics
--------------

:ref:`System Limits <limits-system>` - lists the resource limits ScyllaDB runs with under systemd.

:doc:`Increase ScyllaDB resource limits over systemd </kb/scylla-limits-systemd>` - explains how to override them.

.. include:: /rst_include/advance-index.rst
