===================
System Requirements
===================

.. _system-requirements-supported-platforms:

Supported Platforms
===================
ScyllaDB runs on 64-bit Linux. The x86_64 and AArch64 architectures are supported (AArch64 support includes AWS EC2 Graviton).

See `OS Support by Platform and Version <https://docs.scylladb.com/stable/versioning/os-support-per-version.html>`_ for information about 
supported operating systems, distros, and versions.

See :doc:`Cloud Instance Recommendations for AWS, GCP, Azure, and OCI </getting-started/cloud-instance-recommendations>` for information
about instance types recommended for cloud deployments.

.. _system-requirements-hardware:

Hardware Requirements
=====================

It’s recommended to have a balanced setup. If there are only 4-8 :term:`Logical Cores <Logical Core (lcore)>`, large disks or 10Gbps networking may not be needed.
This works in the opposite direction as well.
ScyllaDB can be used in many types of installation environments.

To see which system would best suit your workload requirements, use the `ScyllaDB Sizing Calculator <https://www.scylladb.com/product/scylla-cloud/get-pricing/>`_ to customize ScyllaDB for your usage.



Core Requirements 
-----------------
ScyllaDB tries to maximize the resource usage of all system components. The shard-per-core approach allows linear scale-up with the number of cores. As you have more cores, it makes sense to balance the other resources, from memory to network.

CPU
^^^

On x86_64, ScyllaDB requires modern Intel/AMD CPUs that support the x86-64-v3 instruction set level (AVX2, BMI2, FMA and the rest) and PCLMUL, and will not boot without them.


ScyllaDB supports the following CPUs:

* Intel core: Haswell and later (2013)
* Intel atom: Gracemont and later (2021)
* AMD: Excavator and later (2015)
* Apple M1 and M2
* Ampere Altra
* AWS Graviton, Graviton2, Graviton3
* Google Axion


In terms of the number of cores, any number will work since ScyllaDB scales up with the number of cores. 
A practical approach is to use a large number of cores as long as the hardware price remains reasonable. 
Between 20-60 logical cores (including hyperthreading) is a recommended number. However, any number will fit. 
When using virtual machines, containers, or the public cloud, remember that each virtual CPU is mapped to a single logical core, or thread. 
Allow ScyllaDB to run independently without any additional CPU intensive tasks on the same server/cores as ScyllaDB.

.. _system-requirements-memory:

Memory Requirements
-------------------
The more memory available, the better ScyllaDB performs, as ScyllaDB uses all of the available memory for caching. The wider the rows are in the schema, the more memory will be required. 64 GB-256 GB is the recommended range for a medium to high workload. Memory requirements are calculated based on the number of :abbr:`lcores (logical cores)` you are using in your system. 

* Recommended size: 16 GB or 2GB per lcore (whichever is higher)
* Maximum: 1 TiB per lcore, up to 256 lcores
* Minimum: 

  - For test environments: 1 GB or 256 MiB per lcore (whichever is higher)
  - For production environments: 4 GB or 0.5 GB per lcore (whichever is higher)

.. _system-requirements-disk:

Disk Requirements
-----------------

SSD
^^^
We highly recommend SSD and local disks. ScyllaDB is built for a large volume of data and large storage per node.
You can use up to 100:1 Disk/RAM ratio, with 30:1 Disk/RAM ratio as a good rule of thumb; for example, 30 TB of storage requires 1 TB of RAM.
We recommend a RAID-0 setup and a replication factor of 3 within the local datacenter (RF=3) when there are multiple drives.  

HDD
^^^
HDDs are supported but may become a bottleneck. Some workloads may work with HDDs, especially if they play nice and minimize random seeks. An example of an HDD-friendly workload is a write-mostly (98% writes) workload, with minimal random reads. If you use HDDs, try to allocate a separate disk for the commit log (not needed with SSDs).

Disk Space
^^^^^^^^^^
ScyllaDB is flushing memtables to SSTable data files for persistent storage. SSTables are periodically compacted to improve performance by merging and rewriting data and discarding the old one. Depending on compaction strategy, disk space utilization temporarily increases during compaction. For this reason, you should leave an adequate amount of free disk space available on a node.
Use the following table as a guidelines for the minimum disk space requirements based on the compaction strategy:

======================================  ===========  ============  
Compaction Strategy                     Recommended  Minimum
======================================  ===========  ============  
Incremental Compaction Strategy (ICS)   70%          80%
--------------------------------------  -----------  ------------  
Leveled Compaction Strategy (LCS)       50%          80% 
--------------------------------------  -----------  ------------  
Time-window Compaction Strategy (TWCS)  50%          70%
======================================  ===========  ============

Use the default ICS unless you'll have a clear understanding that another strategy is better for your use case. More on :doc:`choosing a Compaction Strategy </architecture/compaction/compaction-strategies>`.
In order to maintain a high level of service availability, keep 50% to 20% free disk space at all times!

.. _system-requirements-network:

Network Requirements
====================

A network speed of 10 Gbps or more is recommended, especially for large nodes. To tune the interrupts and their queues, run the ScyllaDB setup scripts.

.. _system-requirements-software:

Software Requirements
=====================

The ``scylla_setup`` script and the :ref:`setup scripts <system-configuration-scripts>`
it runs use system tools that may not be installed on your system. If a tool is
missing, the script installs the package that provides it with the system
package manager (``yum``, ``apt-get``, or ``zypper``).

If your organization needs to approve the software installed on its servers,
review the following list and install the packages you need before you run
``scylla_setup``:

.. list-table::
   :widths: 30 30 40
   :header-rows: 1

   * - Package
     - Installed by
     - When
   * - ``xfsprogs``
     - ``scylla_raid_setup``, ``scylla_kernel_check``
     - ``mkfs.xfs`` is not available.
   * - ``mdadm``
     - ``scylla_raid_setup``
     - ``mdadm`` is not available.
   * - ``initramfs-tools``
     - ``scylla_raid_setup``
     - Debian and Ubuntu: ``update-initramfs`` is not available.
   * - ``libselinux-utils``, ``policycoreutils``, ``policycoreutils-python-utils``
       (``policycoreutils-python`` on Amazon Linux 2)
     - ``scylla_raid_setup``
     - CentOS, RHEL, and similar: the SELinux tools ``matchpathcon``,
       ``restorecon``, or ``semanage`` are not available.
   * - ``libselinux-utils``, ``policycoreutils``
     - ``scylla_coredump_setup``
     - RHEL 9 and similar: ``getenforce`` or ``semodule`` is not available.
   * - ``systemd-coredump``
     - ``scylla_coredump_setup``
     - Debian, Ubuntu, and SUSE: ``coredumpctl`` is not available.
   * - ``cpufrequtils``
     - ``scylla_cpuscaling_setup``
     - Debian and Ubuntu: ``cpufreq-set`` is not available.
   * - ``cpupowerutils`` (``cpupower`` on SUSE)
     - ``scylla_cpuscaling_setup``
     - Other distributions: ``cpupower`` is not available.
   * - ``chrony``, ``systemd-timesyncd``, ``ntp``, ``ntpdate``
     - ``scylla_ntp_setup``
     - No time synchronization service is running. The script uses the
       service that is already installed. If none is installed, it installs
       ``chrony`` on CentOS, RHEL, and similar, and ``systemd-timesyncd`` on
       other distributions.

If you install ScyllaDB with the :doc:`Unified Installer </getting-started/installation-common/unified-installer>`
(an offline installation), the scripts don't install any packages. Instead,
``scylla_setup`` skips the NTP setup and any setup step whose required package
is missing, and prints a warning that names the package. If you run a setup script directly and a package is missing,
the script prints ``Package "<name>" required.`` and exits.
