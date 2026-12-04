# Plan: let a package upgrade restart a node on a KHO kernel (SCYLLADB-6919)

## Problem

A rolling upgrade by packages from 2026.4.0 to 2027.1.0~dev stops at the
first node. `scylla_prepare` exits with status 1:

```
ERROR: Kexec HandOver is enabled in the running kernel. It keeps memory the kernel cannot use for its own allocations,
```

The node runs the Ubuntu `7.0.0-1018-aws` kernel. Scylla 2026.4.0 started
on the same kernel one hour before the upgrade.

## Cause

- `dist/common/scripts/scylla_util.py:302` `kho_enabled()` reads
  `/boot/config-$(uname -r)`. The Ubuntu 7.0 kernel sets
  `CONFIG_KEXEC_HANDOVER=y` and `CONFIG_KEXEC_HANDOVER_ENABLE_DEFAULT=y`.
  `/proc/cmdline` has no `kho=` option. The function returns `True`.
  It returns `False` when the config file is missing, so the file exists
  and has both lines.
- `dist/common/scripts/scylla_prepare:146` `refuse_kexec_handover()`
  finds no `--memory`, `-m` or `--reserve-memory` and exits with status 1.
- Commit c737649327 added this refusal. Its message says that a node on
  a KHO kernel does not start after a package upgrade until a reboot
  with `kho=off`.
- A package upgrade runs neither `scylla_kernel_memory_setup` nor a
  reboot. The upgrade guide
  `docs/upgrade/upgrade-guides/upgrade-guide-from-2026.x-to-2026.4`
  tells the user to stop the node, upgrade the packages and start the
  node. So the documented procedure stops at the first node.

## Options

### A. Warn in place of the refusal (recommended)

`scylla_prepare` prints the KHO text as a warning and continues. The node
then has the same exposure to KHO as with 2026.4 on the same kernel.
`scylla_setup` keeps its red message, and `scylla_kernel_memory_setup`
keeps `kho=off` for the next boot.

1. In `refuse_kexec_handover()`, change the `ERROR:` text to `WARNING:`.
2. Remove the `sys.exit(1)` call.
3. Rename the function to `warn_kexec_handover()` and update its caller.
4. Change the text "To start anyway" to say that an explicit `--memory`
   or `--reserve-memory` removes the warning.
5. Change the `test_prepare_refuses_kexec_handover` test in
   `test/dist_test/test_prepare_sysconfig.py` to expect exit status 0
   and the warning text.
6. Update the `scylla_kernel_memory_setup` row in
   `docs/getting-started/_common/system-configuration-index.rst`.
7. Update the message of `scylla_setup` at
   `dist/common/scripts/scylla_setup:516`.

### B. Keep the refusal and document a reboot

1. Add a step to the upgrade guides: on a KHO kernel, run
   `scylla_kernel_memory_setup` and reboot before the start of the node.
2. Add the same step to the SCT upgrade test in
   `scylladb/scylla-cluster-tests`.

A user who follows an older copy of the guide still gets a node that
does not start.

### C. Size the reserve from the KHO scratch

1. Read the size of the KHO scratch in `scylla_prepare`.
2. Add it to the reserve of Scylla in place of the refusal.

The kernel interface that gives the scratch size is not confirmed. The
plan needs a way for `scylla_prepare` to pass a reserve to Scylla.

## Open questions

- Do the owners of c737649327 accept option A? The refusal protects
  large arm64 nodes from an OOM kill.
- Must the deb `postinst` and the rpm `%post` add `kho=off` to the
  bootloader on upgrade? This plan does not change the bootloader on
  upgrade.
- Must 2026.4 and 2026.3 get the same change? SCYLLADB-6849 and
  SCYLLADB-6850 backport the refusal there.
