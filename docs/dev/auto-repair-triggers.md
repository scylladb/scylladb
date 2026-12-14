# Auto repair triggers

The tablet repair scheduler, part of the tablet load balancer (`service/tablet_allocator.cc`),
selects tablets for automatic repair on two independent triggers. This document describes how
the size-based one gets its input and how the two are combined. The options and their
operational meaning are in the user documentation, `docs/features/automatic-repair.rst`; how
the options are registered and resolved is in [cluster_config.md](cluster_config.md).

## Triggers

`needs_auto_repair()` evaluates every trigger for a tablet and selects it if any fires:

- **Time**: the time since the tablet's last repair has reached
  `auto_repair_threshold_in_seconds`. `0` disables this trigger only.
- **Size**: the average unrepaired SSTable size of the tablet's replicas has reached
  `auto_repair_threshold_size_fraction` of their average SSTable size, and at least
  `auto_repair_threshold_min_size_in_bytes`. A fraction of `0` disables this trigger only.

Each trigger is counted on its own (`auto_repair_needs_repair_by_time_nr`,
`auto_repair_needs_repair_by_size_nr`), so a tablet both selected is counted by each.

## How the unrepaired size reaches the coordinator

Whether an SSTable is repaired follows from its `repaired_at` against the tablet's
`sstables_repaired_at`, which only the replica can evaluate. The load stats RPC is the channel
that carries per-tablet numbers to the topology coordinator, so the replica measures the
unrepaired size there (`tablet_storage_group_manager::table_load_stats()`) and reports, per
tablet, a `locator::tablet_unrepaired_size`:

- `unrepaired_size`: the bytes of the SSTables repair has not covered.
- `sstables_size`: the bytes of all SSTables. The fraction is taken of this, not of the tablet
  size the balancer uses, which also counts logstor data that repair does not classify.
- `sstables_repaired_at`: the tablet's repair state the measurement was taken against.

The map travels beside `tablet_load_stats` in `load_stats`, not inside it: that struct is
`final` in the IDL, so it cannot grow a field without breaking the wire format. Reporting it is
gated by the `TABLET_UNREPAIRED_LOAD_STATS` cluster feature.

Measuring walks every SSTable of a table, so a node does it only for tables where the trigger
can fire: auto repair enabled, incremental repair available and a fraction above `0`.
`storage_service::load_stats_for_tablet_based_tables()` decides that with
`resolve_auto_repair_settings()`, the function the load balancer uses, so the two agree unless
a node's `auto_repair_enabled_default` differs from the coordinator's.

The coordinator uses a tablet's measurement only when every replica reported one taken against
the tablet's current `sstables_repaired_at`. Load stats are refreshed periodically, so right
after a repair the coordinator still holds pre-repair sizes; without that check it would select
the tablet again on every round until the next refresh. In every other case - a replica that
does not report, a table the replica leaves out, stale stats - the tablet is left to the time
trigger. An option change that turns the size trigger on therefore takes effect on the load
stats refresh that follows it.

## Plan order

Only the head of a repair plan is scheduled; the rest is dropped and the plan is rebuilt on the
next round. The plan is ordered by:

1. User requests.
2. Forced repairs (the `tablet_keep_repairing` error injection).
3. `auto_repair_urgency()`, descending: the larger of the time since the last repair over the
   repair interval and the unrepaired fraction over the size threshold. Either term reaching 1
   is what selects the tablet.
4. Unrepaired fraction, descending.
5. Time since the last repair, descending.
6. Tablet id, so that equal candidates keep the same order from one plan to the next. The
   per-node repair limit relies on that; see
   [tablet_repair_max_shards_percent](tablet_repair_max_shards_percent.md).

The size term of the urgency is capped at `max_auto_repair_size_urgency` (10), its bound at the
default fraction of `0.1`, while the time term grows every round. A tablet selected by the
interval is therefore never behind the ones selected on size alone for more than ten intervals,
however small the fraction is set. The unrepaired fraction as the next key keeps size-selected tablets
that sit at the cap ordered among themselves.

## Telling why a tablet was repaired

The repair plan carries the decision made for each tablet, and the topology coordinator logs
it when it schedules the repair:

```
Scheduling tablet repair tablet=<gid> request_type=auto_repair trigger=size unrepaired_fraction=0.231 urgency=2.310
```

The unrepaired fraction is printed for a size-selected tablet only. A tablet both triggers
selected is reported as selected by size. The trigger is not persisted, so the `Initiating` and
`Finished tablet repair` lines of the same repair, which correlate by tablet id, do not repeat
it. The whole plan, including the tablets that were not scheduled, is logged with the
`tablet_dump_repair_plan` error injection.
