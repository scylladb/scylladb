# Limiting tablet repairs per node

This document describes tablet_repair_max_shards_percent, a cluster config option that limits the
number of tablet repairs a node takes part in at the same time to a percentage of its shards.

## Problem

Tablet repair, whether requested by a user (for example by Scylla Manager) or started by
automatic repair, is scheduled by the topology coordinator. Each tablet repair is a
transition of kind repair. By default, transitions are scheduled onto every shard, so every
shard of every node takes part in a tablet repair at the same time. Repair runs at a low
priority, but its IO and CPU still raise the latency of the user requests served by the same
shard, and with every shard repairing no request avoids it.

None of the existing knobs lowers the number of repairing shards:

- The streaming concurrency limits cannot go below one tablet per shard.
- Scylla Manager's --intensity and --parallel apply to vnode repair only. The tablet repair
  API takes no such parameters, and automatic repair does not go through Manager at all.
- stream_io_throughput_mb_per_sec caps the streaming IO class, which also slows tablet
  migration and node operations.

## The option

tablet_repair_max_shards_percent is the maximum number of tablet repairs a node takes part in at
the same time, as the repair master or as a follower, given as a percentage of the node's
shard count. It accepts 1 to 100. A node with S shards and a value of P takes part in at most
P * S / 100 tablet repairs, rounded down, and in at least one: the option cannot stop tablet
repair on a node. The default 100 means no per-node limit, so only the per-shard streaming
limit applies, as before the option existed.

| Shards | P = 1 | P = 10 | P = 25 | P = 50 |
|--------|-------|--------|--------|--------|
| 2      | 1     | 1      | 1      | 1      |
| 8      | 1     | 1      | 2      | 4      |
| 32     | 1     | 3      | 8      | 16     |
| 96     | 1     | 9      | 24     | 48     |

A percentage gives the same share of repairing shards on nodes of different sizes, so one
cluster-level value fits a cluster with mixed node sizes and stays valid when nodes are
resized. A value of 1 means one tablet repair per node on any node with fewer than 200
shards.

It is a native cluster config option with the node-oriented scopes (CLUSTER, DATACENTER,
RACK, NODE). It is replicated through group0, so every node sees the same value, and it takes
effect at the next scheduling decision without a restart. A datacenter that serves
latency-sensitive traffic can have a lower limit than the rest of the cluster:

```cql
ALTER CLUSTER WITH tablet_repair_max_shards_percent = 50;
ALTER DATACENTER dc_serving WITH tablet_repair_max_shards_percent = 10;
ALTER NODE 0a2c9b38-6e57-4d1f-8f2c-2b1f8e3d9c11 WITH tablet_repair_max_shards_percent = 1;
```

Only transitions of kind repair count and are limited: user-requested and automatic repair.
Repairs that are part of node operations (the rebuild_repair stage, restore) are neither
counted nor limited, so a low limit never slows down a replace or a decommission.

The option does not change how a tablet repair runs once it has started. It only decides
when the next one starts.

## Implementation

The limit is enforced in make_repair_plan in the tablet allocator, which already tracks the
streaming load of the transitions in progress and of the migrations in the plan being built.
It gains a counter of tablet repairs per node.

- When the scheduled load is collected, every transition of kind repair in a streaming stage
  increments the counter of each of its replica hosts.
- A candidate tablet is accepted only if every replica host has a counter below its limit and
  it passes the existing per-shard check. On acceptance, the counters of all its replica hosts
  are incremented.
- The limit of a host is computed from the value resolved through the cluster config manager
  with the host's datacenter, rack and host id, and from the host's shard count, once per
  host per plan.

No new transition stage, system.tablets column or RPC is needed.

### Reservation

Candidates are sorted with user requests first, then by how far past its auto repair
threshold each tablet is (see [auto repair triggers](auto-repair-triggers.md)), then by
tablet id. A tablet needs all its replica hosts below their limit, and all its replica
shards below the per-shard streaming limit, in the same plan. Without further rules, tablets
later in the order that share only some of those hosts or shards could take them one by one
as they become free, and the earlier tablet would wait for as long as such tablets exist.
With the default limits this happens to a tablet whose replicas are on different shard
numbers while every shard has another tablet due for repair.

To bound the wait, the first candidate in the order that is rejected, by the per-node limit
or by the per-shard streaming limit, reserves one repair slot on each of its replica hosts
and the streaming load of a repair on each of its replica shards for the rest of the plan:
both are counted like a repair when later candidates are checked. A host or shard of the
tablet that is at its limit starts no new repair, and the free ones are kept free, so the
tablet is scheduled once the repairs in progress on them finish. Later candidates can still
use the other free slots of those hosts and their other shards. The tablet id in the sort
order keeps the reservation on the same tablet from one plan to the next when the other keys
are equal.

The reservation is not counted for a candidate that was last repaired before the reserving
tablet started to wait, that is before its user request was made or before it passed its
auto repair threshold (or, for a tablet selected before its threshold, before its own last
repair). Such a candidate is scheduled as if nothing was reserved. The reservation therefore
keeps tablets from being repaired again and again while another one waits, and it costs
nothing while every tablet is repaired once, as in a repair of a whole table: there, holding
shards idle for the waiting tablet would only make the repair longer.

The repair time of a tablet is the time of the hints and batchlog flush its repair used, and
one flush is reused for up to repair_hints_batchlog_flush_cache_time_in_ms (60 seconds by
default). A tablet repaired shortly after the reserving one started to wait can therefore
record an older repair time and pass the reservation again, until a newer flush is used. The
wait of the reserving tablet is bounded by that time plus one repair of each tablet that
shares a host or shard with it.

One reservation covers both limits. With a separate reservation per limit a tablet could be
rejected by one limit in one plan and by the other in the next, and lose the hosts or shards
it did not reserve each time.

There is one reservation per plan, so at most one slot per host is held back at a time. The
reservation exists only while the repair plan is made: tablet migrations are planned first
and can take a shard the tablet waits for, which delays the tablet until the migration ends.

## Costs

- With a value of P, repairing a table takes up to 100 / P times longer, and longer than that
  on nodes where the limit is held at one repair. An operator either sizes the repair window
  for it or repairs more often: with incremental repair the work is proportional to the data
  written since the last repair.
- The share of repairing shards cannot go below one shard per node. On a node with 8 shards
  that is 12.5 percent, whatever the value.
- A node with a low limit also holds back repairs of tablets whose other replicas have a
  higher limit.
- The option does not shorten the latency impact of a repair on the shards that run it. It
  lowers the number of shards that repair at the same time.
- The free hosts and shards of the tablet holding the reservation are not given to tablets
  repaired since it started to wait. They can stay idle until its busy ones are free. This
  applies with the default value of the option too.

## Observability

The load balancer logs at debug level when it skips a tablet because a host is at its
tablet_repair_max_shards_percent limit, counting a slot reserved for an earlier candidate,
and which tablet takes the reservation together with the limit that rejected it.

## Compatibility

Every registered cluster config option has a cluster feature, and the option can only be set
once all nodes know it. A node that does not know the option behaves as with the default.
When the topology coordinator moves to another node, the new coordinator rebuilds the repair
counters from the transitions in progress.

## Testing

- test/boost/tablets_test.cc, test_tablet_repair_max_shards_percent: the scheduler respects the
  cluster and node values, counting both the repairs in the plan and those in progress, and
  allows one repair when the percentage is below one shard.
- test/boost/tablets_test.cc, test_tablet_repair_max_shards_percent_scales_with_shard_count:
  the same value allows more repairs on nodes with more shards.
- test/boost/tablets_test.cc, test_tablet_repair_max_shards_percent_reserves_hosts: a tablet
  rejected by the limit reserves its replica hosts against tablets repaired more recently.
- test/boost/tablets_test.cc, test_tablet_repair_max_shards_percent_reserves_one_slot: with a limit
  above 1 the reservation takes one slot per host and the other slots stay usable.
- test/boost/tablets_test.cc, test_tablet_repair_reserves_shards: a tablet rejected by the
  per-shard streaming limit reserves its replica shards against tablets repaired more recently.
- test/boost/tablets_test.cc, test_tablet_repair_shard_reservation_takes_host_slots and
  test_tablet_repair_max_shards_percent_reserves_shards: a tablet rejected by either limit
  reserves both its hosts and its shards.
- test/boost/tablets_test.cc, test_tablet_repair_reservation_skips_older_candidates: the
  reservation is not counted for a tablet last repaired before the reserving one started to wait.
- test/cluster/test_tablet_repair_max_shards_percent.py: on a live cluster, the per-node limit
  bounds the number of tablets in the repair stage at once.
