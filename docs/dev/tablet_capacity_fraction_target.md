<!--
Copyright (C) 2026-present ScyllaDB
SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
-->

# Tablet capacity fraction target

This document describes tablet_capacity_fraction_target, a cluster config option that sets the
fraction of a node's storage capacity that tablet replicas may use. It is a target: setting it
returns at once, and the load balancer moves tablet replicas in the background until the node
holds data in proportion to it.

## Problem

Decommission moves every tablet replica away from the node and then removes the node, in one
operation. Moving the tablets takes most of the time. Until it is done, nothing can be undone
cheaply: a decommission can be aborted, but the operator cannot first watch the cluster run
without the node and then decide to remove it or keep it.

There is also no way to give a node less data than its disk would allow, for example a node
whose disk is shared with something else, or a node that is about to be replaced.

## The option

tablet_capacity_fraction_target is the fraction of a node's storage capacity that the tablet load
balancer considers when placing tablet replicas. It accepts a number from 0 to 1. The default
1 uses the whole capacity, as before the option existed.

It is a native cluster config option with the node-oriented scopes (CLUSTER, DATACENTER,
RACK, NODE). It is replicated through group0, so every node sees the same value, and it takes
effect at the next load balancer run without a restart.

- A value between 0 and 1 scales the node's capacity, so the load balancer gives it
  proportionally less data than the other nodes.
- 0 means no tablet replicas on the node. The load balancer moves its replicas to other nodes
  and moves none to it, and new tables place none on it unless replication leaves no other
  choice.

This splits a decommission in two steps:

```cql
ALTER NODE 0a2c9b38-6e57-4d1f-8f2c-2b1f8e3d9c11 WITH tablet_capacity_fraction_target = 0;
-- wait until system.load_per_node shows tablets_allocated = 0 for the node
```

followed by `nodetool decommission`, which then has no tablets to move. The first step is
undone at any time with

```cql
ALTER NODE 0a2c9b38-6e57-4d1f-8f2c-2b1f8e3d9c11 WITH tablet_capacity_fraction_target = NULL;
```

after which regular balancing gives the node its share of the data again. Setting the option
on a rack or a datacenter empties all of its nodes.

Vnode-based keyspaces are not affected: their data still streams during the decommission.

## Implementation

### Resolving the value

The value is resolved through the cluster config manager with each node's datacenter, rack
and host id, into a locator::tablet_capacity_fraction_targets map, once per load balancer run and
once per allocation of tablets for new tables or a replication factor change. The placement
code in locator/ receives the map from its callers and does not depend on cluster config.

### Load balancer

For a node with a fraction between 0 and 1, the capacity used for its load (effective
capacity from load_stats, or the gross capacity under capacity-based balancing) is multiplied
by the fraction, in the load balancer's node_load and in the load_sketch. Everything that
compares loads then follows.

A node with fraction 0 keeps its full capacity, so that its shard loads remain meaningful,
and is marked drained, the flag that nodes being decommissioned or removed carry: the
balancer never picks it as a target, counts moving a replica off it as an improvement,
skips the convergence checks for it as a source, and leaves its shards out of the
capacity totals. A second flag, capacity_drained, tells it apart from a node drained by a
topology request, and changes the following:

- It is not one of the nodes to drain. A plan therefore never reports has_nodes_to_drain for
  it, which would stall the tablet draining stage of a concurrent decommission.
- Its replicas move as part of regular balancing: the node is a source when there are no
  nodes to drain, ordered before all non-drained sources. A drained node that still holds
  tablets makes the balancer run the inter-node plan even if the other nodes are balanced.
- Regular balancing is off when tablet balancing is disabled, so disabling balancing stops the
  emptying too. While nodes are drained for a topology request, only those nodes are sources,
  so the emptying waits, and the node is not a target for the drained replicas either.
- A replica with no viable target is skipped, not reported as a drain failure. It stays on the
  node, for example when the node is the only one of its rack and the keyspace has a replica in
  every rack. A later decommission of the node fails for the same reason it would have without
  the option.
- Sibling tablet co-location for merge is not postponed for it, as it is for nodes being
  drained by a topology request, because the node may hold replicas indefinitely.
- The tablet count sizing does not count its shards, like those of a node being drained.

The node still takes part in intra-node balancing, so that replicas which cannot leave it stay
balanced across its shards.

### New tables and replication factor changes

network_topology_strategy places the replicas of new tables, and the new replicas of a
replication factor increase, with a load_sketch based on tablet counts. The sketch scales each
node's capacity by its fraction. Nodes with fraction 0 are taken last:

- Within a rack, they come after all other candidate nodes.
- Racks whose remaining candidates all have fraction 0 come after the other racks, and such a
  rack goes to the end of the rotation once it runs out of other nodes. Rack balance is kept:
  a rack never gets a second replica of a tablet while another rack it could use has none.
- With replication per rack (rack lists), the replica in a rack goes to a node with fraction 0
  only if the rack has no other normal node.

The load balancer's RF change plan and rack list co-location plan pick targets by load, where
drained nodes come last.

## Observability

system.load_per_node shows the number of tablet replicas per node (tablets_allocated), which
reaches 0 when the node is empty. Its capacity and utilization columns report the physical
capacity, not the scaled one. The load balancer logs at debug level when it does not empty a
node because balancing is disabled.

## Compatibility

Every registered cluster config option has a cluster feature, and the option can only be set
once all nodes know it. A node that does not know the option behaves as with the default.
The value lives in group0, so a new topology coordinator sees the same value as the old one.

## Testing

- test/boost/tablets_test.cc, test_tablet_capacity_fraction_target_zero_empties_node: a node
  with target 0 is emptied without a drain or drain failure in any plan, and is filled again
  when the value is removed.
- test/boost/tablets_test.cc, test_tablet_capacity_fraction_target_scales_capacity: nodes with
  the same capacity and targets 0.5, 1 and 0.5 hold data in the ratio 1:2:1, and evenly once
  the targets are removed.
- test/boost/tablets_test.cc, test_tablet_capacity_fraction_target_zero_keeps_needed_replicas:
  with one node per rack and a replica in every rack, the node keeps all its replicas and
  nothing fails.
- test/boost/tablets_test.cc, test_tablet_capacity_fraction_target_zero_with_balancing_disabled:
  disabled balancing stops the emptying, also during a decommission of another node, whose
  replicas do not move to the node.
- test/boost/tablets_test.cc, test_tablet_capacity_fraction_target_zero_new_tables and
  test_tablet_capacity_fraction_target_zero_new_tables_numeric_rf: new tables place no
  replicas on nodes with target 0 unless a rack they need has no other node, with rack lists
  and with a numeric replication factor.
- test/cluster/test_tablet_capacity_fraction_target.py, test_tablet_capacity_fraction_target:
  on a live cluster, a node with target 0 is emptied, refilled when the value is removed, and
  emptied again before a decommission that then moves no tablets.
- test/cluster/test_tablet_capacity_fraction_target.py, test_tablet_capacity_fraction_target_half:
  two nodes report the same capacity, faked with data_file_capacity, and a target of 0.5 on
  one of them gives a 2:1 split of the replicas, back to 1:1 when the target is removed. The
  tables stay empty, so the test writes no data to the host's disk.
