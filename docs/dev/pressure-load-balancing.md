# Pressure load balancing

The size based load balancer (see [size-based-load-balancing.md](size-based-load-balancing.md))
equalizes the disk utilization of nodes and shards. Per-table balance is only a preference
among the moves which bytes already justify. So a small or hot table can sit on one shard
and never be spread, and byte noise above the balance threshold keeps migrating tablets in a
cluster whose data does not change.

The pressure load balancer is a second planner for the inter-node and intra-node balancing
of `make_plan()`. Its first goal is the tablet count of each table on each shard. It moves
bytes only to keep nodes safe and within a utilization tolerance. It lives in
`service/tablet_load_balancer_engine.{hh,cc}`, which knows nothing of token metadata: the
allocator (`make_engine_plan()` in `service/tablet_allocator.cc`) describes the nodes,
shards, counts and movable candidates, and gets back moves.

# When it is used

The planner is selected with `tablet_load_balancer_algorithm: pressure`, and used only when
`enforce_rack_list` is on as well. It needs every planning scope to be a rack, which holds
one replica of each tablet: fair shares over a whole DC would be wrong for racks of unequal
capacity, and `enforce_rack_list` guarantees rack scopes.

The size based planner still plans:

* when `enforce_rack_list` is off (with one warning),
* drains, shuffle mode, non-table-aware balancing and forced capacity based balancing,
* a cluster which does not yet report tablet sizes, for example during an upgrade.

Resize, repair, RF change and co-location planning are the same for both planners.

# Measures

A candidate is one move, or a same-table swap of two tablets. It is graded by the exact
change it causes in three measures of imbalance over the nodes in the rack:

1. **Safety**: per node, how far its utilization is above the safety threshold
   (`tablet_load_balancer_safety_threshold`, 0.90 by default, at most 0.99). The term is
   convex, and turns linear past a knee, so it keeps a gradient however full a node is.
2. **Tablet counts**: per (table, shard), how far the count is outside the floor and ceiling
   of the table's fair share. Also, with a lower weight, how far the tablet total of each
   shard and node is outside the bounds of its fair share.
3. **Node utilization**: per node, how far its utilization is outside a band around the
   rack's mean.

The fair share of a shard is its node's share of the rack's capacity, divided evenly among
the node's shards. Shard capacities are taken relative to the smallest shard and rounded to
quarters, so that capacity jitter does not move the count targets. A node without capacity
gets no share.

The three changes are summed into one pressure. A candidate is accepted if it relieves more
than a fixed minimum per move, and does not raise the safety measure: safety is not traded
for the other goals. Among equal candidates the one moving fewer bytes wins, an inter-node
byte costing more than an intra-node one.

The best candidate is applied while one is accepted, up to one batch per round: the largest
shard count of a node in the rack, plus one if the last pick is a swap. With unchanged
inputs every accepted move lowers the pressure, so the planner reaches a placement where it
plans nothing.

# Utilization tolerance

Bytes are balanced only when a node leaves the utilization tolerance
(`tablet_load_balancer_utilization_tolerance`, 0.05 by default). The tolerance narrows as
the rack fills: it is the full value up to 50% mean utilization, and a quarter of it at 90%.

A Schmitt trigger decides whether reducing the node utilization measure counts: it turns on
when a node is further from the mean than the tolerance, and off when every node is within
0.4 of it. The measure itself always uses the inner band, so a candidate which pushes a node
further out is charged even while the trigger is off.

# Hard limits

These filter candidates before they are graded:

* No node may take bytes which would put its disk above `critical_disk_utilization_level`.
  The disk includes other files, such as the commitlog: the allocator passes the raw
  capacity less the effective one as the node's other bytes. The moves of a round stream
  before any source is cleaned up, so a swap's incoming bytes count in full. The bytes a
  node sends, in the same round or in migrations still in flight, count as on its disk
  until cleanup, though the node loads count those migrations as done. For a migration in
  flight, the allocator adds the leaving replica while the load stats still report its
  size; once it stops reporting, in cleanup, the other bytes count it. A move between the
  shards of a node hard-links the sstables, so it takes no more space. While one is in
  flight, both shards may report the tablet and the effective capacity counts it twice, so
  the allocator adds such a move from `write_both_read_new` to its end. Stats taken while
  both shards reported still count the tablet twice after the move ends, until the next
  refresh, and nothing adds it then.
* A node which reports its disk above the critical utilization takes nothing. With
  `force_effective_capacity_to_raw_disk_capacity` the effective capacity is the raw one, so
  the other files are not seen. With `data_file_capacity` it is the configured one, and the
  other files count as the raw capacity less it, whatever they take. Either way this report
  is the only sign of the other files as they are.
* A node may end above the safety threshold, and fuller than it was, only if the candidate
  takes bytes off a fuller node. The safety measure alone does not ensure this between
  nodes of different capacity, where a byte counts less on the bigger one.
* The replication constraints, the streaming limits of each shard, and no moves of strongly
  consistent tablets between the shards of a node.

The moves of a round are added to the plan together, or none of them if the streaming
limits do not take them all, since half of a swap may be unacceptable alone.

Logstor tablets are balanced like sstable tablets, by their live record bytes, as the
size-based planner does. Their storage differs: every shard preallocates a pool of logstor
files, and a logstor tablet moves between the free segments of the pools, so the move does
not change the disk usage of either node, unless the files are sparse. The effective
capacity counts the whole pool, so its free segments look free to incoming sstables, and
the free segments a logstor tablet needs on its destination are not checked. Load stats do
not report a node's logstor space, which both would need. A logstor move between the shards
of a node in flight is added like an sstable one, since the pools of both shards hold its
records until cleanup.

# Candidate generation

Grading every candidate against every destination would be too slow, so generators propose
a shortlist each time the best candidate is chosen:

* **Per-table excess**: from the shard most above a table's ceiling to the best shards
  below it, and to the best one on the source's node.
* **Per-table deficit**: to shards below a table's floor, which the excess generator misses
  when no shard is above its ceiling (counts 3, 3, 3, 1 on four shards).
* **Totals**: from shards and nodes above their total bounds to those below.
* **Node utilization and safety**: from nodes above the mean to nodes below it, fullest and
  emptiest first, with moves and same-table swaps. A swap moves bytes without changing a
  count. A node above the safety threshold may also be relieved to a node above the mean,
  if that one is below the threshold.

A cheap pre-filter keeps destinations which cannot pass the hard limits out of the
shortlists.

# Tablet sizes

The size based planner counts every tablet as at least `minimal_tablet_size_for_balancing`,
so that its byte balance spreads small tablets. The pressure planner balances counts
directly, so its node loads use the reported sizes: with the floor, empty tablets would look
like data and could hide a real utilization gap. RF change planning and the load sketch keep
the floor, so that new replicas of small tablets are spread over nodes and shards.

# Configuration

| Option | Default | Range |
|---|---|---|
| `tablet_load_balancer_algorithm` | `size-based` | `size-based` or `pressure` |
| `tablet_load_balancer_safety_threshold` | 0.90 | greater than 0, at most 1; above 0.99 counts as 0.99 |
| `tablet_load_balancer_utilization_tolerance` | 0.05 | greater than 0, less than 1 |

All three are scylla.yaml options and also cluster config options at the CLUSTER scope (see
`docs/cql/cluster-config.rst`), so that `ALTER CLUSTER` sets one value for every node and a
change of the topology coordinator does not change the planner. A change wakes the
topology coordinator.

The planner's trigger state is kept per rack in the tablet allocator, and reset on
leadership loss and when the planner is deselected.

# Known limits

* Bytes across the shards of a node are not a goal; they are balanced by tablet count.
* A move must relieve more than the minimum, so a shard one tablet off a share of hundreds is
  left alone.
* While a node is drained, the size based planner plans the whole rack.
* Planning a round costs more than with the size based planner, mostly in the search for the
  best candidate.
* A rack planned by this planner adds its moves in one turn, while the size based planner
  yields to the other scopes after each migration.

# Testing

`SCYLLA_TABLET_LB_ALGORITHM=pressure` in the environment of `test.py` runs the Boost and
cluster tests with this planner, and turns on `enforce_rack_list` with it. The engine's own
tests in `test/boost/tablets_test.cc` drive `sblb::make_plan()` directly, round by round.
