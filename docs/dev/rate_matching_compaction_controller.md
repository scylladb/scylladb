# The Rate-Matching Compaction Controller

The compaction controller sets the shares of regular compaction: how much CPU it gets
when it competes with reads and writes. Scylla has two controllers:

- `backlog_proportional`, the default, described in [compaction_controller.md](compaction_controller.md);
- `rate_matching`, described here.

The `compaction_controller` cluster config option selects one, for the whole cluster, a
datacenter, a rack or a node. It can be changed at runtime, either way.

## Why another controller

The backlog controller sets the shares from the backlog: how much compaction work is
pending. But the backlog says how much work there is, not how fast it has to be done.
That depends on how fast the work was created. Light writes and heavy writes can show
the same backlog, yet need very different shares.

The worst case is a node serving mostly reads, with a trickle of writes. Small
compactions keep up with the flushes, using a few percent of the CPU. Every so often, a
large tier becomes ready to compact, the backlog jumps, and the backlog controller
raises the shares, up to the maximum. Compaction bursts, and the reads slow down or time
out. It didn't have to rush: the tier holds data written over the last half hour, and
it can be compacted at about the rate it came in.

The goal of the rate-matching controller is for compaction to keep up with ingestion,
and no more. It spreads compaction out, so that one compaction ends about when the next
has to start. It must not let compaction fall further and further behind either: the
sstables would pile up, and reads would touch more and more of them.

## How it works

The controller compares two rates, summed over the compaction groups of a shard:

- the **target**: how fast compaction has to run to keep up;
- the **achieved** rate: how fast it actually runs.

Every minute, it moves the shares toward the target.

### The target

Only regular compaction is driven by the controller. Major, cleanup, reshape and the
other kinds have compaction types of their own, and don't count.

The compaction strategy computes the target from the shape of each table. For ICS, a
tier with at least `min_threshold` runs has work pending. Its compaction should end by
the time the tier fills up again, that is, once another `min_threshold` runs arrive. A
tier at the threshold therefore needs the rate data arrives in it. A tier with more runs
than the threshold is behind, and asks for more, so it catches up a little at a time. A
tier below the threshold needs nothing. A table in good shape has a target of 0.

The rate data arrives in a tier, its inflow, comes from what the compaction group
measures:

- The tier the flushed sstables land in receives every flushed byte: its inflow is the
  flush rate over the last 30 minutes.
- Each tier above it receives what survived the compactions below it. The **survival
  ratio** is the part of the data a compaction reads that it writes back out: 1 when all
  the data is unique, lower when data is overwritten or deleted.

Only ICS computes a target for now. With other strategies, the target is what compaction
achieves, which leaves the shares where they are.

### The shares

The shares are scaled by the ratio of the target to the achieved rate:

    shares = shares * (target / achieved) ^ responsiveness

The responsiveness, 0.3 by default, makes each update move only part of the way, since
the rates are averaged over minutes and react slowly to the shares. An update changes the
shares by at most x2, either way, and keeps them between 50 and the maximum shares.

The achieved rate is measured over two windows: 5 minutes, for what compaction does now,
and 30 minutes, the window of the target. The shares go up only when compaction is behind
over both, and down only when it is ahead over both. When the two disagree, the shares
stay, so a short pause or burst of compaction doesn't move them. With nothing pending,
the shares go down.

The controller doesn't need to know how much CPU it takes to compact a byte: if
compaction falls short of the target, the shares go up until it doesn't.

A ratio is used rather than a difference, as in a PID controller, because the right
change in shares for being 1 MB/s short depends on the workload: it is a lot for a
trickle of writes, and nothing when compacting at 400 MB/s. The ratio works the same at
50 shares and at 1000.

### Restarts and tablet migration

After a restart, or when a tablet moves to another node, a compaction group's rates start
empty, though its sstables may hold a backlog built at a high rate. To avoid that, a
memtable flush stores the group's rates in the sstables it writes, and compaction keeps
the newest of them. A group uses the newest rates of the sstables it loads or receives
until its own rates cover their whole window.

### Ingestion discount

While the data is only being ingested and hardly read, compaction can fall a little
behind: a tier then compacts more runs at once, so the data is rewritten fewer times. The
target is discounted only when all of these signals agree:

| Signal | No discount | Full discount |
|---|---|---|
| Survival ratio of compaction | 95% or less | 100% |
| Reads of the table per write | 1% or more | no reads |
| Sstables a point read touches | 1.1 or more | 1 or less |
| Disk utilization | 80% or more | less than 80% |

Between the two ends, a signal allows part of the discount. The weakest signal decides,
so one signal ruling it out is enough. The disk utilization is a hard switch. Under the
full discount, a tier grows to at most twice the threshold, so compaction can still catch
up once the ingestion ends.

## Configuration

All the options are cluster config options, at every node-oriented scope. See
[Cluster Config](../cql/cluster-config.rst).

| Option | Default | What it does |
|---|---|---|
| `compaction_controller` | `backlog_proportional` | Which controller sets the shares. |
| `compaction_rate_matching_controller_shadow_mode` | `false` | Runs the rate-matching controller alongside the backlog controller, without setting the shares, to compare them. |
| `compaction_rate_matching_controller_rate_window_in_seconds` | `1800` | The window of the flush rate and the target. |
| `compaction_rate_matching_controller_achieved_window_in_seconds` | `300` | The short window of the achieved rate. |
| `compaction_rate_matching_controller_responsiveness` | `0.3` | How strongly each update moves the shares. |
| `compaction_rate_matching_controller_max_step` | `2` | The most one update can change the shares by. |
| `compaction_normalization_factor` | `30` | For the backlog controller: the backlog, relative to memory, at which it reaches the maximum shares. |

The windows apply to the compaction groups and tables created after they change.

## Observing it

- Metrics in the `compaction_manager` group: `rate_matching_controller_shares`,
  `rate_matching_controller_target_bytes_per_second` and
  `rate_matching_controller_achieved_bytes_per_second`.
- The `compaction_rates` logger, at debug level, logs every update of the controller,
  and what each table's target is made of: its pending tiers, their inflow and need, and
  the ingestion signals.
- In shadow mode, the controller logs the shares it would set, and why, at most once
  every 30 seconds per shard.

## Known limitations

- Only ICS computes a target. Don't enable the controller on nodes with tables of other
  strategies yet.
- When compaction is limited by the disk rather than the CPU, more shares don't make it
  faster, and the shares may climb without effect.
