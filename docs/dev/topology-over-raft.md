# Topology state machine

The topology state machine tracks all the nodes in a cluster,
their state, properties (topology, tokens, etc) and requested actions.

Node state can be one of those:

- `none`             - the new node joined group0 but has not bootstrapped yet (has no tokens and data to serve)
- `bootstrapping`    - the node is currently in the process of streaming its part of the ring
- `decommissioning`  - the node is being decommissioned and stream its data to nodes that took over
- `removing`         - the node is being removed and its data is streamed to nodes that took over from still alive owners
- `replacing`        - the node replaces another dead node in the cluster and it data is being streamed to it
- `rebuilding`       - the node is being rebuild and is streaming data from other replicas
- `normal`           - the node does not do any streaming and serves the slice of the ring that belongs to it
- `left`             - the node left the cluster and group0

Nodes in state left are never removed from the state.

Nodes in state `left` may still appear as tablet replicas in host_id-based replica sets
(`effective_replication_map::get_replicas()`), but they never appear in IP-based replica sets, e.g. those returned by
`effective_replication_map::get_natural_endpoints()`.

State transition diagram for nodes:

```mermaid
stateDiagram-v2
    none --> bootstrapping: join
    none --> replacing: replace
    state bootstrapping {
        bs_join_group0 : join_group0
        bs_left_token_ring : left_token_ring
        bs_commit_cdc_generation : commit_cdc_generation
        bs_write_both_read_old : write_both_read_old
        bs_write_both_read_new : write_both_read_new
        [*] --> bs_join_group0
        bs_join_group0 --> bs_left_token_ring: rollback
        bs_join_group0 --> [*]: rejected
        bs_join_group0 --> bs_commit_cdc_generation
        bs_commit_cdc_generation --> bs_write_both_read_old
        bs_commit_cdc_generation --> bs_left_token_ring: rollback
        bs_write_both_read_old --> bs_write_both_read_new: streaming completed
        bs_write_both_read_old --> bs_left_token_ring: rollback
        bs_write_both_read_new --> [*]
        bs_left_token_ring --> [*]
    }
    state replacing {
        rp_join_group0 : join_group0
        rp_left_token_ring : left_token_ring
        rp_write_both_read_old : write_both_read_old
        rp_write_both_read_new : write_both_read_new
        [*] --> rp_join_group0
        rp_join_group0 --> rp_left_token_ring: rollback
        rp_join_group0 --> rp_write_both_read_old
        rp_join_group0 --> [*]: rejected
        rp_write_both_read_old --> rp_write_both_read_new: streaming completed
        rp_write_both_read_old --> rp_left_token_ring: rollback
        rp_write_both_read_new --> [*]
        rp_left_token_ring --> [*]
    }
    bootstrapping --> normal: operation succeeded
    bootstrapping --> left: operation failed
    replacing --> normal: operation succeeded
    replacing --> left: operation failed
    none --> left: topology coordinator rejects the node
    normal --> rebuilding: rebuild
    normal --> decommissioning: leave
    normal --> removing: remove
    state decommissioning {
        de_tablet_migration0 : tablet_migration (draining)
        de_tablet_migration1 : tablet_migration
        [*] --> de_tablet_migration0
        de_tablet_migration0 --> [*]: aborted
        de_left_token_ring : left_token_ring
        de_write_both_read_old: write_both_read_old
        de_write_both_read_new : write_both_read_new
        de_rollback_to_normal : rollback_to_normal
        de_rollback_to_normal --> de_tablet_migration1
        de_tablet_migration0 --> de_write_both_read_old
        de_tablet_migration1 --> [*]
        de_write_both_read_old --> de_write_both_read_new: streaming completed
        de_write_both_read_old --> de_rollback_to_normal: rollback
        de_write_both_read_new --> de_left_token_ring
        de_left_token_ring --> [*]
    }
    state removing {
        re_tablet_migration0 : tablet_migration (draining)
        re_tablet_migration1 : tablet_migration
        [*] --> re_tablet_migration0
        re_tablet_migration0 --> [*]: aborted
        re_left_token_ring : left_token_ring
        re_write_both_read_old : write_both_read_old
        re_write_both_read_new : write_both_read_new
        re_rollback_to_normal : rollback_to_normal
        re_rollback_to_normal --> re_tablet_migration1
        re_tablet_migration1 --> [*]
        re_tablet_migration0 --> re_write_both_read_old
        re_write_both_read_old --> re_write_both_read_new: streaming completed
        re_write_both_read_old --> re_rollback_to_normal: rollback
        re_write_both_read_new --> re_left_token_ring
        re_left_token_ring --> [*]
    }
    rebuilding --> normal: streaming completed
    decommissioning --> left: operation succeeded
    decommissioning --> normal: operation failed
    removing --> left: operation succeeded
    removing --> normal: operation failed
```

A node state may have additional parameters associated with it. For instance
'replacing' state has host id of a node been replaced as a parameter.

Additionally to specific node states, the entire topology can also be in one of the transitioning states listed below.
Note that these are not all states, as there are other states specific to tablets described in the following sections.

- `join_group0` - a join request from a bootstrapping/replacing node has been accepted. The node joins group 0 and,
    in the case of a bootstrapping node, receives bootstrap tokens.
- `commit_cdc_generation` - a new CDC generation data was written to internal tables earlier
    and now we need to commit the generation - create a timestamp for it and tell every node
    to start using it for CDC log table writes.
- `write_both_read_old` - one of the nodes is in a bootstrapping/decommissioning/removing/replacing state.
    Writes to vnodes-based tables are going to both new and old replicas (new replicas means calculated according
    to modified token ring), reads are using old replicas.
- `write_both_read_new` - as above, but reads are using new replicas.
- `left_token_ring` - the decommissioning or removing node left the token ring, but we still need to wait until other
    nodes observe it and stop sending writes to this node. A decommissioning node sends out its pending hints
    while handling this state's `barrier_and_drain`. For decommission, we tell the node to shut down,
    then remove it from group 0. For removenode, the node is already down, so we skip the shutdown step.
    We also use this state to rollback a failed bootstrap or decommission.
- `rollback_to_normal` - the decommission or removenode operation failed. Rollback the operation by
    moving the node we tried to decommission/remove back to the normal state.
- `lock` - the topology stays in this state until externally changed (to null state), preventing topology
    requests from starting. Intended to be used in tests which want to prevent internally-triggered topology
    operations during the test.

When a node bootstraps, we move the topology to `join_group0` state, where we add
the node to group 0, create new tokens for it, and create a new CDC generation.
Then, we enter the `commit_cdc_generation` state. Once the generation is committed,
we enter `write_both_read_old` state. After the entire cluster learns about it,
streaming starts. When streaming finishes, we move to `write_both_read_new`
state and again the whole cluster needs to learn about it and make sure that no
reads that started before this point exist in the system. Finally we remove the
transitioning state.

Decommission, removenode and replace work similarly, except they don't go through
`commit_cdc_generation`. Both decommission and removenode go through the
`left_token_ring` state to run a global barrier ensuring all nodes are aware
of the topology change before the operation completes.

The state machine may also go only through the `commit_cdc_generation` state
after getting a request from the user to create a new CDC generation if the
current one is suboptimal (e.g. after a decommission).

Committed CDC generations are continually published to user-facing description
tables. This process is concurrent with the topology state transitioning and
does not block its further progress.

The state machine also maintains a map of topology requests per node.
When a request is issued to a node the entry is added to the map. A
request is one of the topology operation currently supported: `join`,
`leave`, `replace`, `remove` and `rebuild`. A request may also have parameters
associated with it which are also stored in a separate map.

Note that some nodes may require work but the topology as a whole does not
transition. An example of this is the `rebuilding` state which does not change
the topology but requires streaming data.

Separately from the per-node requests, there is also a 'global' request field
for operations that don't affect any specific node but the entire cluster. These
are the currently supported global topology operations:

- `new_cdc_generation` aka `check_and_repair_cdc_streams`
- `cleanup`
- `keyspace_rf_change`
- `truncate_table` Truncate for keyspaces with tablets is implemented as a topology
   request in order to serialize it with other topology operations (migration, repair)
   and avoid issues with data resurrection when truncate is executed during tablet
   migrations. Truncate has only one implicit transition stage. When the topology
   coordinator executes the truncate request, it issues truncate RPCs to nodes which
   contain replicas of the table being truncated or of its views. It uses [sessions](#Topology guards)
   to make sure that no stale RPCs are executed outside of the scope of the request.
- `restore_tablets` See [Tablet restore transition](#tablet-restore-transition) below.
- `prepare_migration` Creates a tablet map for every table of a keyspace, the first phase
   of a vnodes-to-tablets migration. It is executed by the topology coordinator rather than
   by the node which received the API call, for two reasons. The coordinator is a singleton,
   so two concurrent migrations of the same keyspace cannot interleave their writes. And the
   request is stored in group0, so it survives coordinator failover. The tablet maps of a
   large keyspace do not fit into a single group0 command, so the coordinator writes as many
   as fit and leaves the request in the queue; the next pass, possibly on another
   coordinator, continues with the tables which have no map yet, and the request is
   completed together with the last of them. Every command is a regular guarded topology
   change, so all nodes see each part as soon as it commits. The request records the tables
   which had no map when it was made, together with their tablet count targets. The targets
   are computed once, by the node which received the API call, so that they don't depend on
   which coordinator writes which table's map. A request which fails drops the maps of the
   tables it records, in the command which fails it, so that it leaves nothing behind for
   the operator to clean up. Gated by the `PREPARE_MIGRATION_AS_TOPOLOGY_OPERATION` cluster
   feature.

## Tablet draining

Presence of node requests of type `leave` (decommission) and `remove` will cause the load
balancer to start migrating tablets away from those nodes. Until they are drained
of tablets, the requests are in paused state and are not picked by topology
coordinator for execution.

Paused requests are also pending, the "topology_request" field is engaged.
The node's state is still `normal` when request is paused.

Canceling the requests will stop the draining process, because absence of a request
lifts the draining state on the node.

When tablet scheduler is done with migrating all tablets away from a draining node,
the associated request will be unpaused, and can be picked by topology coordinator
for execution. This time it will enter the `write_both_read_old` transition and proceed
with the vnode part.

This allows multiple requests to drain tablets in parallel, and other requests to not be blocked
by long `leave` and `remove` requests.

## Zero-token nodes

Zero-token nodes (the nodes started with `join_ring=false`) never own tokens or become
tablet replicas. Hence, the logic described above is significantly simplified for them.
For example, a bootstrapping zero-token node completes the transition on the
`join_group0` state, as the following tasks (like creating a new CDC generation,
streaming, and tablet migrations) are unneeded.

# Load balancing

If there is no work for the state machine, tablet load balancer is invoked to
check if we need to rebalance. If so, it computes an incremental tablet migration
plan, persists it by moving tablets into transitional states, and moves the state machine
into the tablet migration track. All this happens atomically from the perspective
of group0 state machine.

The tablet migration track also invokes the load balancer and starts new migrations
to keep the cluster saturated with streaming. The load balancer is invoked
on transition of tablet stages, and also continuously as long as it generates
new migrations.

If there is a pending topology change request during tablet migration track,
the load balancer will not be invoked to allow for current migrations to drain,
after which the state machine will exit the tablet migration track and allow pending topology
operation to start.

The exception is a pending join request. Bootstrap can preempt the tablet migration
track and take over the state machine before all active tablet transitions finish.
The tablet transitions remain recorded in tablet metadata and the state machine
returns to the tablet migration track when the join ends, if any tablet transitions are still
pending. This holds for every way the join can end: the node finishes bootstrapping, joins as a
zero-token node, is not accepted, or is rolled back. As a safety net, the coordinator also
resumes the tablet migration track before it handles a global request (such as TRUNCATE) if it
finds tablet transitions while no transition state is set.
Other node operations still wait for the tablet migration track to finish before they
can take over the state machine.

The reason why the load balancer is part of the main state machine and excludes with other topology
changes is that we want to share the infrastructure for fencing between vnode-based topology
changes and tablet migration. This calls for some way to mutually exclude the two so that they
don't interfere with each other. The simplest is to make them part of the same state machine.

When the topology state machine is not in the tablet_migration track and no bootstrap
preemption is in progress, it is guaranteed that there are no tablet transitions in the system.
During bootstrap preemption, tablet transitions may exist outside the tablet_migration track,
but they are not removed or rolled back and will be resumed by returning to tablet_migration.

Tablets are migrated in parallel and independently.

## Node replace with tablets

Tablet replicas on the replaced node are rebuilt after the replacing node is already in the normal state and
the replaced node is in the left state.

Until old replicas are rebuilt, the availability in the cluster is reduced. If another node becomes unavailable, we
may have two unavailable replicas for some tablets. Admin needs to know that and not start rolling restart for example.
To avoid surprises, the replaced node waits on boot for tablet replicas to finish rebuilding
so that admin sees the replace as finished after availability was restored.

### Impact on repair

When tablet is rebuilt in the background after replace, its primary replica may be on the node which is no
longer in topology. This means that running repair -pr on all nodes will not repair such a tablet, but it's safe
with regards to tombstone gc because by default expiry is decided per table per token range
based on actual repair time of that range. Unrepaired tablets will not have their token range marked as repaired.

If tombstone gc mode is set to timeout, make sure all tablets are repaired within gc_grace_seconds
e.g. run full table repair with tablet migration disabled.

# Tablet transitions

Tablets can undergo a process called "transition", which performs some maintenance action on the tablet which is
globally driven by the topology change coordinator and serialized per-tablet. Transition can be one of:

- migration - tablet replica is moved from one shard to another on a different node

- intranode_migration - tablet replica is moved from one shard to another within the same node

- rebuild - new tablet replica is rebuilt from existing ones, possibly dropping old replica afterwards (on node removal or replace)

- rebuild_v2 - same as rebuild, but repairs a tablet and streams data from one replica, instead of streaming data from all replicas

- repair - tablet replicas are repaired

- restore - tablet replicas download SSTables from object storage during cluster-wide backup restore

Each tablet has its own state machine for keeping state of transition stored in group0 which is part of the tablet state. It involves
these properties of a tablet:

- replicas: the old replicas of a table (also set when not in transition)
- new_replicas: the new replicas of a tablet which will become current after transition
- stage: determines which replicas should be used by requests on the coordinator side, and which
  action should be taken by the state machine executor.
- transition: the kind of tablet transition (migration, rebuild, etc.). Affects the behavior of stages and actions
  performed in those stages.

Currently, the tablet state machine is driven forward by the tablet migration track of the
topology state machine.

The "stage" serves two major purposes:

1. Firstly, it determines which action should be taken by the topology change coordinator on behalf
   of the tablet before it can move to the next step. When stage is advanced, it means that
   expected invariants about cluster-wide state relevant to the tablet, associated with the next stage, hold.

2. Also, stage affects which replicas are used by the coordinator for reads and writes.
   Replica selectors are stored in tablet_transition_info::writes and tablet_transition_info::reads,
   which are directly derived from the stage stored in system tables.

The invariants of stages of an eventually-consistent tablet, which hold as soon as the stage is committed
to group0, are listed below. A strongly-consistent tablet reuses some of these stages under other names,
but these invariants don't apply to it; its own are in
[Strongly-consistent tablets](#strongly-consistent-tablets).

1. allow_write_both_read_old

    Precondition: transition info in group0 is filled with information about migration.

2. write_both_read_old

    Precondition: All old and new replicas:

    1. see the transition info from step 1 via local token metadata and effective replication maps.

    2. are prepared for receiving writes for the local tablet replica.

3. streaming

    Precondition: All writes that will be stored by any replica in the old or the new set,
    which are executed on behalf of a successful request, will reach CL in both old and new replica sets.
    This ensures that when step 4 is reached, the new replica set will reflect all successful writes
    either by the means of coordinator replication or by the means of streaming.

4. write_both_read_new

    Precondition: New tablet replicas contain all the writes which reached the matching leaving tablet replicas
    before step 3.

5. use_new

    Precondition: All read requests started after this, and which complete successfully, use the new replica set.

6. cleanup

    Precondition: No write request will reach tablet replica in the database layer which does not belong to the new replica set.

7. repair

    Precondition: The old and new replica set should be the same if the tablet transition kind is repair.

State transition diagram for tablet migration stages:

```mermaid
stateDiagram-v2
    state if_state <<choice>>
    [*] --> allow_write_both_read_old
    allow_write_both_read_old --> write_both_read_old
    write_both_read_old --> streaming
    streaming --> write_both_read_new
    write_both_read_new --> use_new
    use_new --> cleanup
    cleanup --> end_migration
    end_migration --> [*]
    [*] --> repair
    repair --> end_repair
    end_repair --> [*]
    allow_write_both_read_old --> cleanup_target: error / cancel
    write_both_read_old --> cleanup_target: error / cancel
    streaming --> cleanup_target: error / cancel
    write_both_read_new --> if_state: error
    if_state --> use_new: more new replicas
    if_state --> cleanup_target: more old replicas
    cleanup_target --> revert_migration
    revert_migration --> [*]
```

The above state transition state machine is the same for those tablet transition kinds: migration, intranode_migration, rebuild.

In rebuild_v2 transition kind streaming stage is followed by the rebuild_repair stage:

```mermaid
stateDiagram-v2
    state if_state <<choice>>
    [*] --> allow_write_both_read_old
    allow_write_both_read_old --> write_both_read_old
    write_both_read_old --> rebuild_repair
    rebuild_repair --> streaming
    streaming --> write_both_read_new
    write_both_read_new --> use_new
    use_new --> cleanup
    cleanup --> end_migration
    end_migration --> [*]
    allow_write_both_read_old --> cleanup_target: error / cancel
    write_both_read_old --> cleanup_target: error / cancel
    rebuild_repair --> cleanup_target: error / cancel
    streaming --> cleanup_target: error / cancel
    write_both_read_new --> if_state: error
    if_state --> use_new: more new replicas
    if_state --> cleanup_target: more old replicas
    cleanup_target --> revert_migration
    revert_migration --> [*]
```

The repair tablet transition kind is different. It transits only to the repair and end_repair stage because no token ownership is changed.

The restore tablet transition kind is also simple. It uses the `restore` stage, followed by the `restore_repair`
stage when the restore repairs the tablet, and does not change token ownership. See the
[Tablet restore transition](#tablet-restore-transition) section below for details.

The behavioral difference between "migration" and "intranode_migration" transitions is in the way "streaming" stage
is performed. In case of intra-node migration, streaming is done by fast duplication of data by creating hard links to
sstable files on the destination shard. Original sstable files on the source shard will be removed by the standard "cleanup" stage.

Invariants:

1. [INV-TABL-1] When tablet is not in transition, the storage layer (database) on any node contains writes for keys which
    belong to the tablet only if that shard is one of the current tablet replicas.
    During transition, previous replicas may contain writes.

2. [INV-TABL-2] There is at most one transition per tablet happening at a time in the cluster. Operations started
   on behalf of previous transitions can still run in the cluster, but they can have no side effects. This is ensured
   by the proper use of the topology guard mechanism (see the "Topology guards" section).

### Cancelling tablet transitions

A tablet transition can be cancelled, which makes the coordinator roll it back instead of running
it to completion. `tablet_mutation_builder::cancel_transition()` clears the transition's session,
which aborts whatever the replicas started for the current stage, and marks the transition
cancelled. `locator::can_cancel_tablet_transition()` lists the stages which can be cancelled: the
migration stages up to and including `streaming`, where writes still go to the leaving replica so
rolling back loses nothing, and `repair`. Later migration stages roll forward, and `restore` cannot
be cancelled.

A migration is marked with the `cancel` flag. Writing it is gated on the `TABLET_TRANSITION_CANCEL`
cluster feature, since an old coordinator would not understand why the session was cleared. The
replicas' `tablet_metadata_guard` aborts on the flag too, which is what stops the raft config syncs
of a strongly-consistent tablet. The coordinator rolls the transition back once the actions it
started for the stage have finished, onto the track a failed transition takes: `cleanup_target`,
or `sc_remove_pending` first for a strongly-consistent tablet, which also gets a fresh session,
since its migration keeps one to the end. `del_transition()` clears the flag with the rest of the
transition.

A repair is marked the way `del_repair_tablet_request()` cancels one, by clearing the tablet's
`repair_task_info`; the coordinator then skips the repair and ends the transition. Only the
tablets in a repair transition are cancelled; the rest of the repair request is left alone.
Clearing `repair_task_info` is also how a repair request decides a tablet is finished, so a
cancelled tablet is dropped from the request rather than failed: a caller awaiting the request is
told it completed, and the tablet is counted neither as repaired nor as failed. Tracked in
[SCYLLADB-4581](https://scylladb.atlassian.net/browse/SCYLLADB-4581).

#### Unblocking a request to disable balancing

Global topology requests are serviced only once no tablet is in transition, and nothing bounds how
long a transition takes. Disabling tablet balancing is such a request, and Scylla Manager disables
balancing before taking a backup.

`set_tablet_balancing_enabled()` therefore waits for its request only for a grace period, and then
cancels whatever is still in flight and can be cancelled, so that the coordinator can service the
request. The grace period is a parameter of the call, defaulting to
`tablet_transition_abort_grace_period_in_seconds`, which defaults to 0: wait and cancel nothing.

One cancelling pass is enough: the queued request makes the coordinator preempt balancing, so the
balancer schedules no new transitions while the call waits. Transitions started through the tablet
api, or by a global request queued ahead of this one, can still appear and are waited for. Since
the request is queued whether or not balancing is already disabled, an operator can also use this
to recover from stuck transitions.

What cannot be cancelled is waited for:

- `restore` transitions, and transitions past the `streaming` stage.
- the migrations of a node drain. Disabling balancing doesn't stop a drain, so a cancelled drain
  migration would only be scheduled again. With `PARALLEL_TABLET_DRAINING` the migrations leaving
  a node whose request is paused are skipped; without it a drain has its own transition state, and
  nothing is cancelled.
- everything, on a cluster which does not support `TABLET_TRANSITION_CANCEL` yet. The call logs a
  warning.
- on object storage, the copy of the sstable already in flight: it takes no abort source.

An sstable which arrives at the pending replica while its table is being split is split before it
is added, which can take long. That split is not waited for: closing the session stops it, and
the sstable is dropped. This holds for file streaming, for mutation streaming, and for
`clone_locally_tablet_storage()` on the intra-node migration path.

`keyspace_rf_change` completes its request once it has created the `rebuild` transitions, so a
later request can cancel them. `maybe_retry_failed_rf_change_tablet_rebuilds()`, which re-drives
them, returns early while balancing is disabled, so such tablets stay below the keyspace's
replication factor until balancing is enabled again. Tracked in
[SCYLLADB-3948](https://scylladb.atlassian.net/browse/SCYLLADB-3948).

#### Aborting a single migration

Tablet migration tasks are abortable through the task manager, and aborting one cancels that
tablet's transition (`storage_service::cancel_tablet_transition()`), which the coordinator then
rolls back. The balancer may schedule the tablet again; to stop migrations, disable tablet
balancing.

Unlike the bulk path, a transition which is draining a node is not exempt here: the caller named
the tablet, and restarting a stuck drain stream is a legitimate reason to ask.

Only transitions which have a task id can be aborted this way. `rebuild` transitions created by
an RF change, and by `add_tablet_replica` / `del_tablet_replica`, carry no `migration_task_info`,
so they have no task and can only be cancelled in bulk.

## File-based streaming

The `streaming` stage of a tablet migration (and of `rebuild` / `rebuild_v2`)
transfers SSTables from the source replica to the destination. The mechanism
used depends on where the table's data is stored.

### Local-filesystem tables

For tables stored on local disks, the source node reads each SSTable component
file and transfers its raw bytes to the destination over the internal streaming
protocol (`TABLET_STREAM_FILES` RPC verb). The destination writes the received
bytes directly to disk and then loads the reconstructed SSTables into the table.

### Object-storage tables (S3 / GCS)

For tables backed by object storage, the SSTable data already resides in the
cloud — transferring the bytes over the network would be redundant and
expensive. Instead, ScyllaDB shares object-storage SSTables by reference:

Object-storage SSTable components are stored under a stable SSTable identifier,
using a prefix of the form
`sstables/{sstable_id}/{component}`. Each node
or shard that owns the SSTable creates a zero-length reference object under that
SSTable prefix: `.../{sstable_id}/refs/nodes/{host_id}/{generation}`. The
`generation` identifies the local registry entry, while `sstable_id` identifies
the shared component objects.

1. The source node takes a storage snapshot of the tablet's SSTables, holding
   `shared_sstable` references that keep the original cloud objects alive even
   if concurrent compaction would otherwise delete them.

2. For each SSTable, the source sends a `CLONE_SSTABLE` RPC to the destination
   node. The request carries the SSTable metadata (SSTable ID, generation,
   version, format, and state) rather than raw bytes.

3. If the cluster supports SSTable reference sharing, the destination node
   creates a new local registry entry and reference object that point at the
   existing SSTable ID. No component objects are copied.

4. During rolling upgrade, before all nodes support reference sharing, the
   destination falls back to a server-side copy of each component object (e.g.
   S3 `CopyObject`). In that path the destination uses a fresh SSTable ID
   derived from the destination generation and rewrites `Scylla.db` metadata to
   contain that ID.

No SSTable bytes traverse the network between source and destination. Only the
small `CLONE_SSTABLE` control messages are exchanged.

#### Crash safety

The migration protocol never marks source SSTables for deletion until the
destination has confirmed that its clones are loaded and sealed. Source SSTable
cleanup (`wipe()` → `"removing"` → `destroy()`) only runs during
`cleanup_tablet()`, which is triggered exclusively after the topology
coordinator advances to the `cleanup` stage — and that only happens after the
destination node has successfully added the cloned SSTables to its table. If a
clone RPC fails, the coordinator retries the whole migration without touching
the source SSTable registry; the source data is never at risk.

The `"removing"` registry state also arises when compaction runs concurrently
on the source *during* migration: `wipe()` marks the compacted-away SSTables as
`"removing"` while the migration snapshot holds `shared_sstable` references
that keep their cloud objects alive. If the node crashes before `destroy()`
completes the cloud cleanup, the `"removing"` entry survives and
`garbage_collect()` on the next startup retries the deletion before removing
the entry. The compacted data is not lost because compaction has already
incorporated it into new SSTables; any in-progress migration retries against
the current (post-compaction) SSTable set.

### Compaction of streamed SSTables

The SSTables of a tablet arrive at the destination one at a time, so until the
last one arrives the destination holds only some of them, and only some of the
fragments of the tablet's SSTable runs. Compaction must not work on such a
partial view: it would pick fewer SSTables than a size tier really has and
compact its own output again when the rest arrives, or merge fragments of
different runs.

So the destination holds the streamed SSTables back from compaction until the
streaming of the tablet completes:

- Each streamed SSTable is added to the maintenance set of its compaction
  group, which regular compaction doesn't look at. Reads see it right away, as
  they do any SSTable of the maintenance set.
- When `stream_tablet()` has received everything, from all the source
  replicas, `table::integrate_streamed_sstables()` moves the SSTables of the
  tablet's maintenance set into the main set and triggers compaction. They are
  not reshaped: the source replica's compaction strategy laid them out, and
  regular compaction continues from there.

SSTables which the destination writes meanwhile, for the writes it receives as
a pending replica, go to the main set and are compacted as usual.

Staging SSTables are not held back. Compaction skips them anyway until their
view updates are generated, and they go to the main set as before.

Nothing is persisted. After a restart the SSTables are loaded into the main
set like any other.

If streaming fails, the SSTables stay in the maintenance set. When the
coordinator rolls the migration back, the cleanup of the destination replica
deletes them, as it clears both sets. When it retries the streaming, they are
integrated together with the SSTables of the attempt which succeeds. They
should be dropped before the retry instead, as they may hold data which was
since deleted (SCYLLADB-7515).

A stream operation ends only after the handlers of its requests are done, and
a request which comes later fails, as its stream operation is not registered
anymore. So no SSTable is added to the maintenance set after the SSTables of
its tablet were integrated.

Splitting a tablet starts with off-strategy compaction, which would compact
the SSTables held back. So `split_all_storage_groups()` skips a tablet which
holds such SSTables: one in the `streaming` stage, with this replica as the
pending one, which has SSTables in the maintenance set of a compaction group
that isn't split yet. When it skipped tablets, the split monitor moves on to
the next table, and comes back to this one when token metadata changes, as it
does when the tablet leaves the `streaming` stage.

Only a tablet which began streaming before the split of its table was
requested can be in this state. Once the table is being split, the streamed
SSTables are split as they are added, into the compaction groups of the split
tablets, so a migration which starts later doesn't hold back the split. The
tablet can't be split while it is migrating anyway.

Operations which work on the maintenance set are the exception. Off-strategy
compaction, which also runs on behalf of major compaction and cleanup, moves
the SSTables it finds there into the main set, reshaping them first if needed,
and scrub writes its output to the main set. Running one of them on a table
while one of its tablets is being streamed in exposes that tablet's SSTables
to compaction early.

Intra-node migration, which clones the SSTables of the leaving shard into the
pending one rather than streaming them, does the same: the clones are added to
the maintenance set and `clone_locally_tablet_storage()` moves them into the
main set when all of them were added. If it fails midway, the clones which
were added wait in the maintenance set for the retry or for cleanup, like
streamed SSTables do.

Mutation-based streaming, the fallback when file streaming is disabled, is
not affected: the destination writes its own SSTables from the merged stream
of the source's, so there are no partial runs.

## Strongly-consistent tablets

For tablets belonging to a strongly-consistent table, the migration also changes the tablet's raft group
membership. A replica leaves the group in two changes: it is demoted to a non-voter, and removed by a later
stage. The pending replica joins as a non-voter and is promoted after its snapshot transfer.

```mermaid
stateDiagram-v2
    [*] --> start_migration
    start_migration --> sc_add_nonvoter
    sc_add_nonvoter --> sc_snapshot_transfer
    sc_snapshot_transfer --> sc_become_voter
    sc_become_voter --> use_new
    use_new --> cleanup
    cleanup --> end_migration
    end_migration --> [*]
    start_migration --> sc_remove_pending: error / cancel
    sc_add_nonvoter --> sc_remove_pending: error / cancel
    sc_snapshot_transfer --> sc_remove_pending: error / cancel
    sc_become_voter --> sc_rollback: error
    sc_rollback --> sc_remove_pending
    sc_remove_pending --> cleanup_target
    cleanup_target --> revert_migration
    revert_migration --> [*]
```

C is the current replica set and next the new one; L is the leaving replica and P the pending one.

| stage | voters / non-voters | serving | hosting | steps |
| --- | --- | --- | --- | --- |
| start_migration | C / none | C | C+P | none |
| sc_add_nonvoter | C / P | C | C+P | sync |
| sc_snapshot_transfer | C / P | C | C+P | transfer |
| sc_become_voter | next / L | C+P | C+P | barrier, sync |
| use_new | next / none | next | C+P | barrier, sync removing L |
| cleanup | next / none | next | next | cleanup RPC |
| end_migration | unchanged | next | next | barrier |
| sc_rollback, only from sc_become_voter | C / P | C+P | C+P | sync |
| sc_remove_pending | C / none | C | C+P | barrier, sync removing P |
| cleanup_target | C / none | C | C | cleanup RPC |
| revert_migration | unchanged | C | C | barrier |

- **voters / non-voters** is the configuration the stage's sync drives the group to (expected_raft_config()).
- **serving** is where a request with that view may run, whether it needs the leader or reads locally.
- **hosting** is where the group's raft server runs (hosts_raft_group()).
- A **sync** is the sync_raft_group_config RPC to the stage's serving set: every replica that can be
  elected at the stage, and every one whose configuration has to be checked. The leader proposes the
  change; the others catch up. The RPC carries the stage it was sent for and the migration's session, which
  a strongly-consistent migration keeps from the stage after start_migration to its end, so it identifies the
  migration. A replica whose tablet is at another stage, or in another migration, refuses it: driving the
  group towards the stage found there could run that stage's change before its barrier. A **barrier** is
  the global barrier_and_drain.
- With no leaving replica, use_new needs no barrier and no sync. With no pending replica, sc_become_voter
  needs no barrier. A failed sync of use_new, sc_rollback or sc_remove_pending is retried until it succeeds.

### Facts, invariants and steps

A request's *view* is the stage in the effective replication map it pinned. A request is *inside* m's raft
server from its call to acquire_server() on m until it drops the returned handle.

These facts and invariants take the place of the stage invariants of eventually-consistent tablets in
[Tablet transitions](#tablet-transitions). Correctness is argued with two facts, never with "the barrier
ran":

- **drained(h, K, S)**: on host h, nothing of kind K with a view older than S runs, and nothing can start
  with one. K is either requests (inside the group's server, or holding a map and about to enter it) or
  stage-scoped RPCs (snapshot transfer, cleanup). It stays true, because views only move forward. A global
  barrier(S) establishes it for every host and kind.
- **synced(S)**: the configuration is the stage's, non-joint, every expected voter has it and names a leader
  that is a voter of it. The sync of S establishes it; it holds until the next sync.

Invariants:

- **I1, leader coverage.** A leader a node of serving(V) may name is in serving(V), for every live view V.
  The one exception is below.
- **I2, membership.** A request inside m's server keeps m a member, with a running server, until it ends.
- **I3, storage.** Nothing reads or applies to m's tablet storage after its cleanup.
- **I4, nesting.** Of any two live views, one's serving set contains the other's, so a request is served
  within two routing hops.
- **I5, storage under the server.** A replica runs the group's raft server only while it has the tablet's
  storage. It holds on each replica by itself, with no barrier, because the replica derives both from
  its current tablet map, as described below.

A replica derives its local state for a tablet, such as its storage and its raft server, from its current
tablet map, on every update and at boot, never from having seen a particular stage. A replica that lags
in group0 applies several stage changes at once and sees only the newest. Code that reacts to seeing a
stage works only if every replica sees that stage, which only a barrier at the stage guarantees, and that
barrier then does a job no precondition states.

A stage S may be published only if every voter the group has, or is being changed to, and every leader a
node of serving(S) may name, is in serving(S), and serving(S) nests with every live serving set.

Only these steps put an invariant at risk:

| step | invariant at risk | precondition | drain on |
| --- | --- | --- | --- |
| sync that makes X a voter | I1 | drained(h, requests, S), S the first stage with X in serving(S) | every host of the group |
| sync that removes m, or m's teardown | I2 | drained(m, requests, S), S the first stage with m not in serving(S) | m |
| cleanup of m | I3 | m's server is gone, and m is drained as for its removal | m |
| deleting the transition | a stale cleanup RPC erases a later copy of the tablet | drained(m, RPCs, S), S the stage after the cleanup | m |

A sync handler starts only if its host sees the stage and migration it was sent for. An older sync of the
migration that is still running, such as sc_become_voter's when sc_rollback's starts, needs no barrier. The
newer sync reaches every replica that can lead, and succeeds only once each of them reports. On each
replica, before the newer handler first reads the configuration, the older handler's abort source is
cancelled: by the guard, when the replica applies the newer stage, and by the newer handler superseding it.
The older handler checks its abort source and appends its change with no suspension in between. So either
it saw the cancellation and proposes nothing more, or its change is already in the replica's log, where the
newer handler sees it and reverts it before reporting.

Every barrier in the table serves one of these needs; the others were dropped.

For example, start_migration runs no barrier. For an eventually-consistent tablet, that barrier satisfies
the precondition of write_both_read_old that P is prepared for writes: coordinators send writes to P as
soon as they see that stage. A strongly-consistent tablet takes writes only through raft, which reaches P
only through P's raft server, and by I5 P has the storage whenever it runs that server. Until P starts
the server, the leader's appends to P fail and are retried. No request is routed to P before
sc_become_voter, so P needn't see the transition info either.

Consequences:

- L is demoted at sc_become_voter and removed at use_new. Before use_new requests enter L's server, so its
  removal waits for their drain; once use_new is published L must not be a voter, or it could be elected
  outside the serving set. So one change can't do both.
- A server is torn down only by publishing a stage, after the drain and the removal: cleanup for L,
  cleanup_target for P. No request holds its gate then. The tablet cleanup waits for the teardown
  (groups_manager::wait_for_group_deletion()) before it removes the tablet's storage.
- synced() of a demoting stage makes every voter name a voter, so the data plane never meets a demoted
  leader, and routing info always names a leader in the serving set.

### A demoted replica can lead for one commit

Raft lets a server campaign as a non-voter of its newest configuration if, as far as it knows, that
configuration is uncommitted and it was a voter in the previous one. After L's demotion this happens if L's
commit index is below the demotion entry - L restarted before a later raft batch or a record release persisted
the commit, since store_commit_idx() does no IO, or the leader died within a tick of it - and L then reaches no
leader for an election timeout. L can win; on its first commit it sees it can't vote and hands leadership
over. For that one commit, requests with view use_new see a leader outside their serving set. The
coordinator forgets that leader and waits for the next one. The same holds for P after sc_rollback.

# Tablet resize

Each table has its resize metadata stored in group0.

Resize metadata is composed of:

- resize_type: it's the resize decision type, and can be either of 'split', 'merge' or 'none'
- resize_seq_number: a sequence number that globally identifies the resize; it's monotonically increasing
  and increased by one on every new decision.

In order to determine if a table needs resize, the load balancer will calculate the average tablet size
for a given table, which can be done by dividing average table size[1] by the tablet count.

[1]: The average size of a table is the total size across all DCs divided by the number of replicas across
all DCs.

## Tablet splitting

A table will need split if its average size surpasses the split threshold, which is 100% of the target
tablet size, which defaults to 5G. The reasoning is that after split we want average size to return
to the target size. By the same reason, merge threshold is 50% of target size.

The load balancer might also decide to cancel an ongoing split if it realizes that after split, a merge
will be needed. It does that, to avoid some back-and-forth, which is wasteful. Revoking an ongoing
decision is done by setting resize metadata with type 'none'.

When the load balancer decides to split a table, it sets resize_type field in metadata with 'split' and
sets resize_seq_number with the next sequence number, which is the current seq number -- loaded from
tablet metadata -- increased by 1.

All table replicas will listen for the need to split with a replica component named split monitor, that
wakes up on replication map updates, checks the need for split, and if so, it will start segregating the
storage of every tablet replica into left and right sides of the token range spanned by an individual
tablet. When a tablet replica has completed this work, it will then communicate its ready completion
status with the coordinator by loading (mirroring) the resize_seq_number from tablet metadata into its
local state,  which is pulled periodically by the coordinator.

When the coordinator realizes all tablet replicas have completed the splitting work, the load balancer
emits a decision to finalize the split request. The finalization is serialized with migration, as
doubling tablet count would interfere with the migration process.

When the state machine leaves the migration track, and there are tablets waiting for tablet split to
be finalized, the topology will transition into `tablet_resize_finalization` state. At this moment, there will
be no migration running in the system. A global token metadata barrier is executed to make sure that no
process e.g. repair will be holding stale metadata when finalizing split. After that, the new tablet map,
which is a result of splitting each preexisting tablet into two, is committed to group0.
The replicas will react to that by remapping its compaction groups into a new set which is, at least,
twice as large as the old one.

## Tablet merging

A table will need merge if its average size is below the merge threshold, which is 50% of the target
tablet size, which defaults to 5G. The reasoning is that after merge we want average size to return
to the target size. This hysteresis is important to avoid oscillations between splits and merges.

The initial tablet count (the parameter in schema) is respected while the table is in "growing mode".
Every table starts in this  mode and will leave it if for example there was a need to split beyond
the initial tablet count. After a table leaves the mode, the average size can be trusted to determine
that the table is shrinking.

When the load balancer decides to merge a table, the resize_type field in tablet metadata will be set
to 'merge' and resize_seq_number is bumped to the next sequence number.
Similar to split, the load balancer might decide to revoke an ongoing merge if it realizes that after
merge, a split will be needed.

The merge preparation phase is done by co-locating replicas of sibling tablets on the same node:shard,
through migrations (the mechanism). Unlike split, all the preparation is done by the coordinator.
We say that a pair of tablets are siblings if they will become one after merge. This is built on the
power-of-two constraint. For example, if a table has 4 tablets, the siblings are (0, 1) and (2, 3).
The co-location algorithm is simple. The balancer will produce a migration for "odd" tablet to follow the
"even" one. For example, a replica of tablet 1 will be moved to where a replica of tablet 0 lives.
If the "odd" tablet lives on the same node but on different shard, an intra-node migration is performed.

Without co-location, the merge completion handler wouldn't be able to find data of replicas to be merged
in the same location. Making it impossible for coordinator to merge the replica sets, and the replica
layer to combine the data together.

Merge has low priority, so the co-location migrations will be emitted when there's no more important
work to do (e.g. node draining or regular balancing). The regular balancing will not undo the co-location
work done so far by migrating co-located replicas together (treating them as merged).

Once the balancer realizes replicas of all sibling tablets are co-located, a decision will be emitted
to finalize the merge. A pair of sibling tablets is considered co-located if their replica sets are
equal, i.e. (s1 + s2) == s1.  The finalization is serialized with migration, as shrinking tablet count
would interfere with the migration process that requires tablet id stability.

When the coordinator leaves the migration track, and there are tables waiting for merge to be finalized,
the state machine will transition into `tablet_resize_finalization` state. At this moment, there will
be no migration running in the system. A global token metadata barrier is executed to make sure that no
process will hold stale topology when resizing the tablet map. That's important since the requests must
find a replica state consistent with the one in group0.
The handler of `tablet_resize_finalization` state will check if the decision is still to merge for a
table, and if so, the tablet map will have its size reduced by a factor of 2. When replicas of sibling
tablets are co-located, their replica sets can be merged into one, since (s1 + s2) == s1.
Once the new map is committed to group0, replicas will react to that by resizing their internal structure
to match the new tablet count, and also merging the compaction groups (sstable(s) + memtable) that
belonged to sibling tablets together.

# Co-located tables

Different tables within a keyspace can be co-located. This means they maintain the same tablet count, and the replica
sets for each pair of corresponding tablets are identical.

Within a group of co-located tables, one table is designated as the base table. The complete tablet map is stored in
system.tablets for the base_table. The tablet maps for the other dependent tables consist of only a reference to the
base table in the base_table column.  A table's co-location is determined at the time of its creation. Currently,
altering the co-location property of an existing table is not supported. When a table is created and its tablet map is
first created, it is determined whether the table should be co-located with another base table. If so, a tablet map
containing a reference to the base table is created, rather than allocating new tablets.

When handling tablet transitions, each operation (e.g. streaming, repair, cleanup) is applied to all tables in the
co-location group, because the transition state is shared with all co-located tables.

For many operations, it is more useful to work on groups of co-located tables as an atomic unit, instead of working on
each table independently. For example, when the tablets load balancer makes migration decisions or resize decisions, or
when generating migrations for keyspace_rf_change, add_tablet_replica, move_tablet in the storage service, we work on
table groups, with the base table as a representative of the group, and we write tablet mutations only to the tablet map
of the base table. This is because these operations generate migrations or tablet resize, which are shared operations
for co-located tables.

# Sharding with tablets

Each table can have different shard assignment for a given token computed from the placement of tablet replicas,
from table's tablet_map.

Generic code should not use static sharders, which only work with vnode-based tables. So it should not use
schema::get_sharder() or dht::static_shard_of(). It should use erm::get_sharder() instead:

```cpp
table& t;
auto erm = t.erm();
dht::sharder& sharder = erm->get_sharder(); // valid as long as erm is alive
```

A sharder obtained from effective_replication_map reflects the tablet_map in that particular version of topology.

Since effective_replication_map_ptr blocks topology barriers, it should not be held for long. If the
code is long-running but doesn't need to work with a particular topology version, it should use auto_refreshing_sharder.
It is a sharder implementation which automatically switches to the latest effective_replication_map_ptr of the table when it changes.

```cpp
dht::auto_refreshing_sharder sharder(table.shared_from_this());
```

If you use auto_refreshing_sharder, the results of sharder methods may be invalid after preemption point,
since effective_replication_map instance used to obtain the results may no longer be alive. This
means that operations which use such a sharder may escape from topology barrier and not be waited for.
Such users should ensure that barriers synchronize with those operations in some other ways, for
example by using the topology guard mechanism.

Reads and writes may use different shards on a given host during intra-node tablet migration. Local
replica acts as a coordinator for writes, which should respect the write replica set selector.
This selector is reflected in the set of shards returned by the sharder. But since the selectors for reads
may be different than for writes, the sharder provides separate methods for reads and writes. Reads should
use sharder::shard_for_reads(), while writes should use sharder::shard_for_writes().

## Tracking replica-side requests

Do I have to hold effective_replication_map_ptr around reading on the replica side?

No, it's enough that coordinator side holds it. If the coordinator side is no longer there,
there are no consequences to that read, so waiting for the read is not necessary.

Do I have to hold to effective_replication_map_ptr around writing on the replica side?

Yes. Topology coordinator needs to wait for all writes to a tablet replica before cleaning it up to uphold [INV-TABL-1].
Holding on to effective_replication_map_ptr on the coordinator side is not enough since the coordinator may
already time-out or restart.

Alternatively, if the writes are done on behalf of a topology operation (e.g. tablet migration), it's enough to use
the topology guard mechanism, and hold the guard around writes instead of effective_replication_map_ptr.

## Important differences from the static sharding

Unlike with static sharding, shards for a given key can change during node's life time.
This happens on tablet migration.

Unlike with static sharding, consecutive tokens are not owned by consecutive shards (modulo shard count).

## Shard assignment stability

When tablet is not in transition, each host may contain at most one tablet replica, so there is a single shard for a given
token and tablet sharder returns that shard, or shard 0 if there is no replica (for consistency with the current API).

The sharder reports a given shard to be the owning shard for a given token as long as either the previous or next
replica set has replica on that shard.

This is necessary regardless of what the current read or write selectors in the tablet_transition_info
are. The coordinator may use a different version of effective_replication_map. It may route read request to the leaving
replica when the leaving replica already sees the write_both_read_new stage. The read should still be served successfully
from the leaving tablet replica. Because of that, sharder responses should be stable throughout transition as to not
cause discrepancy between the coordinator-side view of topology and the replica-side view.
During transitions which are not intra-node migrations the coordinator decisions about target replica set may vary,
affected by read and write selectors, but replica-side decisions about shard ownership are constant.

Intra-node migration is the opposite. Coordinator-side decisions are constant but replica-side decisions of the sharder vary.
A node may have two shard-replicas for a given token, but it's enough to read from one of them. The sharder returns the
replica based on the current read selector. Similarly for writes, the sharder returns the set of owning shards based
on the current write selector. It may return either the previous shard, the next shard, or both.
Since coordinator decisions are not affected by stage changes during intra-node migration, this instability doesn't
cause discrepancy between coordinator-side decisions and replica-side decisions.

Also, due to fencing and barriers, coordinator-side version may be behind the replica-side version by at most one
stage transition. It may also be ahead of the replica-side version by at most one stage transition.

## Tablet replica placement vs sharding

There is a distinction between tablet replica placement on given shard and the shard used for routing requests.
A shard may be a replica of a tablet, but dht::sharder may not consider this shard for reads or writes yet.

For example, in allow_write_both_read_old stage, the pending replica is not used by the sharder for reads or writes yet.
The purpose of the stage is to ensure that tablet replica is prepared for receiving requests before any coordinator
routes requests to it. Similarly, when migration ends, requests stop being routed to the leaving replica before
tablet replica is cleaned up. So sharder may not return that shard for reads or writes but it still may be a replica of a tablet.

In general, dht::sharder is used for routing requests, so it should not be used to determine whether local shard
is a replica of a tablet. This is determined by tablet_map::has_replica().

# Topology guards

In addition to synchronizing with data access operations (e.g. CQL requests), we need to synchronize with
operations started by the topology change coordinator like streaming, repair, etc.
Those are distributed operations which involve several nodes.

The goal of tracking such operations is to make sure that they don’t have any side-effects beyond the
topology change process (e.g. tablet migration) they were started in. This invariant is the basis for
reasoning about correctness. For example, if streaming which started in migration X runs concurrently
with later repair migration Y of the same tablet, we can run into consistency issues,
e.g. old streaming can resurrect deleted data.

Example scenario:

```text
1. Tablet T has replicas {A, B, C}
2. Write (w1) of key K1 is replicated everywhere
3. Start migration of tablet T replica from A to D
4. Migration fails, but leaves behind an async part (s1) which later sends w1 to D
5. Migration is retried and completes
6. Write (w2) of Key K1 which deletes the key is replicated everywhere {D, B, C}
7. Tablet T is repaired
8. Tombstone for w2 is garbage-collected on D
9. s1 is applied to D, and resurrects K1 (bad!)
```

For tablets, the time window of those migrations is much smaller than with vnodes, because tablet migrations
are started automatically and tablets themselves are smaller so operations complete faster.

We don't want to use tracking by effective_replication_map_ptr for streaming, because we want to allow
unrelated migrations to start concurrently with streaming of some tablet. Using effective_replication_map_ptr
precludes that because it blocks the global token metadata barrier, so the tablet state machine would not be
able to make progress.

The solution is to use a tracking mechanism called topology guards, which is built on top of the concept of
"sessions" managed in group0.

Each topology operation runs under a unique global session, identified by UUID. Session life cycle is controlled by
the topology change coordinator, and part of the group0 state machine. For example, for streaming, session is created
when entering the "streaming" stage, and cleared when entering the next stage. Each stage which needs a session gets
its own unique session id assigned by the topology change coordinator. For tablets, session id is stored with
a given tablet in tablet_transition_info. Retried operations running within the same stage use the same session.

When topology operation starts, it picks up the current session id from group0 (e.g. tablet_transition_info::session)
and keeps it in the object called frozen_topology_guard. This object acts as a permit which identifies the scope of the operation.
It is propagated everywhere where the operation may have side effects. It must be materialized into a topology_guard object around
sections which do have side effects. Materialization will succeed only if the session is still open. If it succeeds,
the topology_guard will keep the session guard alive, which is tracked under the local session object.

When topology change coordinator moves to the next stage, it clears the session in group0. The next stage will
execute a global token metadata barrier, which does two things: (1) executes a raft read barrier and (2) waits
for all guards created under no longer open sessions to be released. Doing (1) ensures that the local node
sees that the session should be closed. The local state machine will initiate close on all sessions which are
no longer present in group0. Doing (2) ensures that any operation started under no longer open sessions is finished.
So executing a global token metadata barrier ensures that only operations started under still open sessions are running
or can start later. Stale RPCs which carry the permit of an already closed session will be rejected after the barrier
when they try to materialize the permit into topology_guard.

Because sessions are managed in group0, there is no room for races between topology change coordinator's decisions
about sessions and actual state of sessions on each node. Each node follows the group0 history, and will arrive at the same view
about sessions. Also, stale topology coordinators cannot close or create sessions and mess with the intent of the new coordinator.

Because each tablet uses its own unique session, the global token metadata barrier is not blocked by active streaming.

VNode-based operations also use this mechanism, but they use a single session for the whole topology, as they don't
need any parallelism.

# Topology state persistence table

The in memory state's machine state is persisted in a local table `system.topology`.
The schema of the table is:

```sql
CREATE TABLE system.topology (
    key text,
    host_id uuid,
    current_storage_mode text,
    datacenter text,
    ignore_msb int,
    intended_storage_mode text,
    node_state text,
    num_tokens int,
    rack text,
    rebuild_option text,
    release_version text,
    replaced_id uuid,
    ignore_nodes set<uuid> static,
    shard_count int,
    tokens set<text>,
    tokens_string text,
    topology_request text,
    transition_state text static,
    cleanup_status text,
    supported_features set<uuid>,
    request_id timeuuid,
    version bigint static,
    fence_version bigint static,
    committed_cdc_generations set<tuple<timestamp, timeuuid>> static,
    unpublished_cdc_generations set<tuple<timestamp, timeuuid>> static,
    global_topology_request text static,
    global_topology_request_id timeuuid static,
    enabled_features set<text> static,
    session uuid static,
    tablet_balancing_enabled boolean static,
    tablet_resize_enabled boolean static,
    upgrade_state text static,
    new_cdc_generation_data_uuid timeuuid static,
    new_keyspace_rf_change_ks_name text static,
    new_keyspace_rf_change_data frozen<map<text, text>> static,
    global_requests set<timeuuid_type> static,
    PRIMARY KEY (key, host_id)
)
```

This is a single-partition table, with `key = 'topology'`.

Each node has a clustering row in the table where its `host_id` is the clustering key. The row contains:

- `host_id`            -  id of the node
- `datacenter`         -  a name of the datacenter the node belongs to
- `rack`               -  a name of the rack the node belongs to
- `ignore_msb`         -  the value of the node's `murmur3_partitioner_ignore_msb_bits` parameter
- `intended_storage_mode` - if set, it indicates the intended storage mode for tables under vnodes-to-tablets migration
- `current_storage_mode` - the storage mode the node is currently running in for tables under vnodes-to-tablets migration; seeded as `vnodes` for every node when a migration is prepared, provided the feature below is enabled, then written by the node itself after it restarted and resharded, while `intended_storage_mode` is set for it, and cleared for all nodes on finalization. Null means the migration started before every node knew this column - an older release, or a cluster part-way through the upgrade that introduced it - and the mode is inferred from `system.tablet_sizes` instead. Requires the `TOPOLOGY_CURRENT_STORAGE_MODE` cluster feature
- `shard_count`        -  the node's `smp::count`
- `release_version`    -  the node's `version::current()` (corresponding to a Cassandra version, used by drivers)
- `node_state`         -  current state of the node (as described earlier)
- `topology_request`   -  if set contains one of the supported node-specific topology requests
- `tokens`             -  if set contains a list of tokens that belongs to the node
- `replaced_id`        -  if the node replacing or replaced another node here will be the id of that node
- `rebuild_option`     -  if the node is being rebuild contains datacenter name that is used as a rebuild source
- `num_tokens`         -  the requested number of tokens when the node bootstraps
- `tokens_string`      -  if set contains the `initial_token` value of the bootstrapping node
- `cleanup_status`     -  contains the cleanup status of the node (clean, needed, or running)
- `supported_features` -  if set contains the list of cluster features supported by the node
- `request_id`         -  the ID of the current request for the node or the last one if there is no current request

There are also a few static columns for cluster-global properties:

- `ignore_nodes` - if set, contains a list of node IDs to be ignored during remove or replace topology operations
                   and tablet-related operations such as migration, split, and merge.
- `transition_state` - the transitioning state of the cluster (as described earlier), may be null
- `committed_cdc_generations` - the IDs of the committed CDC generations
- `unpublished_cdc_generations` - the IDs of the committed yet unpublished CDC generations
- `global_topology_request` - if set, contains one of the supported global topology requests
- `global_topology_request_id` - if set, contains global topology request's id, which is a new group0's state id
- `new_cdc_generation_data_uuid` - used in `commit_cdc_generation` state, the time UUID of the generation to be committed
- `upgrade_state` - describes the progress of the upgrade to raft-based topology.
- `new_keyspace_rf_change_ks_name` - the name of the KS that is being the target of the scheduled ALTER KS statement
- `new_keyspace_rf_change_data` - the KS options to be used when executing the scheduled ALTER KS statement
- `global_requests` - contains a list of ids of pending global requests, the information about requests (type and parameters)
                      can be obtained from topology_requests table by using request's id as a look up key
- `version` - the current topology version
- `fence_version` - the current fence version
- `enabled_features` - the list of cluster features enabled by the cluster
- `session` - if set contains the ID of the current session
- `tablet_balancing_enabled` - if false, the tablet balancing has been disabled. The pending resize
  decisions are revoked in the same group0 command which disables balancing, because the load
  balancer makes no resize decisions while balancing is disabled.
- `tablet_resize_enabled` - if false, tablet splits and merges have been disabled: the load balancer
  makes no resize decisions. The pending ones are revoked in the same group0 command which disables
  resize.

# Join procedure

In topology on raft mode, new nodes need to go through a new handshake procedure
before they can join the cluster, including joining group 0. The handshake
happens during raft discovery and replaced the old `GROUP0_MODIFY_CONFIG`.

Because the upgrade procedure to raft-based topology is not fully automatic,
we support joining the cluster in the old way if the cluster is not upgraded yet.
The [relevant section](#choosing-how-to-join-a-cluster) describes how a node
decides which operation to use.

Two RPC verbs are introduced:

- `JOIN_NODE_REQUEST`
  Sent by the node that wishes to join the cluster. It contains some basic
  information about the node that will have to be verified. Some of them
  can be verified by the node that receives the RPC - which can result in
  an immediate failure of the RPC -  but others need to be verified
  by the topology coordinator.

- `JOIN_NODE_RESPONSE`
  Sent by the topology coordinator back to the joining node. It contains
  coordinator's decision about the node - whether the request was accepted
  or rejected.

The procedure is not retryable. If the joining node crashes before finishing it,
it might get rejected after restart. In order to retry adding the node, the data
directory must be deleted first.

## The procedure

If the node didn't join group 0, it sends `JOIN_NODE_REQUEST` to any existing
node in the cluster. The receiving node can either:

- Accept the request and tell the new node to wait for `JOIN_NODE_RESPONSE`.
- Reject the request. This can happen if:
  - The request does not satisfy some validity checks done by the receiving node
    (e.g. cluster name does not match),
  - There already is an existing request to join this node (which can happen if
    the node crashed during the previous attempt to join),
  - The node is already a part of the cluster,
  - The node was removed from the cluster.

The new node should not process `JOIN_NODE_RESPONSE` RPC until it is explicitly
ordered by node that handles `JOIN_NODE_REQUEST`. This is necessary so that
it doesn't accidentally process a join response from a previous attempt, if
there was any. Similarly, the group 0 server must not be started on the new node
until the `JOIN_NODE_REQUEST` RPC succeeds, otherwise, if it crashes during
the prodecude and disables some features before restart it might receive some
commands it is not prepared to understand.

The topology coordinator will read the request from `system.topology`. It will
perform additional verification that couldn't be done by the recipient
of `JOIN_NODE_REQUEST` (e.g. check whether the node supports all cluster
features). Then:

- If verification was successful, the node will be transitioned to `join_group0`
  state, then added to group 0 and `JOIN_NODE_RESPONSE` will be sent by
  the topology coordinator. Afterwards, the usual bootstrap/replace procedure
  continues.
- If verification was unsuccessful, topology coordinator will move the node
  to `left` state and then send a `JOIN_NODE_RESPONSE` to the joining node,
  rejecting it. 

In case of failures like timeouts, connection issues, etc., the topology
coordinator keeps retrying. Eventually, it can give up and just move the new
node to the `left` state, either due to a timeout or an operator intervention,
but this is not implemented yet.

# Choosing how to join a cluster

A bootstrapping node needs to determine whether to use raft topology operations
or not. In order to do so, group 0 discovery is performed which establishes
whether the node is supposed to create a new cluster or join an existing one:

- If the node creates a new cluster, it bootstraps in raft topology mode.
- If the node joins an existing cluster, it learns about a node which is already
  a part of the group 0. Such a node will already know whether the cluster
  operates in raft topology mode or not. It then issues `JOIN_NODE_QUERY`
  RPC which tells the new node how it should join the cluster.

# Upgrade from legacy topology to raft-based topology

Upgrading existing clusters to use raft-based topology operations is supported.
The process is not fully automatic because it needs to be triggered by the administrator
after making sure that no topology operations are running at the moment. This
limitation might be lifted in the future, and the procedure will trigger
automatically after making sure that it's safe to do so.

From the admin's point of view, the steps are as follows:

- Upgrade all nodes in the cluster to the newest version
- Wait until the `SUPPORTS_CONSISTENT_TOPOLOGY_CHANGES` feature becomes enabled
  and an appropriate message about the cluster being ready for upgrade is printed
- Trigger the upgrade via `POST /storage_service/raft_topology/upgrade` HTTP route
- Monitor progress of the upgrade via `GET /storage_service/raft_topology/upgrade`
  or via observing the logs
- After all nodes report `done` via the GET endpoint, the upgrade has fully finished

Note that during the upgrade no service levels or auth operations should be done,
as those services are performing migrations to raft metadata.

The `upgrade_state` static column in `system.topology` serves the key role
in coordinating the upgrade. It goes through the following states in the following
order:

- `not_upgraded` (or just null) - in this state, nodes wait for upgrade to be
  started by the administrator. Invoking the `POST /storage_service/raft_topology/upgrade`
  route changes the state from `not_upgraded` to `build_coordinator_state`

After going out of the `not_upgraded` state, the current raft leader starts its
topology coordinator fiber and coordinates the remaining steps:

- `build_coordinator_state` - the topology coordinator reads the contents
  of the local gossiper state and builds the initial state of `system.topology`.
  A new CDC generation is created in and inserted to `system.cdc_generations_v3`.
- `done` - upgrade is done and the state is fully built, the topology coordinator
  can perform topology operations.

# Raft topology recovery

If a disaster happens and a majority of nodes are lost, changes to the group 0
state are no longer possible and a manual recovery procedure needs to be performed.

## The procedure

Our current procedure starts by removing the persistent group 0 ID and the group 0
discovery state on all live nodes. This process ensures that live nodes will try to
join a new group 0 during the next restart.

The issue is that one of the live nodes has to create the new group 0, and not every
node is a safe choice. It turns out that we can choose only nodes with the latest
`commit_index` (see this [section](#choosing-the-recovery-leader) for a detailed
explanation). We call the chosen node the *recovery leader*.

Once the recovery leader is chosen, all live nodes can join the new group 0 during
a rolling restart. Nodes learn about the recovery leader through the
`recovery_leader` config option. Also, the recovery leader must be restarted first
to create the new group 0 before other nodes try to join it.

After successfully restarting all live nodes, dead nodes can be removed via
`nodetool removenode` or by replacing them.

Finally, the persisted internal state of the old group 0 can be cleaned up.

## Topology coordinator during recovery

After joining the new group 0 during the procedure, live nodes don't execute any
"special recovery code" related to topology.

In particular, the recovery leader normally starts the topology coordinator fiber.
This fiber is designed to ensure that a started topology operation never hangs
(it succeeds or is rolled back) regardless of the conditions. So, if the majority
has been lost in the middle of some work done by the topology coordinator, the new
topology coordinator (run on the recovery leader) will finish this work. It will
usually fail and be rolled back, e.g., due to `global_token_metadata_barrier`
failing after a global topology command sent to a dead normal node fails.

Note that this behavior is necessary to ensure that the new topology coordinator
will eventually be able to start handling the topology requests to remove/replace
dead nodes. Those requests will succeed thanks to the `ignore_dead_nodes` and
`ignore_dead_nodes_for_replace` options.

## Gossip during recovery

A node always includes its group 0 ID in `gossip_digest_syn`, and the receiving node
rejects the message if the ID is different from its local ID. However, nodes can
temporarily belong to two different group 0's during the recovery procedure. To keep
the gossip working, we've decided to additionally include the local `recovery_leader`
value in `gossip_digest_syn`. Nodes ignore group 0 ID mismatch if the sender or the
receiver has a non-empty `recovery_leader` (usually both have it).

## Choosing the recovery leader

The group 0 state persisted on the recovery leader becomes the initial state of
other nodes that join the new group 0 (which happens through the Raft snapshot
transfer). After all, the Raft state machine must be consistent at the beginning.

When a disaster happens, live nodes can have different commit indexes, and the nodes
that are behind have no way of catching up without majority. Imagine there are two
live nodes - node A and node B, node A has `commit_index`=10, and node B has
`commit_index`=11. Also, assume that the log entry with index 11 is a schema change
that adds a new column to a table. Node B could have already handled some replica
writes to the new column. If node A became the recovery leader and node B joined the
new group 0, node B would receive a snapshot that regresses its schema version. Node
B could end up in an inconsistent state with data in a column that doesn't exist
according to group 0. Hence, node B must be the recovery leader.

The example compares commit indexes, but the group 0 state persisted on a node is
the state it has applied, which can lag behind its commit index. Therefore, before
restarting with the recovery leader, all live nodes apply all entries they know to be
committed through the `/raft/wait_for_apply_committed` REST API endpoint, which
doesn't need a quorum. Technically, only the recovery leader must apply all committed
entries, as other nodes receive its state in a snapshot when joining the new group 0.
However, calling `/raft/wait_for_apply_committed` on all live nodes simplifies
finding the recovery leader (it returns the commit index) and serves as a check that
the node is functional.

## Loss of committed entries

It can happen that a group 0 entry has been committed by a majority consisting of
only dead nodes. Then, no matter what recovery leader we choose, it won't have this
entry. This is fine, assuming that the following group 0 causality property holds on
all live nodes: any persisted effect on the node’s state is written only after
the group 0 state it depends on has already been persisted.

For example, the above property holds for schema changes and writes because
a replica persists a write only after applying the group 0 entry with the latest
schema, which is ensured by a read barrier.

It's critical for recovery safety to ensure that no subsystem breaks group 0 causality.
Fortunately, this property is natural and not very limiting.

Losing a committed entry can be observed by external systems. For example, the latest
schema version in the cluster can go back in time from the driver's perspective. This
is outside the scope of the recovery procedure, though, and it shouldn't cause
problems in practice.

# Tablet restore transition

The `restore` tablet transition kind is used by the tablet-aware restore to download SSTables
from object storage. The transition contains a `snapshot_name` string identifying the snapshot.
The object storage coordinates (endpoint, bucket) are looked up from the
`system_distributed.snapshot_remote_locations` table using the snapshot name and datacenter.

Restore is implemented as a `restore_tablets` global topology request. When the topology
coordinator picks up this request, it populates per-tablet restore transitions for all tablets
of the target table, sets the topology state machine into the `tablet_migration` track, and
registers the request in `ongoing_restore_requests` (similar to `ongoing_rf_changes`).
The same write sets each tablet's `sstables_repaired_at` to 0, so nothing in the tablet counts
as repaired after the restore, neither the restored SSTables nor the ones the tablet already
held, and the next incremental repair compares all of them.
The existing tablet migration handler then processes the restore transitions by calling the
`RESTORE_TABLET` RPC on all tablet replicas. Each replica downloads and attaches the SSTables
that are contained in the tablet's token range. If the download fails, the transition is
cleared. If it succeeds, the transition is cleared too, unless the request repairs each
tablet after restoring it.

A restore repairs each tablet by default, once every node supports the `TABLET_RESTORE_REPAIR`
feature; the API's `repair=disabled` turns it off, and `repair=full`, the default, keeps it.
The request records the choice in its `restore_repair` column. While the feature is not
enabled, the request does not repair, and the node that took it fails the restore task once
the data is restored, saying the table was not repaired.

When the request repairs, a tablet whose download succeeded moves to the `restore_repair`
stage of the same `restore` transition. It moves only while each of its replicas' shards has
room under the per-shard streaming limits the load balancer applies to repairs
(`tablet_streaming_read_concurrency_per_shard` and `tablet_streaming_write_concurrency_per_shard`),
counting the tablets already in `restore_repair`; until then it stays in `restore`. So a
restore does not start the repair of every tablet of the table at once. The coordinator
repairs the tablet the way the `rebuild_repair` stage does: it sends `TABLET_REPAIR` with the
transition's session to the tablet's primary replica among the live ones. The repair is part
of the transition, so it places no repair request on the tablet and no entry in
`system.repair_tasks`, and it runs as an internal task. It is a full repair which does not mark
the SSTables repaired. Because the transition kind stays `restore`, the request is not complete
until every tablet has left the stage.

A failed repair, for example because a replica is down, leaves the tablet restored and not
repaired: the coordinator records the failure as the request's error, unless the request has
already failed, and clears the transition. The restore task then fails once every tablet is
done. Aborting the restore deletes the session of every tablet of the restore, which stops a
repair in flight and keeps a tablet that has not started its repair from starting it. A user
repair requested while the tablet is being restored waits for the restore to finish, like for
any other transition. A second restore request for the same table is rejected if it asks for a
different repair choice.

A replica which is down cannot restore its tablet, so the coordinator fails the tablet's
restore rather than send it the RPC. An RPC which is already in flight when a node goes down
does resolve, because marking the node down closes its RPC connection and the waiter gets
`closed_error`. One sent to a node which is already down need not: `RESTORE_TABLET` has no
timeout, so a node which no longer serves requests but still accepts connections leaves the
call outstanding indefinitely. With rf=1 there is no other replica to ask instead, which makes
failing the only way for such a request to finish. The restore can be retried once the node is
back or has been removed from the cluster.

After the load balancer detects that no restore transitions remain for the table, it reports
restore completion. The topology coordinator then removes the request from
`ongoing_restore_requests` and marks it done. If any transition failed, the error is recorded
in the request's `error` column and propagated to the caller.

The caller (storage service) waits for the topology request to complete, which encompasses
both transition population and all transitions being processed. Failure to download SSTables
is propagated back to user by the API handler.

Like `repair`, the `restore` transition does not change token ownership — replicas remain intact.
Restore transitions are serialized per-tablet like any other transition (invariant [INV-TABL-2]),
so they do not run concurrently with migrations or repairs on the same tablet.
