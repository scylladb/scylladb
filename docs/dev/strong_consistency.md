# Introduction

This document describes the implementation details and design choices for the
strongly-consistent tables feature.

The feature is heavily based on the existing implementation of Raft in Scylla, which
is described in [docs/dev/raft-in-scylla.md](raft-in-scylla.md).

The persistence layer has two parts:
- CQL system tables for infrequently-updated metadata (term, vote, snapshots)
- The shared database commitlog for Raft log entries (high-frequency, fsync-batched)

# Raft metadata persistence

## Group0 persistence context

The Raft groups for strongly consistent tables differ from Raft group0 particularly
in the extent of where their Raft group members can be located. For group0, all
group members (Raft servers) are on shard 0. For groups for strongly consistent tablets,
the group members may be located on any shard. In the future, they will even be able
to move alongside their corresponding tablets.

That's why, when adding the Raft metadata persistence layer for strongly consistent tables,
we can't reuse the existing approach for group 0. Group0's persistence stores all Raft state
on shard 0. This approach can't be used for strongly consistent tables, because raft groups
for strongly consistent tables can occupy many different shards and their metadata may be
updated often. Storing all data on a single shard would at the same time make this shard
a bottleneck and it would require performing cross-shard operations for most strongly
consistent writes, which would also diminish their performance on its own.

Instead, we want to store the metadata for a Raft group on the same shard where this group's
server is located, avoiding any cross-shard operations and evenly distributing the work
related to writing metadata to all shards.

## CQL system tables for Raft metadata

Strongly consistent tablets keep their Raft metadata in one table,
`system.raft_groups`, with a composite partition key `(shard, group_id)` rather than
just `group_id`.

It has its own schema, separate from group 0's `system.raft`: there are no log
columns, because the log lives in the commitlog, and therefore no clustering key,
so each group is one ordinary row. It holds `vote`/`vote_term` and the whole
snapshot descriptor: `snapshot_idx`, `snapshot_term`, `snapshot_config` and the
`truncations` history that replay needs, plus the last truncate the group applied:
`truncated_at`, `last_truncate_request_id`, `truncate_index` (see Truncate below).
`snapshot_idx` is committed by definition,
since a segment's record is released only once every index it holds is committed, so it is
what a restart resumes from, even though the group had usually committed further than
its last release. A snapshot received from the leader also writes `snapshot_idx`, at an
index the leader has applied (see Snapshot transfer below).

The row also holds the resize markers (`start_resize`, `end_resize`) of a parent group
being replaced by a tablet split or merge.

The table is marked `wait_for_sync_to_commitlog`, because votes and the initial
descriptor are written by CQL and must be durable before the write that depends
on them is acknowledged (SCYLLADB-3828).

To make “(shard, group_id) belongs to shard X” true at the storage layer, we use:

- a dedicated partitioner (`dht::fixed_shard_partitioner`) which encodes the shard
	into the token, and
- a dedicated sharder (`dht::fixed_shard_sharder`) which extracts that shard from the
	token.

As a result, reads and writes for a given group’s persistence are routed to the same shard
where the Raft server instance runs.

## Token encoding

The partitioner encodes the destination shard in the token’s high bits:

- token layout: `[shard: 16 bits][group_id_hash: 48 bits]`
- the shard value is constrained to fit the `smallint` column used in the schema.
  it also needs to be non-negative, so it's effectively limited to range `[0, 32767]`
- the lower 48 bits come from murmur3 over the whole partition key in its legacy
  form, shard component included, not over the `group_id` alone

The key property is that shard extraction is a pure bit operation and does not depend on
the cluster’s shard count.

## No direct migration support

`dht::fixed_shard_sharder::shard_for_writes()` returns up to one shard - it does not support
migrations using double writes. Instead, for a given Raft group, when a tablet is migrated,
the Raft metadata needs to be erased from the former location and added in the new location.

## Commit log based persistence for Raft log entries

### Motivation

Raft log entries for tablet groups need to be persisted durably before they can be
acknowledged. Using CQL tables for this (as group0 does) would be expensive: each
write would require serialization, schema lookup, and a full CQL write path.

Instead, we store Raft log entries directly in the **shared database commitlog** —
the same commitlog already used for mutation persistence. This gives us:

- **Fsync batching**: multiple Raft entries (potentially from different groups) share
  the same disk fsync, amortizing the cost.
- **No CQL overhead**: entries are serialized in a compact binary format directly into
  commitlog segments.
- **Shared infrastructure**: no additional files or background tasks — the existing
  commitlog recycling and segment management is reused.

Only the Raft log entries themselves go into the commitlog. The rest of the metadata
(vote, snapshot descriptor, truncation history) stays in `system.raft_groups`, since it
changes far less often.

### What goes where

```
┌─────────────────────────────────────────────────────────┐
│                   Persistence split                     │
├─────────────────────────┬───────────────────────────────┤
│     Commitlog           │     system.raft_groups        │
│  (fast, fsync-batched)  │  (infrequent updates)         │
├─────────────────────────┼───────────────────────────────┤
│  Raft log entries,      │  vote_term / vote             │
│  one entry per batch    │  snapshot_idx / snapshot_term │
│  (mutations wrapped in  │  snapshot_config              │
│   raft metadata)        │  truncations                  │
└─────────────────────────┴───────────────────────────────┘
```

### Write path

Raft hands the io fiber a batch of entries to persist. The batch becomes one commitlog
entry, or, when it is too large for one, as many whole batches as it takes:

```
Raft engine
    │
    ▼
raft_groups_storage::store_log_entries()
    │
    ▼
raft_commitlog::store_log_entries()
    │
    │  measure the batch once; if it fits, serialize
    │  {group_id, commit_idx, entries} as one raft_commitlog_batch
    │  and add() it (force_sync = yes). If it does not fit,
    │  split_raft_batch() cuts it into runs that each do.
    │
    ▼
one commitlog entry, one replay position, one rp_handle
    │
    ▼
account_batch() folds the handle into the group's queue
```

Key points:

- One commitlog entry per batch, not per raft entry: the group id and the entry
  envelope are written once per batch instead of once per entry, and the batch has a
  single position. A batch too large for one commitlog entry is split into whole
  batches by `split_raft_batch()`, the same way replay rewrites a recovered tail,
  because the commitlog would otherwise fragment it and a copy of an entry has to
  live in exactly one segment.
  A single *command* entry always fits: `check_commitlog_can_hold_a_raft_entry()`
  compares `max_single_entry_batch_size(max_command_size)` against
  `commitlog::max_record_size()` before any group starts, and again before replay
  rewrites a recovered tail, and the node refuses to start if it would not fit.
- The batch header carries the group's `commit_idx` at write time. Replay uses it as a
  floor to decide which of the entries it reads are already committed.
- The group does not keep a handle per index. It keeps a queue of `segment_record`s,
  one per commitlog segment its entries landed in. A later batch in the same
  segment only advances that record's `max_index`, because retention is accounted
  per segment, not per position.
- Each record holds two references to its segment: `pin_table` under the target
  table, which is what the memtable pins are cloned from, and `pin_raft_groups` under
  `system.raft_groups`, taken at record creation. That order matters: a segment
  holding only raft entries is `raft_groups`-dirty because of `pin_raft_groups`
  alone, and the closed signal a release waits for arrives only in flush requests
  carrying that table's id.

### Apply path (connecting Raft commit to memtable flush)

When the state machine applies a committed entry, the commitlog segment has to stay
alive until the memtable holding that data is flushed. The record's own reference is
cloned for each applied mutation:

```
State machine applies entry at index N
    │
    ▼
pin_target_table_for_apply(N)
    │
    │  clone pin_table of the record covering N
    │  (another reference to the same segment, no bytes written)
    │
    └──► handle → attached to memtable
         (keeps segment alive until flush)
```

This reuses the same mechanism normal mutations use to tie segment lifetime to
memtable flush, with no new GC logic.

### Releasing a segment

A record is the unit of release. It can go once nothing more can be needed from it:

- every index it covers is committed (`max_index <= commit_idx`),
- every *command* it covers is applied (`last_cmd() <= apply_idx`): dummies and
  configurations never reach `apply()`, so waiting for `max_index` would wedge the
  queue,
- and no further entry of this group can land in its segment. Either a later record
  exists in the queue, which means the commitlog already moved on to a newer segment,
  or the commitlog's flush rounds have got past this segment's position, which they do
  only for segments that stopped allocating.

Two things answer whether the rounds have got past a segment, and both are needed.
`groups_manager`'s flush handler forwards each round's position to every group, which
is the fresher of the two while a round is being reported: `flush_segments()` runs the
handlers *before* it advances its own position, and a release happens inside that
report. And the group reads `commitlog::flush_position()` itself, which covers a round
nobody forwarded, one that ran before `groups_manager::start()` registered the handler,
which is normal, because replay writes a group's recovered tail well before then. A
round never repeats for the same segment, so without that read those segments would
wait for a signal that cannot come.

Releasing writes the record's `(max_index, max_term())` and its newest
configuration to `system.raft_groups` as the group's snapshot descriptor, by an
in-memory mutation applied straight to that table's memtable, moving
`pin_raft_groups` into it. The segment then lives at least until the `raft_groups`
memtable flush that makes the descriptor durable. A segment holding a group's
entries is reclaimed only once a durable descriptor covers them.

A record at or below the descriptor of a snapshot received from the leader is popped
without a write, so `snapshot_idx` never decreases (see Snapshot transfer below).

A leader change that discards an uncommitted tail cannot be expressed by the
descriptor alone, so it appends a `truncation_record {segment, from, to}` to the
`truncations` column. A snapshot received from the leader appends such records too, for
the copies of the entries it covers. Replay needs them to tell a discarded copy from a
live one. Records are dropped from the column once the commitlog no longer lists their
segment. The segment file is removed a moment later, in the background, so a crash in
between leaves copies on disk with no record covering them. SCYLLADB-4094 tracks closing
that window.

### Asking for the flush a release missed

The commitlog asks a closed segment's dirty tables to flush exactly once, tracked by
`segment_manager::_flush_position`. That round is what normally reclaims the segment:
it names both the tablet table and `system.raft_groups`, and a flush request seals the
whole memtable, so everything the segment holds goes with it.

For a raft group, that one round can be too early. Its insertions for a segment are
spread over time: a command reaches the tablet table's memtable when it is applied,
which follows the commit, and the descriptor reaches `system.raft_groups` only at the
release. Whatever lands
after the round is dirty in a segment nothing will ask about again, and the segment
stays on disk.

So a release that happens *after* its segment's round asks for the flush itself, at
`replay_position(segment + 1, 0)`:

```
segment S closes
    │
    ├── round: flush(tablet table, high), flush(raft_groups, high)   ── once, ever
    │
    ├── later: entry committed → apply → clone into tablet memtable
    │
    └── later: record released → descriptor into raft_groups memtable
                   │
                   └── round already ran?  ──yes──► ask for flush(S+1)
                                            ──no───► the round ahead covers it
```

The release is the right place because it comes after every insertion that can
reference the segment: the gate waits for the last command to be applied, and the
descriptor is written right there. The request carries a replay position at the start of
the *next* segment. That position is not a bound on what gets written: a table skips the
request when the position is below everything its memtables hold, and otherwise seals them
whole. A position at the start of the next segment is above everything this one
contributed, so the request always stands.

A record holding no command asks only `system.raft_groups`. `apply()` never sees
dummies or configurations, so no clone into the tablet table's memtable was ever made,
and the pop gives up the batch's own reference.

This is only about reclaiming the segment, not about durability. The entries stay in
the segment, and the record holds it until the release, so a crash before any of this
is recovered by replay.

### Truncate

`TRUNCATE TABLE` on a strongly consistent table is serialized in each tablet's Raft log as
a `truncate_command`, the alternative of `raft_command` next to `write_mutation`. The
group's leader stamps it with a write timestamp from the same generator as the writes
(`truncated_at`). The entry's position in the log is the linearization point: applying it
drops every write ordered before it and keeps every write ordered after it, which `apply()`
applies to the emptied tablet in log order like any other entry of the batch.

`apply()` handles the command with `apply_truncate_command()`:

1. If the group's truncate record already carries the command's
   `request_id`, the entry is a retry of a truncate this replica has applied and is a no-op.
   The topology coordinator retries a `TRUNCATE` until every tablet has committed its entry,
   and a retry can land a second entry in the same log. Dropping the tablet twice is not the
   same as dropping it once when a read can observe the state in between, so the writes
   committed between the two entries survive. The id is the topology request's id, so a new
   `TRUNCATE` statement is a new truncate.
2. Otherwise `table::truncate_tablet_locally()` drops the tablet's data on this shard:
   memtables without flushing them, sstables by deleting them. The storage group stays
   writable for the entries that follow.
3. Then the record is written: `truncated_at`, `last_truncate_request_id` and the entry's
   log index, `truncate_index`. It is written after the drop because it is a receipt, not the
   intent; the intent is the entry in the log. A crash between the two leaves no record, so
   the entry is applied again onto an already empty tablet.

   The record is written through the commitlog with a forced sync, like the entries
   themselves, and the entry's apply returns only once it is on disk; the entry is reported
   applied (`note_applied()`) after that, so its segment's record is not released before. So
   no entry after the truncate is applied until the record is durable: a crash finds either
   no record and no data written after the truncate (the entry is replayed), or the record,
   which tells the replay which entries the truncate discarded.

No `system.truncated` record is written. It would raise the minimum replay position of the
shard and make the commitlog replay skip whole segments, together with the Raft entries of
every other group stored in them.

The topology coordinator drives the operation, over the same
`global_topology_request::truncate_table` the eventually consistent truncate uses. For a
table whose tablet map carries Raft groups (`tablet_map::has_raft_info()`),
`handle_truncate_table()` sends `truncate_strongly_consistent_tablet` to the replicas of every tablet instead of
`truncate_with_tablets` to every host. A replica answers whether it has committed the entry
as the group's leader. The coordinator asks the tablet's live, non-excluded replicas at once,
and repeats the round after a pause until one of them commits the entry. A client-side
timeout does not end this: the request stays queued and the coordinator keeps retrying, so
a `TRUNCATE` that timed out on the client can still take effect later.
The RPC phase needs only a Raft quorum per tablet: dead and excluded replicas are skipped,
and a tablet without a quorum keeps the request waiting. The topology barrier which fences
the operation still has to reach every node which is not ignored (see the FIXME in
`global_tablet_token_metadata_barrier()`), so a node which is merely down holds the truncate
at the barrier until it is back or ignored, as it holds every topology operation.

Success means that every tablet's group has committed its `truncate_command`. A replica
which missed the entry still holds the data until it catches up, on the log or by a
snapshot transfer. Until then, a read which is not linearizable may return pre-truncate
data from it. A linearizable read runs a read barrier first and never does.

There is no single cut across the tablets: each tablet's group commits its entry at its own
moment, so a write running concurrently with the `TRUNCATE` may land before the entry on one
tablet and after it on another, and so be dropped on the first and survive on the second.
The same holds for a batch across tablets.

The commitlog replay (`apply_committed()`) honours the record: a committed entry at or
below `truncate_index` is dropped, since the record is durable only if the drop it stands
for happened, and a committed `truncate_command` above it is applied with
`apply_truncate_command()`, which drops the entries replayed before it. `apply()` skips
the entries at or below the record in the same way. The skip fires only after a snapshot
transfer adopted a sender's truncate (see Snapshot transfer below).

Not implemented yet, planned as a follow-up:

- A snapshot at the truncate index, which is what would let the commitlog reclaim the
  segments holding the tablet's pre-truncate entries. Raft snapshots these groups only by
  the size of the log.

### Crash recovery (commitlog replay)

The replayer reads segments in id order and meets both normal mutation entries and
raft batches:

```
Commitlog replayer (startup)
    │
    ├── mutation entry → apply to memtable (existing path)
    │
    └── raft_commitlog_batch → raft_commitlog_replay_buffer
```

Raft replay is a single pass. Nothing is collected and sorted afterwards; each batch is
processed as it is read, which is what bounds how much is buffered: at most a group's
uncommitted window, rather than everything the surviving segments hold.

Startup first replays the same segments restricted to the system tables, so
`system.raft_groups` holds its final row when `resolve_group()` reads it: the floor and
truncation records that reached disk, or no row at all. The restricted pass skips raft
batches, so each batch reaches `add_batch()` once, in the full pass.

```
raft batch for group G, carrying commit_idx in its header
    │
    ▼
first batch of this group: read its row from system.raft_groups
(snapshot_idx is the floor; snapshot_term, snapshot_config, truncations,
and the truncate record)
    │
    ▼
raise the floor to the header's commit_idx (it only ever advances)
and drain everything buffered at or below it: a header is written
only after the final copy of every index it covers, so what is below
the floor is final and can be applied now
    │
    ▼
drop_truncated_copies(): drop the copies a truncation superseded. Each
truncation record of this segment is a cursor; the copy is claimed by
the oldest cursor *waiting for that index*, not simply by the oldest
one, because truncations of one segment can reach back past each other
    │
    ▼
supersede: an entry at index N in a different term replaces anything
still buffered at or above N, and what that dropped is written into
the group's own truncation records. Without those records a second
replay of the same segments would see the dropped copies below the
new floor and apply an entry no leader committed. A copy in the same
term is the same entry, so the buffer keeps its tail
    │
    ├── entries at or below truncate_index: dropped by the recorded truncate
    │
    ├── entries at or below the floor (committed):
    │     apply to the memtable in-memory, or run the truncate
    │     (they may not have been flushed before the crash)
    │
    └── entries above the floor (uncommitted):
          buffer as the group's tail
```

At the end of the pass, `finish_replay()` walks the groups and, for each one, writes
its recomputed row and then rewrites its buffered tail to the new commitlog. The
tail can outgrow one commitlog entry, so `split_raft_batch()` cuts it into runs and
each run is written as its own batch. The order matters within a group, not across
them: the row goes through CQL, and `system.raft_groups` carries
`wait_for_sync_to_commitlog`, so the row is in the commitlog before the write returns.
A rewritten batch on disk therefore always has a durable base row. The rewrite is also
what gives the tail fresh references in the new session, through the same
`account_batch()` the write path uses.

The pass refuses to finish when a group's unbroken run of read indexes stops below
the highest `commit_idx` a batch header declared. The floor it writes says every
index at or below `commit_idx` reached a memtable, so a gap under the floor would
persist a claim about entries that never did. A copy a truncation superseded does
not extend the run: nothing applies it, so counting it would cover an index whose
current copy went down with a lost segment. A supersede also takes back the indexes
it pops out of the buffer, which an earlier batch had already counted, so the run
falls back to just below the batch that superseded them.

A segment the replay could not read in full refuses the boot too, once this shard hosts
a strongly consistent group. The index checks above catch a gap they can see, and a lost
tail is the case they cannot: the batch declaring the higher `commit_idx` went down with
the unread bytes, so raft gets a log shorter than the one the node acknowledged. Replay
names the segment and stops as soon as it meets it (`on_unreadable_segment()`).
`strongly_consistent_tables_start_on_damaged_commitlog` starts the node without it, which
is the way out while the commitlog still reports an intact segment as damaged
(SCYLLADB-4853). The node that starts that way runs a log that may be short of entries the
quorum committed.

The replayer decides for every raft batch whether it belongs to a group that runs on this
shard now, and skips the batch otherwise:

- **The shard does not host the group.** Its entries belong to whoever holds the tablet
  now. The test is `hosts_raft_group()`, the same one that decides whether the running
  group is torn down, and it is stage-aware - a leaving replica stops hosting the group at
  `cleanup`, while it is still listed in `tablet_info::replicas`. Deciding by the replica
  list instead would recover a log whose segments the teardown has already given up.
- **The batch is at or below the tablet's commitlog cleanup record.** The tablet left this
  shard and came back, so the shard hosts the group again, under the same group id and
  with a new row. The batches of the earlier stay are still in the commitlog, and replaying
  them would put entries of that stay into the log of the new one. The tablet's storage
  cleanup records the last position written to the shard's commitlog
  (`commitlog::last_written_position()`). The group writes no batch after its server is
  stopped, which happens before the cleanup, so every batch of the earlier stay is at or
  below that position, and every batch written after the return is above it. This is the
  same record, and the same comparison, that keeps the mutations of a cleaned-up tablet
  of an eventually consistent table from being replayed.

A batch that passes both checks belongs to the group as it runs on this shard now, and
that group has a row: the row is written before the group's first batch. A missing row
is an internal error.

### Shutdown behavior

On clean shutdown a group is deleted with `group_deletion_reason::node_shutdown`, and
`~raft_commitlog()` *detaches* its references: `rp_handle::release()` abandons the
decrement, so the segments survive the object and the uncommitted entries are still
there to replay.

`group_deletion_reason::tablet_left` is the other case: a group that is genuinely gone, its
tablet migrated away or its table dropped, will never be replayed. `release_all()`
destroys the handles instead of detaching them, so the use counts drop and the
segments can be reclaimed (SCYLLADB-3827). The same deletion then erases the
group's row in `system.raft_groups`.

# Snapshot transfer

## When raft needs one

Raft sends a follower a snapshot when the follower needs an entry that the leader no longer
has in its log. For a strongly consistent tablet this happens in two ways:

- The leader takes a snapshot once its in-memory log grows past 10 MB
  (`snapshot_threshold_log_size`), and keeps a tail of up to 200 entries or 1 MB. A
  follower whose log ends below that tail needs the snapshot.
- After a restart the raft log starts at the replayed commit index. Replay applies every
  committed entry to the memtables, `finish_replay()` writes the commit index as the new
  `snapshot_idx`, and only the uncommitted tail goes back into the log (see Crash recovery
  above). A restarted leader has no entries at or below its commit index to send.

The pending replica of a tablet migration starts with an empty log, so it needs a snapshot
whenever the leader's log no longer starts at the group's first entry.

`take_snapshot()` does nothing, because the tablet's data is the snapshot. The record
releases persist the descriptor of a local snapshot (see Releasing a segment).
To install a snapshot, the receiver copies the whole tablet from the leader with tablet file
streaming and merges it into its local tablet.

## Protocol

The receiver pulls the data. Raft's `raft_send_snapshot` handler on the receiver
(`raft_rpc::apply_snapshot()`) calls `state_machine::transfer_snapshot()` before it hands
the descriptor to the raft fsm.

```
RECEIVER (lagging follower)                       SENDER (leader that sent the snapshot)

                       <~~~~~~~~~~~~~~~~~~~~~~~~  raft_send_snapshot(descriptor at S)
state_machine::transfer_snapshot()
 1. file streaming, resize and object-storage checks
    S <= storage commit index: return
 2. take the apply mutex, and a transfer slot of the shard unless the
    tablet already holds S; no free slot: refuse at once
 3. prepare_snapshot_transfer(S)  ------------->  wait until applied >= S (60 s),
                                                  refuse while the tablet is rewritten
                                  <-------------  {incarnation, A, T0, R, schema version}
 4. T0 < E: fail
    T0 == E and the tablet already holds S: go to 9
 5. no slot taken in 2: take one, or refuse at once
 6. T0 > E: drop the local tablet, adopt T0
 7. schema versions differ: group0 read barrier
 8. tablet_stream_files()  =================>  flush the tablet's memtables,
                           <=================  stream its sstables (STREAM_BLOB)
    each sstable is added to the local tablet
    prepare_snapshot_transfer(S)  ------------->  same checks
                                  <-------------  {incarnation, A', T0', R', ...}
    incarnation, truncate record or R changed: fail
    schema versions differ: group0 read barrier
 9. tell the storage which truncate record the
    descriptor carries: the adopted one, if its
    index is at or below S
 return
raft fsm accepts or rejects the descriptor
io fiber: store_snapshot_descriptor(): the descriptor
          is synced before any entry above S is written
                       ~~~~~~~~~~~~~~~~~~~~~~~~>  snapshot_reply
applier:  load_snapshot(): the records the snapshot
          covers are released
```

Legend:

- `~~~>` raft's own `raft_send_snapshot` verb and its reply.
- `--->` the `prepare_snapshot_transfer` verb and its reply.
- `===>` the existing tablet file streaming verbs (`TABLET_STREAM_FILES`, `STREAM_BLOB`).
- `S` the snapshot's index.
- `A` the sender's applied index when it answered the first prepare. `A >= S`.
- `T0` the index of the last truncate the sender applied (its `truncate_index`).
- `R` the number of windows the sender's state machine opened, described below
  (`tablet_rewrites_started`).
- `A'`, `T0'`, `R'` the same values in the reply to the second prepare.
- `E` the receiver's effective truncate index: the index of the adopted truncate record if
  there is one, else of its persisted record (see Truncate during a transfer below).
- The incarnation is a random id that the sender's group gets on every start.

The prepare handler runs on the shard that hosts the group. The handler refuses a group
that is not running there, a tablet that no longer maps to the group, and a group in a
resize. The handler waits up to 60 s (`snapshot_sender_apply_timeout`) for the sender to
apply `S`: a leader that restarted may be behind its own snapshot. Then the handler reads
the truncate record from `system.raft_groups` and the table's schema version. The
receiver's RPC timeout is 70 s, so the receiver gets the handler's error.

The second prepare checks that the copy holds the sender's state at `A`. With the same
incarnation, the sender's group did not restart, so the tablet was not cleaned up and
reloaded. With the same truncate record, the sender did not store a truncate during the
copy. The sender's tablet can also disagree with its applied index and stored truncate
record, in three windows that the sender's state machine opens:

- The sender receives a copy itself. It holds some copied sstables and not others, or an
  adoption dropped its tablet.
- The sender holds an adopted truncate whose record is not stored yet (see Truncate during
  a transfer).
- The sender applies a truncate from its log, between the drop and the store of the record.

The prepare handler refuses while any of these windows is open. The state machine marks each
window with a `snapshot_transfer_source::tablet_rewrite`, and the handler reports `R`, the
number of windows opened so far. A window that opens and closes between the two
prepares changes `R`, so the receiver fails the transfer. The sender flushes its memtables
before it takes the list of sstables, so the copy holds everything applied before the
stream started.

A drop that fails keeps its window open, because the tablet may be partly dropped:

- A failed adoption drop adopts nothing. The window stays open until the next drop
  completes: the retried copy drops again, because the sender's truncate is still above the
  receiver's, or `apply()` reaches the truncate entry and drops from the log.
- A truncate from the log that fails at its drop or at the store of its record stops
  raft's applier. The window then stays open until the group restarts: a later copy can
  adopt a truncate, but only the applier closes an adopted truncate's window, in `apply()`
  or `load_snapshot()`.

A copy that adopts no truncate and fails after a partial merge closes the copy's window. The
tablet then holds its state at the applied index plus committed data from above it, as it
does after a successful copy. After an adoption, the adopted truncate keeps its own window
open until its record is stored, while the tablet holds at most a part of the copy.

The windows are tracked in memory only (`snapshot_transfer_source::tablet_rewrite`). A node
that restarts with a partly dropped tablet does not refuse a prepare. Truncate during a
transfer explains why such a node serves a copy only below the unfinished truncate's index.

A reader maps an sstable's columns by name and treats a column the local schema lacks as
dropped. A compaction on a receiver that has not applied an ALTER yet would therefore drop
the copied cells of the new column. So when either prepare reports a schema version other
than the receiver's, the receiver runs a group0 read barrier: before the stream, and again
before the transfer completes, for an ALTER the sender applied during the copy.

After a successful copy the state machine remembers `A` as the index up to which the local
tablet holds data. A later transfer at or below that index, with no new truncate on the
sender, skips the copy and costs one prepare. The skip matters because raft retries a
rejected snapshot, and a sender can send the same snapshot twice after a dropped connection.

The descriptor is persisted only when raft stores it, after the fsm accepted it. A failed or
rejected transfer leaves the receiver's row in `system.raft_groups` as it was.

## Why a merge is correct

The copied sstables are added next to the receiver's own data. Nothing of the receiver's data
is removed, except by a truncate (see below). A merge gives the right result because:

- Every write is one mutation stamped by the leader, and timestamps grow in log order: a new
  leader seeds its generator from the largest timestamp in the tablet and from `truncated_at`.
  Applying a set of committed writes therefore gives the same result in any order, and
  applying a write twice changes nothing. Commitlog replay relies on the same property.
- A replica applies only committed entries. The sender's tablet holds a committed prefix of
  the log, even when the sender is a leader that was deposed meanwhile.
- The copy can hold writes of entries above `S`. These entries are committed, and the
  receiver applies them again from the log, which changes nothing. A linearizable read
  waits until the replica applied them, so no such read sees the state in between.
- When the fsm rejects the descriptor after the copy, the receiver holds its old state plus
  committed data, and it continues from its own log.

A merge cannot remove data that one side removed physically:

- TRUNCATE: handled by the rules in Truncate during a transfer.
- Tombstone purge. With the default `tombstone_gc` mode `repair` and RF > 1, a tombstone is
  purged only after a repair, and repair of a strongly consistent table is rejected, so
  nothing is purged. With RF = 1 the mode acts as `immediate`, but the only receiver is the
  pending replica of a migration, which starts empty. For the modes `timeout` and
  `immediate`, see Known limits.

## Truncate during a transfer

A truncate entry drops the tablet's data physically. A merge is wrong when the two sides
differ in the truncates they applied:

- The sender applied a truncate and the receiver did not: the receiver's old rows survive the
  merge.
- The receiver applied a truncate and the sender did not: the copy brings the dropped rows
  back.

The state machine keeps the persisted truncate record in memory and, after an adoption, a
second record in memory only: the adopted one. `E` is the adopted record's index if there is
one, else the persisted record's. The rules:

- `T0 < E`: the transfer fails before any data moves. The sender is behind the receiver, and
  a retry succeeds once the sender has applied the receiver's truncate.
- `T0 > E`: the receiver drops its local tablet data with `table::truncate_tablet_locally()`
  and adopts the sender's record, in memory only. Everything the receiver holds is ordered
  before the sender's truncate, so the drop is correct. The copy then fills the empty tablet.
- `T0 == E`: a plain merge.

`apply()` skips every write at or below `E`, and every truncate at or below `E` except the
one at the adopted index. That entry stores the adopted record without a drop, because the
tablet already holds copied data from above that entry. Without an adopted record the skip
never fires in normal operation: the persisted record's index is below every entry that
`apply()` sees. Replay applies the same rule to the persisted record.

The adopted record becomes durable only in one of two ways:

- with the snapshot descriptor, in the same mutation, when `T0 <= S`;
- when the receiver's applier reaches the truncate entry at `T0` in its own log. With
  `T0 > S` this is the only way. With `T0 <= S` the applier stores the record this way
  when it reaches the entry while the record is still only adopted, before
  `load_snapshot()` takes over the record stored with the descriptor.

Both ways keep `truncate_index` within the committed log that the replica stores. Replay
refuses to boot a group whose `truncate_index` is above the recovered log, so the adopted
record is not written at the drop: the receiver's log can still end below `T0`.

A crash can lose the adopted record. The persisted record is then still the old one, and the
receiver's applied index is below `T0`, so the receiver passes `T0` again. Replay or `apply()`
reaches the truncate entry and drops everything, the copied sstables included. Or the next
transfer sees `T0 > E` and drops and copies again. Until then the replica can hold a mix of
copied data from after the truncate and re-applied data from before it. A read that is not
linearizable may see that mix; a linearizable read waits until the replica applied an index
above `T0`.

The restarted node also does not refuse a prepare while it holds the mix: the rewrite
windows described in Protocol are kept in memory only. The same holds for a node that
crashed with a partly dropped tablet, after a failed drop. The node can serve a copy of the
mix, or of the partly dropped tablet, only below `T0`:

- A node's snapshot is at an index the node applied. After a restart the log starts at the
  replayed commit index (`raft_commitlog_replay_buffer::finish_replay()`), and a later
  snapshot is taken at the applied index (`take_snapshot` in `server_impl::applier_fiber()`).
- The node reaches `T0` only by a drop: replay or `apply()` drops at the truncate entry, and
  a transfer drops for `T0 > E`. The drops of `apply()` and of a transfer are rewrite
  windows. When they close, the tablet matches the applied index and the stored record again.

So a receiver of the mix got a snapshot below `T0`. The receiver reaches `T0` by a drop as
well, which removes the copied mix: it applies the truncate entry from its log, or a later
transfer adopts a truncate at or above `T0`. A linearizable read on the receiver waits for
an applied index above `T0`.

## Persisting a received snapshot

Raft calls `store_snapshot_descriptor()` from the io fiber, before it writes any entry above
`S`. The storage tells a received snapshot from a local one by its index: a local snapshot is
taken at an applied index, at or below the storage's commit index, and the fsm accepts a
received one only above its commit index. A local snapshot is a no-op.

For a received snapshot, `raft_groups_storage::store_received_snapshot_descriptor()`:

1. Drops the truncation records of segments the commitlog has removed, as a record release
   does. A release that the snapshot covers writes nothing, so it would never prune them.
2. Adds truncation records for the copies of entries in the group's queued segments, above
   the applied index (or above the previous received snapshot's index, if higher) and up to
   `S`. Raft dropped these entries from its log without `truncate_log()`. Some of them may
   be an uncommitted tail of an old term, and replay would apply them as committed under the
   new floor.
3. Writes one mutation to `system.raft_groups`: `snapshot_idx`, `snapshot_term`,
   `snapshot_config`, `truncations`, and the adopted truncate record when `T0 <= S`. The
   mutation goes through the commitlog with a forced sync, like the truncate record, so the
   floor is durable before the entries above it. If the write fails, the truncation records
   of step 2 are removed again.
4. Raises the storage's commit index to `S`. The applied index waits for `load_snapshot()`.

The persisted `snapshot_idx` never decreases. Releases do not run while the descriptor
mutation is written. Afterwards a released record at or below `S` is popped without a
descriptor write, and only a configuration entry above `S` replaces the snapshot's
configuration.

`load_snapshot()` runs on the applier fiber, so no `apply()` runs at the same time.
`load_snapshot()` raises the storage's applied index to `S` and releases the records the
snapshot covers. The records are not released in `store_snapshot_descriptor()`, because a
batch below `S` that is still being applied may need its record to pin the segment. The
state machine also takes over the truncate record stored with the descriptor as its
persisted record, and drops the adopted record if it is not newer.

The descriptor mutation lands in the commitlog after the group's older batches. Replay still
reads it at the group's first batch: startup first replays the segments restricted to the
system tables (see Crash recovery).

Crash behaviour:

| Crash point | On disk | After restart |
| --- | --- | --- |
| During the copy, or after it and before the descriptor | Old floor, old log, old truncate record. Data: the old data plus some committed sstables, or only copied sstables after an adoption drop | Replays as before. The replica is still behind, and the leader sends the snapshot again. An adoption is lost as described in Truncate during a transfer. |
| After the descriptor, before any entry above `S` | Floor `S`, the new truncation records, a truncate record at or below `S`. The data holds at least the state at `S` | Raft starts at the snapshot `S`. Replay drops the unapplied old copies by the truncation records, and the entries at or below `truncate_index` by the truncate record. |
| After entries above `S` were written | Floor `S`, entries from `S + 1` | Boots normally. |

## Concurrency

- The apply mutex, a semaphore of one unit in the state machine. `apply()` holds it per
  batch, and `transfer_snapshot()` for the whole transfer. An adoption drop cannot
  interleave with an `apply()`. A truncate applied from the log cannot delete the sstables of
  a copy in progress. Two transfers of one group, from an old and a new leader or a retry
  after a dropped connection, run one after another. The applier of the receiving group
  waits for the whole copy.
- The mutex is released when `transfer_snapshot()` returns, not held until
  `load_snapshot()`. The applier fiber calls `load_snapshot()`, so an `apply()` parked on
  the mutex would never let the fiber reach it. `load_snapshot()` does not take the mutex.
- A request at or below the storage's commit index returns at once, checked before and
  again after the mutex is taken: the fsm would reject the snapshot anyway. So a request
  of a deposed leader, parked behind another transfer, does not copy the tablet again.
- Two transfer slots per shard (`snapshot_transfer_context::transfer_slots`). A node back
  from downtime can need a copy for every group at once. A transfer takes a slot while it
  holds the group's mutex, before the first prepare when a copy is certain, else just before
  the copy. A transfer that finds no free slot does not wait: the leader picked `S` when it
  sent the request, and keeps taking snapshots. Time spent waiting would use up the log
  entries above `S` that the follower needs after the copy. `transfer_snapshot()` throws
  `service::snapshot_transfer_busy`, and `raft_rpc::apply_snapshot()` turns it into a failed
  `snapshot_reply`, not an error. The leader's fsm goes back to probing, and on a later
  heartbeat sends its latest snapshot again, with no backoff. A busy refusal is not counted
  in `snapshot_transfer_failures` and does not end
  `groups_manager::wait_for_snapshot_transfer()`. Refused groups get no queue: a freed slot
  goes to the next request that arrives, from any group.
- The copy runs in the streaming scheduling group: the receiver runs the file stream in it,
  and `prepare_snapshot_transfer` and the file streaming verbs use the streaming connection.
- A file stream ends only after every `STREAM_BLOB` handler of the stream on the receiver
  has stored its file or given up (`drain_stream_handlers::yes`). An eventually consistent
  migration fences a late handler with its topology guard. A snapshot transfer has none, so
  without the drain a late sstable could land after an adoption drop or after the tablet's
  cleanup. The drain does not cover `CLONE_SSTABLE`, which copies object-storage sstables,
  so `check_can_transfer()` refuses a table on object storage.

## Failure handling

| Failure | Handling |
| --- | --- |
| File streaming off, group in a resize, table on object storage | `transfer_snapshot()` or the prepare handler throws. The leader retries with a backoff. |
| The sender does not apply `S` within 60 s | The prepare handler fails. Retried. |
| The sender's group restarted, or it applied a truncate, during the copy | The second prepare fails. The merged data is committed data, so keeping it is safe. |
| The sender drops or copies its tablet, or holds an adopted truncate that is not stored yet | The prepare handler refuses, or the receiver sees a changed `R` after the copy and fails. Retried. |
| A drop of the tablet fails on the receiver (adoption) or in `apply()` (truncate from the log) | The transfer fails, or raft's applier stops. The node refuses prepares until a later drop completes; after a failed `apply()`, until the group restarts. |
| Every transfer slot of the receiver's shard is taken | The transfer is refused before the first prepare when a copy is certain, else before the copy. The leader sends its latest snapshot again on a later heartbeat, without a backoff. Not counted as a failure. |
| The sender is behind the receiver's truncate | The transfer fails before any data moves. Retried. |
| The stream fails (network, disk) | `tablet_stream_files()` throws. Retried. |
| The receiver's group stops (shutdown, tablet migrated away, table dropped) | The state machine's abort source ends every wait and the stream. The stream handlers are drained. `transfer_snapshot()` throws `raft::request_aborted`. Raft waits for it before the group is destroyed. |
| The sender's group stops during the copy | Raft aborts its snapshot transfers. `raft_send_snapshot` is `cancellable`, so the leader stops waiting for the reply, and its group teardown is not held by the copy. The receiver's handler keeps running and fails, at the latest at its second prepare. |
| The fsm rejects the descriptor after the copy | Raft calls `drop_snapshot()`, which forgets the truncate record noted for it. The retry skips the copy. |

Raft retries a failed transfer on its next tick and logs every failure as an error.
`groups_manager::rpc_impl::send_snapshot()` waits before it reports a failure, with an
exponential backoff from 1 s to 60 s per destination, reset by a reply. A transfer that keeps
failing is attempted and logged once per backoff period, not on every tick. There is no
backoff when the destination is down (`raft::destination_not_alive_error`) or the transfer
was aborted, so a returning node gets its first attempt at once. A busy refusal arrives as
a reply, so it gets no backoff either, and it resets the backoff of earlier failures.
`groups_manager::rpc_impl::send_snapshot()` returns a failed reply to raft one tick late,
unless the reply carries a newer term. Meanwhile the fsm keeps the follower in snapshot
state. Without the delay, while writes flow, every new entry would make the fsm probe the
follower and send the snapshot again: about one refusal per write.

## Tablet migration

The pending replica of a migration catches up at the `sc_snapshot_transfer` stage. The
coordinator sends `wait_for_snapshot_transfer` to the pending replica, which runs a raft read
barrier: the barrier passes once the replica applied the leader's commit index, which takes a
snapshot transfer when the leader dropped the entries the replica needs.

- The RPC fails as soon as a `transfer_snapshot()` on that group fails after the wait
  started, unless the barrier has already passed. An abort is not a failure. The
  coordinator sees a failed streaming action at once. The coordinator retries the stage,
  or rolls the migration back in the same cases as after a failed stream of an eventually
  consistent tablet: a decommission of the leaving replica, critical disk use, an excluded
  replica.
- One attempt is capped at 1 hour (`tablet_snapshot_transfer_timeout`). The cap must outlast
  the copy of a large tablet, and it ends the wait for a group without a leader.

A migration of a tablet whose replica is receiving a copy waits at its config sync until the
copy ends. The leader sends nothing else to a follower in the snapshot state, so the
replica cannot confirm the new configuration. Each sync attempt fails after 60 s
(`tablet_config_sync_timeout`) and is retried.

## Compatibility

- A new verb, `prepare_snapshot_transfer`, with the new IDL structs
  `snapshot_transfer_metadata`, `truncate_record` and `raft_group_incarnation_id`.
- No cluster feature guards the verb. Strongly consistent tables are available only behind
  the experimental feature `strongly-consistent-tables`, so no supported cluster mixes nodes
  with and without the transfer.
- The copy needs tablet file streaming: the `FILE_STREAM` feature and `enable_file_stream`.
  If either is off, the transfer fails with an error that says so. There is no fallback to
  mutation-based streaming.
- `raft_send_snapshot` is now `cancellable`. The attribute changes only the generated
  sender, not the wire format. The verb is shared with group 0.
- No change to the `system.raft_groups` schema. The `truncations` column gets records from a
  new source, with the same meaning. A node that received a snapshot has an ordinary row with
  a higher floor.

## Known limits

- Any lag below the leader's snapshot costs a copy of the whole tablet, even a lag of one
  entry. The sender flushes the tablet's memtables for every copy.
- Each copied sstable joins the receiver's tablet as soon as it is stored. Until the copy
  ends, a read which is not linearizable on the receiver can see some copied sstables and
  not others, a state no prefix of the log produced. A linearizable read runs a read
  barrier, which waits for the snapshot's load.
- The receiver keeps its old sstables next to the copied ones until compaction merges them,
  so the tablet can take up to twice its size on disk for a while.
- With `tombstone_gc` mode `timeout` or `immediate`, a tombstone can be purged on the sender
  while the receiver still holds the data it deleted. The merge then brings that data back on
  the receiver.
- Intra-node migration of a strongly consistent tablet is not supported (SCYLLADB-2497). The
  load balancer does not plan one, and raft never sends a snapshot to its own host.
- A sender that stalls with its connection open holds the receiver's apply mutex and a
  transfer slot until the connection drops or the receiver's group stops. A first prepare
  that waits for the sender holds the slot too, for up to 70 s.
- If the leader takes another snapshot during a copy and drops the entries right above `S`,
  the follower needs a second copy.
- A table on object storage gets no snapshot transfer: `check_can_transfer()` refuses it
  (see Concurrency). A replica that needs a transfer stays behind, and a migration that needs
  one keeps failing its `sc_snapshot_transfer` stage.
- A sender that applies an ALTER during the copy can stream cells of the new column before
  the receiver knows it. The barrier after the copy (see Protocol) teaches the receiver the
  column, but a compaction of the copied sstables that runs before the barrier completes
  can still drop those cells.

SCYLLADB-2573 (Optimized snapshot transfer using two-sstable-set approach) will replace the
whole-tablet copy.

## Interaction with the commitlog persistence rework

PR #33858 (strong_consistency: second step in aligning raft persistence implementation with
the spec) removes the `truncations` column, and replay rebuilds a group's log from its
batches. Steps 1 and 2 of Persisting a received snapshot then have nothing to write. Replay
needs another way to discard the old copies. After a received snapshot at `S`, replay must
skip the group's older batches for the entries at or below `S`, and keep the entries above
`S` that the node logged. Otherwise replay sees the missing entries at or below `S` as a hole
and refuses the boot, and it applies an old truncate again over the copied tablet. Whichever
change lands second adds that replay rule.

# Failed writes and driver retries

A strongly consistent write that fails with a timeout, a write failure, a
server error or a connection error has an unknown outcome: it may have been
committed, or may be committed later, even after the application's later
writes. Timeouts are only the most frequent case.

The driver must not retry such a write on its own: a second attempt can apply
the write twice. Run strongly consistent writes with a retry policy that never
retries (for example `FallthroughRetryPolicy`) and mark as idempotent only
writes that are safe to apply twice, at any later time: drivers may send
idempotent statements twice through speculative execution.

The application can retry a write that is safe to apply twice. A plain
overwrite is safe to apply twice only if nothing, not even the same client,
later overwrites or deletes what it wrote.

Timeouts and write failures report the consistency level of the original
request, so a retry policy that retries at the reported level keeps it. Do
not use a retry policy that lowers the consistency level.

# Leader leases (LeaseGuard)

A linearizable read on a strongly consistent table normally runs a Raft read barrier: the
leader confirms with a quorum that it is still the leader before it reads. Leader leases
remove that round-trip. The Raft groups of strongly consistent tablets implement the
LeaseGuard algorithm (arXiv:2512.15659, "Raft Leases Done Right"), in which the log itself
carries the lease, so leases need no extra messages and no extra persistent state.

Leases are off by default. They rely on every node knowing the current time within a known
error bound, which is what the bounded clock described below provides.

## Algorithm

The leader records a time interval `[earliest, latest]` from its bounded clock in every log
entry it creates (`log_entry::lease_time`). A committed entry is a lease of duration Δ
starting at the time recorded in it.

- **Lease reads.** The leader serves a read locally, without contacting followers, while its
  newest committed entry is from its own term and is definitely younger than Δ:
  `recorded.earliest + Δ > now.latest`. The read is linearizable because no other leader can
  commit while the lease is valid (next item). Otherwise the read falls back to the quorum
  read barrier.
- **Deferred commit.** A new leader holds every committed entry, including the deposed
  leader's lease. It replicates new entries right away but does not advance the commit index
  until the newest entry of earlier terms in its log is definitely older than Δ:
  `recorded.latest + Δ < now.earliest`. That entry is not older than the deposed lease, so
  the deposed lease has expired by then. Until then the deposed leader may still be serving
  lease reads, and committing would make them stale. When the deposed entry is no longer in
  memory (folded into a snapshot) or carries no interval, the new leader waits until Δ has
  passed since its own election instead.
- **Renewal.** Writes renew the lease as a side effect. Under a read-only workload the leader
  appends a no-op entry once its newest committed entry is older than Δ/2, but only if reads
  were served since the last renewal and nothing is in flight, so an idle group appends
  nothing.

## Unsynchronized clocks

When the bounded clock cannot bound the error (it reports nothing), the node stays correct
and only loses performance:

- reads fall back to the quorum read barrier;
- entries are appended without an interval;
- a new leader discharges the deferred commit on elapsed time alone: it waits Δ + Δ/8 of
  `CLOCK_MONOTONIC_RAW` time since its election, which needs no synchronized clock;
- a leader whose clock stays unusable for 2Δ (plus a per-group jitter of up to Δ) hands
  leadership to an up-to-date voter whose clock works. Followers report their clock health
  in `append_reply::clock_ok`. The jitter spreads out the transfers of the many groups a node
  leads, so they do not all move at the same moment.

## Clock backends

The Raft library defines the `raft::bounded_clock` interface (`raft/bounded_clock.hh`).
Strongly consistent tables provide two implementations; each shard owns one instance,
created by `groups_manager` when leases are enabled, and shares it among its groups.

- **`clockbound`** (`service/raft/bounded_clock_clockbound.{hh,cc}`): reads the interval
  published by the AWS ClockBound daemon in shared memory. The daemon disciplines the clock
  itself and computes a bound meant for exactly this purpose. It also detects clock
  disruptions, including VM live-migration jumps through the VMClock device. The bound is
  used while the daemon reports SYNCHRONIZED or FREE_RUNNING (no fresh time source for 60 s,
  with the bound widening at the daemon's maximum drift rate) and rejected while it reports
  UNKNOWN or DISRUPTED. The daemon can sync from public AWS time servers, so it also works
  outside AWS, but it replaces chrony or ntpd on the host. The node fails to start if the
  daemon's shared-memory segment is missing or unreadable, i.e. the daemon has never run on
  the host. The daemon leaves the segment behind when it stops, so a stopped daemon is
  detected at runtime through its status, like one that stops while the node runs. This is
  the backend intended for production.
- **`adjtimex`** (`service/raft/bounded_clock_adjtimex.{hh,cc}`): derives the interval from
  the kernel's NTP state, as read by `ntp_adjtime(2)`: `CLOCK_REALTIME` ± `maxerror`. It is
  unusable while the kernel reports `TIME_ERROR`. It needs nothing beyond an NTP daemon
  disciplining the kernel clock, which makes it convenient for development and testing.
  A leap second steps `CLOCK_REALTIME` by a second, back for an insertion and forward for a
  deletion, so the backend runs a small discipline that keeps the reported time monotonic,
  slews it towards `CLOCK_REALTIME` and widens the interval to cover the difference. The kernel's `maxerror` grows by 0.5 ms per second between daemon updates,
  so the NTP daemon must update the kernel often (see the lease duration below).
  The kernel's `maxerror` does not include an offset the daemon is still slewing, so the
  daemon must apply leap seconds through the kernel or by a step (chrony's `leapsecmode
  system`, the default, or `step`; not `slew` or `ignore`), and all nodes must use the same
  kind of time sources: all leap-smearing or none. The backend cannot detect a violation.

Both backends measure elapsed time with `CLOCK_MONOTONIC_RAW`, whose rate the NTP daemon
does not change.

## Configuration

All options require a restart.

- `strong_consistency_enable_leases` (default `false`): enables leases. It can be changed
  one node at a time. A leader's lease rests on the entry at its commit index, and a leader
  that commits has waited out every earlier lease, so a lease that may still be live rests
  on an entry at or above the new leader's commit index. A leader with leases disabled
  waits Δ + Δ/8 of elapsed time since its election when such an entry carries a lease, or
  when the entry at its commit index is folded into a snapshot, so a leader with leases
  enabled that is deposed by one with leases disabled cannot serve a stale read. Entries
  made with leases disabled carry no lease, so after leases are disabled each group stalls
  its writes for up to Δ once, at its next leader change, and never again.
- `strong_consistency_lease_duration_in_ms` (default `0`): the lease
  duration Δ. `0` derives it from the Raft election timeout, 10 ticks of 100 ms, i.e. 1 s:
  the longest Δ a crashed leader's successor never has to wait out, since it is elected
  only after that long. Values under three ticks are rejected, since renewal is checked
  once per tick, and values above 8 s are logged as a warning. A lease is usable only
  while its age plus twice the clock's error bound is under Δ, so the error bound must be
  well below Δ. A longer Δ tolerates larger clock errors and renews less often, but after
  a leader change the group cannot commit writes for up to Δ. All nodes must use the same
  Δ: a deposed leader with a longer lease than the new leader's would serve reads past the
  point where the new leader commits. Change it only while leases are disabled on all
  nodes.
- `strong_consistency_lease_clock_source` (default `adjtimex`): `adjtimex` or
  `clockbound`. The default is `adjtimex` because it works with the NTP daemon every
  distribution ships, while `clockbound` requires the ClockBound daemon to be installed and
  running. Production deployments should run the ClockBound daemon and select `clockbound`.

## Persistence

`lease_time` is part of the Raft log entry stored in the commitlog, so it survives a
restart: a node that restarts and becomes leader defers commits for the lease recorded in
the entries it replayed.

# Metrics

The coordinator exports its metrics per scheduling group, under the
`scylla_strong_consistency_coordinator_` prefix with the `scheduling_group_name` label:

- `write_latency` and `read_latency` histograms, and `write_latency_summary` and
  `read_latency_summary` summaries. Reads have a `read_type` label: `linearizable` or
  `non_linearizable`. A request is timed on the node that executes it, not on a node
  that redirects it there.
- `foreground_writes` and `foreground_reads`, the requests being executed.
- `write_errors` and `read_errors` by `reason`: `timeout`, `status_unknown` (writes only),
  `unavailable`, `table_dropped`, `other`.
- `write_retries` and `read_retries` by `reason`:
  - `wait_for_leader`: waiting for a leader to be elected, or for this node's state as
    the leader to be ready;
  - `stale_leader`: the local raft server names a leader that can't lead at the
    tablet's stage;
  - `not_a_leader` and `dropped_entry`, writes only: `add_entry()` was refused.
- `write_node_bounces`, `write_shard_bounces`, `read_node_bounces` and
  `read_shard_bounces`, the requests redirected to another node or shard.

The latency histograms are summed over the shards of a node. The summaries, counters and
gauges are per shard.

Each raft log entry that a state machine applies counts in `scylla_database_total_writes`,
or in `scylla_database_total_writes_failed` if its apply fails.

The raft servers and RPC modules of a table's tablets on a shard share one set of
counters, exported under the `scylla_strong_consistency_raft_` prefix with the `ks` and
`cf` labels. They follow the flags of the other per-table metrics: summed over the shards
of the node by default (`enable_node_aggregated_table_metrics`), per shard with
`enable_keyspace_column_family_metrics`, and not exported when both are off. The counters
belong to the table rather than to a group: they keep their values when a tablet migrates
away, stay on a shard after its last tablet has left it, and are dropped with the table.
Gauges such as `leaders`, `uncommitted_entries` or `blocked_followers` are summed over the
running servers of the table instead.

The leader leases of a table's groups are reported under the same prefix and labels.
A leader whose lease confirms a read barrier sends no `read_quorum` message, so the
`read_quorum` series of `messages_sent` grows only when a leader confirms a read barrier
with a quorum round. It counts messages, not read barriers: a round sends one to each of
the other voters, is re-sent on every tick until a quorum replies, and can serve several
read barriers at once.
`lease_waits` counts the leader changes after which the new leader waited for the lease of
the deposed leader to expire before committing. It counts each change once, however many
commits were deferred. `lease_wait_time_ms` is the time spent waiting. With leases enabled,
`lease_clock_unusable_ticks` counts the raft ticks at which the bounded clock was unusable,
summed over the groups. Ticks are nominally 100 ms apart, so while the clock is unusable the
counter grows by about 10 a second for each of the table's groups on the node. A leader holds
no lease while its clock is unusable. Followers are counted too, so the counter keeps growing
after such a leader has handed its leadership to a replica whose clock works. Group 0 has no
leases and exports none of these counters.

The requests to a table are counted under the `scylla_strong_consistency_table_` prefix,
with the same labels and flags: latency histograms of writes and of reads (with a
`read_type` label) and error counters (with a `reason` label: `timeout`, `status_unknown`
for writes, or `other`). A request counts only on the node it ends on, not on a node that
redirected it, so no request is counted on more than one node. Its latency is the time it
spent on the shard that ran it, as in the node-wide histograms. A request that fails before
it reaches the raft group, for example one that times out while the group is still starting
or finds no live replica, is not counted per table, and one that fails because the table
was dropped counts only in the node-wide errors. The per-table series are not split by
scheduling group, and the retry and bounce counters and the in-flight gauges have no
per-table version.

Applying a table's raft log entries to the replica on a node is counted under the
`scylla_strong_consistency_state_machine_` prefix: `apply_latency` is the time to apply one
write, including resolving the schema it was written with, and `schema_barrier_waits` counts
the times that resolution waited for a group 0 read barrier because the node did not know
the schema yet. Every replica applies every entry, so `apply_latency` counts each write on
every replica, except the committed entries a node applies from its commitlog when it
starts.

The same prefix counts the snapshot transfers to a node. `snapshot_transfer_copies` counts
the copies of a whole tablet, `snapshot_transfer_skipped_copies` the transfers that an
earlier copy already covered, and `snapshot_transfer_failures` the failed transfers, not
counting the aborted ones. `snapshot_transfer_busy_refusals` counts the transfers refused
because every transfer slot of the shard was taken. `snapshot_transfer_schema_barrier_waits`
counts the group 0 read barriers of a transfer whose sender has a different schema version
than the node.

# Tablet split

A strongly consistent tablet keeps its data in a Raft group of its own, so splitting one is
not just a matter of rewriting the tablet map: the group of the tablet being split has to be
replaced by the groups of the two tablets it is split into. The table has to stay linearizable
across the replacement, which comes down to two things the split has to arrange:

- every write acknowledged by the parent is applied to a child before that child serves a
  linearizable read,
- no write is accepted by a group which the new tablet map no longer refers to.

This section describes how the split achieves that. Throughout it, and in the code, the group
being replaced is called the **parent** and the groups replacing it the **children**. The same
machinery is meant to serve a tablet merge, where a child has several parents, hence the
neutral name *resize* in the identifiers; merging is not implemented yet and no merge decision
is emitted for a strongly consistent table.

The markers are ordinary entries in the parent's log, so they are replicated and applied in
log order like any write. They are *not* carried as mutations, though: each marker is recorded
as a column of the group's own row in `system.raft_groups`, whose partition key contains
the shard hosting the group, and replicas may host the same group on different shards. A single
mutation could therefore not serve all of them, so `raft_command` is a variant
(`write_mutation`, `resize_marker`) and every replica builds its own mutation when it applies
the entry. The marker carries the timestamp of its cell, taken by the leader which appended it,
so every replica and every replay writes the same cell. The kind of resize in progress comes from
the tablet metadata, not from the markers.

`service::strong_consistency::raft_resize_tracker` holds, per shard, which markers the parent of
every resize the replica takes part in has applied. `groups_manager::start()` reloads it from
`system.raft_groups` before any Raft server is created: after a restart the parent's committed
entries are applied by commitlog replay rather than by `state_machine::apply()`, so nothing else
would record the markers. The state is created when the replica learns of the resize, from the
tablet metadata or from the markers after a restart, and dropped by the teardown of the parent's
Raft server.

# Leader placement

Reads and writes for a strongly consistent tablet go through the leader of its Raft group,
so the leader's location decides how many network hops a request takes. A caller can give
Raft a list of preferred leaders. Raft then biases elections towards them, bootstraps a
fresh group on the first of them, and moves the leadership back to them when it ends up
elsewhere.

## Preferred replicas

`fsm_config::priority_members` (`server::configuration::priority_members` for a
`raft::server`) lists the preferred leaders, best first. The preferred leader is the first
of them that can vote in the current configuration and is alive (`fsm::preferred_leader()`).
`fsm::reset_election_timeout()` gives it a reserved slot, one tick after
`ELECTION_TIMEOUT`, and every other server picks a random slot after it. So the preferred
leader starts its campaign first and, alone in its slot, cannot split the vote. This is a
bias, not a guarantee: election timers run independently on each node, and a slow node can
still lose. A preferred leader whose clock is unusable while leases are on gives up its slot
and the fast bootstrap. It could serve no lease reads, and the group would move the
leadership away from it again.

Only the first preferred leader gets a slot. The rest of the list is used by the handover
described below.

The caller must give all replicas of a group the same list. If they disagree about the first
entry, two servers take the reserved slot and split the vote. If they disagree about the
order, the leadership may bounce between servers.

A short disagreement, such as a replica whose view of the topology lags a little, costs
one bounce if it ends by the new leader's first tick: that is when the new leader acts on
its list, and by then the lists usually agree again. A lasting one is stopped by `groups_manager`: a replica which gains the leadership
of a group more than three times within a minute withdraws the group's list for five
minutes, and so keeps the leadership, since without a list it hands nothing over. The list
is pushed again when the hold ends.

The caller replaces the list with `set_priority_members()` when its view changes. A
follower draws its slot when its election countdown starts, so the slot reflects the
current list and which servers are alive. A leader reads the list on every tick.

## The preferred rack

`preferred_leaders()` in `groups_manager.cc` computes the list for tablet groups. If the keyspace
sets `preferred_rack` (see the `preferred_rack` option in the CQL documentation), the list
holds the tablet's replicas in that rack.

During a migration the list is computed from the replicas which may serve the tablet at
the migration's stage, so while the leaving and the pending replica are both members,
both are listed if they are in the rack. Raft takes the first of them which can vote and is alive.

`groups_manager::update()` recomputes the list on every token metadata change and passes
it to the group's server when it changes, so migrations, topology changes and an altered
`preferred_rack` are picked up without restarting the group. Keyspaces without a preferred
rack have empty lists, and Raft spreads the leadership over all replicas as usual.

## Bootstrapping a fresh group

A fresh group skips the first election timeout: `raft::server` starts one member as a
candidate right away (`fsm_config::fast_bootstrap_seed`). If the group has a preferred
leader, that member is the preferred leader, so the group doesn't have to hand the
leadership over later.

## Handing the leadership over

Elections happen only while a group has no leader. A follower that sees a live leader
keeps resetting its election timer (`has_stable_leader()` in `fsm::tick()`), so a healthy
leader keeps the leadership indefinitely. If the group elected a leader outside the
preferred rack, because the replica there was down, behind, or slower to campaign, the
reserved slot alone would never fix that.

So the leader moves the leadership itself. On every tick, and whenever the caller
replaces the list, `fsm::maybe_transfer_leadership()` asks `fsm::handover_target()`
whether to hand over and to whom. A server can take over if it:

- can vote,
- is alive according to the failure detector,
- has a working clock (`clock_ok` in its progress), when leases are on.

With a working clock, the leader considers only the best such server ahead of it on the
list. If the first preferred server is down, the leadership goes to the next one on the
list. When the first one comes back, the leader hands the leadership to it, without the
caller changing the list.

A transfer blocks the group's writes until the target has the whole log, so it starts
only once the target keeps up: it has acked everything the leader had a tick ago. A
follower that sustains the write rate passes this on every tick, however much faster
another follower is, and once the transfer freezes the log it acks the rest within
about a tick. A follower more than a tick behind, such as one catching up after a
restart, fails it. If the best server lags, the leader waits for it rather than move
the leadership to a worse one and then again.

The leader transfers the leadership to the chosen server, and only to it. No other
server gets `timeout_now`, so if the target cannot take over, the group keeps its
current leader. The transfer gives up after `ELECTION_TIMEOUT`, and the next attempt
comes only after `transfer_retry_backoff`, since every attempt blocks the writes. A new
leader gets no such grace: it hands over on its first tick if a server ahead of it keeps
up.

A leader whose clock has been unusable for `clock_stepdown_delta_multiple` deltas, while
leases are on, cannot hold a lease, so it doesn't wait for the best server. It hands the
leadership to the first server on the list that can take over and keeps up, even one
ranked below itself, and to any other such server if no list member keeps up. If nobody
keeps up it starts no transfer and asks again on the next tick.

A stepdown without a target, on shutdown or when the leader is no longer a voter, waits
for nobody: `timeout_now` goes to the first voter that has acked the whole log. Among the
voters that have acked it when the stepdown starts, one with a working clock comes
first, then the one the list ranks best.

If `stepdown()` is called while a handover is in progress, for example on shutdown, the
stepdown replaces the handover and uses its own target and timeout.

## The children of a tablet resize

While a resize is in progress, the leaders of the children are kept on the node which leads
their parent. Requests will be handed off from the parent to its children, and a handed-off
write will be timestamped by the leader of the child. Its timestamp has to come from the clock
which timestamped the writes already in the parent's log.

For as long as the resize is in progress, a child therefore has a single preferred leader, which
is the leader of its parent. A child has no preferred leader while its parent has no leader.

No tablet migration runs during a resize, so a child has the replicas of its parent, and the
parent's leader can always lead the child.

`groups_manager::update()` sets the preferred leader before it starts a child, because the
preferred leader of a fresh group starts as a candidate right away. It reads the leader of the
parent from the parent's Raft server, if the parent has one. From then on the
`leader_info_updater()` fiber of the parent sets the preferred leaders of the children whenever
it wakes up, which it does whenever the replica learns of a new leader of the parent. That also
covers a parent whose server was not started yet when `update()` started the children: the first
pass of the fiber of the started parent sets them. Once `update()` sees the resize finalized, it
drops the children of the parent from the tracker before it gives them preferred leaders of
their own, so the fiber no longer sets them.

The guard which withdraws the list of a group whose leadership keeps moving back and forth
skips the children. The leadership of a child without a preferred leader stays on the replica
which holds it, and the hand-off of requests to the child will wait until the leaders of the
child and of the parent are on the same node.
