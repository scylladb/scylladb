# Introduction

This document describes the implementation details and design choices for the
strongly-consistent tables feature.

The feature is heavily based on the existing implementation of Raft in Scylla, which
is described in [docs/dev/raft-in-scylla.md](raft-in-scylla.md).

The persistence layer has two parts:
- One row per group in a CQL system table: the term and vote, where the group's log starts,
  and a few cells that record log entries the group has applied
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

It has its own schema (`make_tablet_raft_groups_schema()`), separate from group 0's
`system.raft`: there are no log columns, because the log lives in the commitlog, and
therefore no clustering key, so each group is one ordinary row.

| Columns | Meaning | Written |
| --- | --- | --- |
| `vote_term`, `vote` | Raft's persisted term and vote | by CQL |
| `snapshot_idx`, `snapshot_term`, `snapshot_config` | the snapshot descriptor: where the group's log starts on this shard | by CQL when the group is bootstrapped and at the end of commitlog replay; by a mutation applied to the memtable only at every release |
| `start_resize`, `end_resize` | the resize markers a parent group has applied (see Tablet split). `start_resize` is a flag, `end_resize` holds the timestamp its marker entry carries | by a mutation applied to the memtable only, when the marker entry is applied |
| `truncated_at`, `last_truncate_request_id`, `truncate_index` | the truncate record: the last truncate entry the group has applied (see Truncate below) | by a mutation applied to the memtable only, when the truncate entry is applied |

- **A set `snapshot_idx` marks that this shard has bootstrapped the group.** A group
  without it is bootstrapped when it starts.
- **`snapshot_idx` is a committed index.** It advances at a release, which needs every
  index it covers to be committed, and at the end of commitlog replay, to a commit index
  read from the commitlog. It is what a restart resumes from (`load_commit_idx()`), even
  though the group had usually committed further than its last release.
- **There is no snapshot id column.** Raft only checks that a snapshot id is set, so
  `load_snapshot_descriptor()` makes one up.
- **"Applied to the memtable only"** means that the write bypasses the commitlog and
  carries a reference to a commitlog segment instead. The sections on the commitlog
  below explain why.

The table is marked `wait_for_sync_to_commitlog`, so a CQL write to it is durable when it
returns. Votes, the initial descriptor and the erase of the row are written by CQL and
must be durable before what depends on them happens (SCYLLADB-3828).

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

The write of the log entries is the only disk write on the write path. Advancing the
commit index and the snapshot descriptor costs no IO of its own. Everything else a group
persists is its row in `system.raft_groups`.

### What goes where

```
┌─────────────────────────────────────────────────────────┐
│                   Persistence split                     │
├─────────────────────────┬───────────────────────────────┤
│     Commitlog           │     system.raft_groups        │
│  (fast, fsync-batched)  │  (one row per group)          │
├─────────────────────────┼───────────────────────────────┤
│  Raft log entries,      │  vote_term / vote             │
│  one commitlog entry    │  snapshot_idx / snapshot_term │
│  per batch              │  snapshot_config              │
│  (mutations wrapped in  │  start_resize / end_resize    │
│   raft metadata)        │  truncated_at /               │
│                         │  last_truncate_request_id /   │
│                         │  truncate_index               │
└─────────────────────────┴───────────────────────────────┘
```

A log entry has two roles, and they end at different moments:

- **Raft's log.** Raft needs an entry until the row's `snapshot_idx` passes it: a group
  that starts again begins at `snapshot_idx` and reads only the entries above it.
- **Write-ahead log of the data.** A command is needed until the mutation it carries is
  in an sstable. This works as for any write: applying the command gives the memtable a
  reference to the command's commitlog segment, the memtable flush drops the reference,
  and commitlog replay applies every committed command it reads again, in case the flush
  never happened.

So the persistence has one job of its own: advance `snapshot_idx`, and never let a
commitlog segment go before a row that covers the group's entries in it is durable.

### Terms

- **Segment**: one commitlog file. It is append-only. A table holds a count on every
  segment that has unflushed data of that table, and a segment with no counts can be
  deleted.
- **Closed segment**: a segment that accepts no more writes. Segment ids grow on a shard
  and a segment never reopens, so every segment older than a closed one is closed too.
- **Reference**: a `db::rp_handle`, which is one count on one segment under one table id.
  Destroying it drops the count. `rp_handle::clone()` returns one more count on the same
  segment, under the table id it is given. `rp_handle::release()` *detaches* the
  reference: the count stays and nothing drops it, so the segment stays on disk until the
  node starts again.
- **Flush round**: the commitlog walking its closed segments that still have counts and
  asking the tables that hold them to flush. `segment_manager::flush_segments()` does it
  when the commitlog is short of disk space, and `check_no_data_older_than_allowed()`
  for data older than `commitlog_max_data_lifetime_in_seconds`. A round calls every
  registered flush handler with a table id and a position.
- **Batch**: the commitlog entry written by one `store_log_entries()` call.
- **Copy**: one on-disk instance of a Raft entry. When Raft truncates the end of its log
  and writes new entries at the same indexes, an index has several copies on disk,
  because the commitlog is append-only. The copy written last is *current*, the others
  are *stale*.
- **Segment record**: a `segment_record`, the group's bookkeeping for one segment that
  holds its entries, and the unit of release. See Write path.
- **Incarnation**: one period during which a shard hosts a group. A tablet that leaves a
  shard and later returns to it gives the shard two incarnations of the same group id.

### The commitlog guarantee the design relies on

**On each shard, a segment file is deleted or recycled only after every older segment
file written by that shard is gone, and this holds across crashes.**

The design does not work without this guarantee. It uses it in three forms:

- **The suffix fact.** After any crash the segments on disk are a suffix, by id, of what
  the shard wrote. So anything written after a surviving entry survives too. The rest
  of this section refers to it under this name.
- **The oldest segment is asked about again on every flush round.** A table can get new
  unflushed data in a segment after the commitlog asked it to flush for that segment: a
  release writes the group's row with a reference to an old segment, and an apply does
  the same for the tablet's table. Nothing in the strongly consistent code asks for a
  flush. Such a segment cannot be deleted before the older ones anyway, and once it is
  the oldest one, every round asks its tables again.
- **The deletion that ends commitlog replay goes in id order too.** A replay that is
  interrupted while it deletes the replayed segments leaves a suffix of them.

### Write path

Raft hands the io fiber a batch of entries to persist. The batch becomes one commitlog
entry:

```
Raft engine
    │
    ▼
raft_groups_storage::store_log_entries()
    │
    ▼
raft_commitlog::store_log_entries()
    │
    │  write_raft_batch(): serialize {group_id, commit_idx, entries}
    │  as one raft_commitlog_batch and add() it under the
    │  system.raft_groups table id (force_sync = yes)
    │
    ▼
one commitlog entry, one replay position, one rp_handle
    │
    ▼
account_batch() folds the reference into the group's queue
```

Key points:

- **One commitlog entry per batch,** not per Raft entry: the group id and the entry
  envelope are written once per batch, and the batch has a single position and a single
  reference.
- **A batch can be of any size.** Raft bounds a leader's log, which a batch is a part of,
  by `raft_max_log_size`. The commitlog writes an entry larger than half a segment as
  fragments over several segments and puts it back together at replay. The reference
  that `write_raft_batch()` returns is on the first of those segments. The later ones are
  newer, so by the commitlog guarantee they cannot be deleted before it. The commitlog
  refuses an entry larger than its per-shard disk limit less one segment, and a refused
  batch stops the group's Raft io fiber, which takes the node down. So
  `groups_manager::start()` refuses to start the node on a commitlog that cannot hold a
  follower's whole log. Only fragmented entries can exceed half a segment. Every node
  that supports the `STRONGLY_CONSISTENT_TABLES` cluster feature also supports
  `FRAGMENTED_COMMITLOG_ENTRIES`, so a cluster that enables strongly consistent tables
  also enables fragmented entries.
- **The batch header carries the group's commit index at write time.** After a crash this
  is where replay reads how far the group had committed: `store_commit_idx()` does no IO.
- **Batches are written under the `system.raft_groups` table id,** not under the id of
  the tablet's table. The table id of a reference decides which table the commitlog asks
  to flush for the segment, and which memtable flush drops the count.
    - A segment that holds a group's entries is counted for `system.raft_groups` from the
      group's first batch in it, so a flush round reports it under that id. This is how a
      group that stopped writing learns that its segment is closed (see below).
    - The tablet's table gets a count on the segment only through the references its
      memtable receives when commands are applied. So it is asked to flush exactly when
      it holds applied commands, as for any write.
    - After the tablet's table is dropped, the commitlog discards the counts held under
      its id (`discard_completed_segments()`). The group's own counts are under another
      id and are not affected.
- **One segment record per segment.** The group keeps a queue of `segment_record`s,
  oldest first, one per segment its entries landed in. A record holds:
    - `ref`: the reference its first batch was written with. It alone keeps the segment
      for the group. The references that applies hand to memtables are clones of it, and
      the release moves it into the descriptor write. A later batch in the same segment
      only extends the record, and the reference of that batch is dropped.
    - `first_index`, `max_index`: the index range of the group's entries in the segment.
    - `last_term`: the term of the entry at `max_index`.
    - `config`: the configuration in force at `max_index`, if a configuration entry of
      the record or a truncation set it. Empty otherwise.

  A record's size does not depend on the number of entries its segment holds.

#### Truncation

Raft truncates the end of its log when a new leader's entries conflict with it. It calls
`store_log_entries()` with entries that start at or below the last stored index, and
passes the end of the log that stays (`raft::log_truncation`): the term of the entry right
before the first new one, and the configuration in force there. This batch is the
*replacement batch*.

The truncation happens in `account_batch()`, after the replacement batch is durable:

```
store_log_entries(entries, end_before_cut):     // end_before_cut: set for a replacement batch
    ref = co_await write_raft_batch(commitlog, raft_groups_id, group_id, _commit_index, entries)
    // no preemption below
    account_batch(queue, ref, entries, end_before_cut)
    maybe_release()

account_batch(queue, ref, entries, end_before_cut):
    first = entries.front().idx
    while queue is not empty and queue.back().max_index >= first:
        r = queue.back()
        if r.first_index >= first:
            queue.pop_back()               // holds only replaced entries: its reference goes
        else:
            r.max_index = first - 1
            r.last_term = end_before_cut.prev_term   // the term of the entry at first - 1
            r.config = end_before_cut.prev_conf      // the configuration in force there
    if queue is empty or ref's segment is newer than queue.back()'s:
        queue.push_back(a new record {ref, first_index = first})
    // otherwise the newest record already references the segment, and ref is dropped
    record = queue.back()
    record.max_index = entries.back().idx
    record.last_term = entries.back().term
    record.config = the last configuration entry of entries, if there is one
```

- **Why after the write.** Until the replacement batch is on disk, the truncated
  entries are the only copy of that part of the log. Their records keep an old
  `max_index`, which is above the commit index, so no release can touch them. If the
  queue were trimmed first, a release during the write could let their segments go, and
  a crash before the replacement is durable would leave a hole in the log.
- **A crash before the replacement batch is durable.** No replacement reaches the disk.
  Replay rebuilds the old end of the log, and Raft truncates it again when the leader
  appends.
- **Nothing on disk marks the stale copies.** Replay does not need a mark, see Crash
  recovery.
- **One term and one configuration per record.** A release writes the term of the entry
  at the released index and the configuration in force there. Appending keeps both
  right: they come from the batch's last entry and its last configuration entry. Only a
  cut moves `max_index` to an older entry. The record does not keep that entry's term,
  and the entry that set the configuration in force there may be in a record released
  long ago. Raft passes both with the replacement batch.
- **Raft still has them at the cut.** A cut replaces only uncommitted entries, so
  `idx - 1` is at or above the commit index, and Raft trims its in-memory log only below
  its own snapshot, which is at most the commit index. So `idx - 1` is an entry of the
  in-memory log or the snapshot's index. The fsm reads the term and the configuration
  when it hands the replacement entries to the io fiber
  (`fsm_output::truncation`), because the log can be cut again before those
  entries are stored.

### Apply path (connecting Raft commit to memtable flush)

When the state machine applies a committed entry, the entry's commitlog segment has to
stay on disk until what the apply wrote is in an sstable. The apply takes a clone of the
segment record's reference and hands it to the memtable, which is the mechanism ordinary
writes use:

```
state_machine::apply(), for the command at index N:
    each pin_*_for_apply(N) call first does:
        _apply_index = max(_apply_index, N - 1)    // every entry below N is applied
        maybe_release()                            // the front record now holds N
    a write:
        apply the mutation to the memtable of the tablet's table,
        with pin_target_table_for_apply(N)     // ref.clone(the tablet's table id)
    a resize marker:
        apply the marker's cell to the system.raft_groups memtable,
        with pin_raft_groups_for_apply(N)      // ref.clone(the system.raft_groups id)
    a truncate:
        apply_truncate_command(..., pin_raft_groups_for_apply(N))   // see Truncate

raft::server's applier fiber, after apply() returned for a batch of entries:
    persistence::on_applied(the batch's last index)   // may release segment records
```

- **A clone is counted under the table whose memtable gets it,** because a memtable flush
  drops its references under its own table id.
- **A cell derived from a log entry travels with that entry's segment.** A resize marker
  and the truncate record are cells of the group's row. They are written to the
  `system.raft_groups` memtable only, not through the commitlog, with a clone of the
  reference of the entry's segment. The entry therefore stays on disk until its cell is
  in an sstable. After a crash either the cell is durable, or the entry is on disk and is
  applied again.
- **The entry being applied is in the front record.** When `apply()` reaches the command
  at `N`, every entry below `N` is applied: Raft hands out commands in log order, and has
  nothing to apply for the dummy and configuration entries it skips between them.
  `pin_target_table_for_apply()` and `pin_raft_groups_for_apply()` advance the apply
  index to `N - 1` and release the records that it now covers. Such a record has a newer
  record after it, the one holding `N`, so it is closed. The reference then comes from
  the front record, and an index that record does not hold is an internal error.
- **A record is released as soon as `apply()` moves past it,** also in the middle of a
  batch Raft handed to `apply()`.
- **Raft reports what the state machine cannot see.** `apply()` is given commands only,
  so it cannot tell that a dummy entry, which a new leader appends first, or a
  configuration entry at the end of the log is applied. The applier fiber calls
  `persistence::on_applied(idx)` after every batch of applied entries, also one that held
  no command.
- **An exception in `apply()` loses nothing.** The clone goes away with the failed
  apply. The record keeps its own reference, so the entry stays on disk.
- **A batch that will never be applied** because its table or keyspace is gone does not
  block the queue: `apply()` returns without an error, so Raft counts the batch as
  applied and reports it.

### Errors in a group's fibers

A committed entry cannot be skipped: a replica that leaves one out diverges from the
others. So an error in the applier or the io fiber is either retried or kills the node:

- **The group 0 barrier in `apply()` is retried** with a backoff until it succeeds or the
  state machine is aborted. It waits for a schema version the node does not have yet, and
  its failure, a group 0 timeout for example, says nothing about the entry.
- **Every other error kills the node** (`on_fatal_internal_error()` in the group's
  `on_background_error`). A stopped fiber would leave the replica voting and acking appends
  while it applies nothing, and a leader's tablet would stop serving until a restart. After
  the restart, replay applies the entry again.

Errors that the server's own `abort()` causes do not count (`handle_background_error()`
in `raft/server.cc`), and `apply()` itself handles a dropped table or keyspace. A full disk
does not fail an apply: `apply_in_memory()` skips the critical disk utilization check of
the client write path.

### Releasing a segment

A segment record is the unit of release. `maybe_release()` releases the front record
once both hold:

- **Applied:** the apply index has reached its last entry
  (`max_index <= apply index`). The index follows Raft's applied index, which counts
  every entry, so a record that ends with a dummy or a configuration entry does not wait
  for a later command. Within a batch it also follows the commands as `apply()` reaches
  them (see the apply path). An applied entry is
  committed, so the commit index is not checked: Raft calls `store_commit_idx()` before
  it applies. The commit index is kept for the batch headers.
- **Closed:** no further entry of the group can land in its segment (see the next
  section).

A release writes the record's index, term and configuration into the group's row as the
snapshot descriptor, then drops the record:

```
store_commit_idx(idx):                  // no IO
    _commit_index = idx

on_applied(idx) noexcept:               // from raft's applier fiber
    _apply_index = max(_apply_index, idx)
    maybe_release()

pin_*_for_apply(idx):                   // from state_machine::apply()
    _apply_index = max(_apply_index, idx - 1)
    maybe_release()
    return queue.front().ref.clone(...)

mark_segment_closed(pos) noexcept:      // from a flush round
    _closed_up_to = max(_closed_up_to, pos)
    maybe_release()

maybe_release() noexcept:
    while the queue is not empty:
        r = queue.front()
        closed = queue.size() > 1 or r.segment() <= _closed_up_to.id
        if not closed or r.max_index > _apply_index: return
        write_snapshot_descriptor(r)
        queue.pop_front()               // destroys r and its reference

write_snapshot_descriptor(r) noexcept:
    _snapshot_config = r.config, or unchanged if r has none
    m = {snapshot_idx = r.max_index, snapshot_term = r.last_term,
         snapshot_config = _snapshot_config}        // at the shard's local timestamp
    apply m to the system.raft_groups memtable, with r.ref moved in
```

- **The row and the segment reference travel together.** The row write bypasses the
  commitlog and carries the record's own reference. One memtable flush of
  `system.raft_groups` then makes the row durable and drops the reference. "The row is
  durable" and "the segment may be deleted" are one event, so after any crash replay
  finds either the old row with every segment written after it, or the new row with the
  segments it covers possibly gone.
- **The release is synchronous.** It does not yield, does no IO, and calls into the
  commitlog only to move and drop references. This makes it safe to run inside a flush
  round.
- **A release cannot fail.** `maybe_release()` and `write_snapshot_descriptor()` are
  `noexcept`, and nothing retries a release. A release takes no new segment reference.
  The steps that can still throw are the allocations of the descriptor mutation and of
  its cells in the memtable, and an exception there terminates the process.
- **`snapshot_idx` is always a committed index,** by the first condition. It is usually
  behind what the group has committed: it advances one segment at a time.
- **`store_snapshot_descriptor()` does nothing.** Raft still calls it when its own
  size-based snapshot trigger fires. Only releases, and the end of commitlog replay,
  advance the row.

### How a group learns that its segment is closed

A record can be released only when no more entries of the group can land in its segment.
Two signals tell the group:

- **The group's own writes.** If the queue has a newer record, a later batch landed in a
  newer segment, so the front record's segment is closed. Under steady writes every
  record but the last one learns this at no cost.
- **Flush rounds,** for the last record of a group that stopped writing.
  `groups_manager::start()` registers one flush handler per shard. The handler reacts
  only to the `system.raft_groups` table id: for `(system.raft_groups, pos)` it calls
  `mark_segment_closed(pos)` on every group of the shard. A round names only segments
  that accept no more writes, so every segment at or below the segment of `pos` is
  closed.

Details:

- **A closed segment that holds a segment record is reported.** The record's own
  reference keeps the segment counted for `system.raft_groups`, so a round that walks
  the segment names that table. A round that names only the tablet's table says nothing:
  a segment can hold Raft entries of a group while the tablet's table has nothing in it.
- **The group remembers the report** (`_closed_up_to`). A record that is closed but not
  yet applied is released later, by the `on_applied()` or `pin_*_for_apply()` call that
  completes the conditions.
  A record that is applied but not closed is released once a newer record follows it,
  by the `store_log_entries()` call that adds it, or by a flush round.
- **After its releases, the handler flushes `system.raft_groups`.** The commitlog calls
  its flush handlers in no fixed order. If the database's handler runs first, the
  memtable holds nothing at or below `pos` yet, so it skips the flush, and the releases
  then move the references in. The handler's own `flush_memtables(pos)` call flushes
  them in the same round. If the database's handler already requested a flush, the call
  joins it.
- **A later release or apply waits for a later round.** A release completed by
  `store_log_entries()` or `on_applied()` can put a row into the `system.raft_groups`
  memtable after the round for its segment has passed, and an apply can do the same for
  the tablet's table. The commitlog guarantee covers this: the oldest segment is asked
  about again on every round.

The last record of a group that stopped writing, step by step:

1. A flush round reports `(system.raft_groups, pos)`.
2. `mark_segment_closed(pos)` releases the record: the row lands in the
   `system.raft_groups` memtable with the record's reference moved in.
3. The handler flushes the memtable in the same round. The flush drops the reference.
4. The segment is deleted once it and every older segment of the shard have no counts.

### Timestamps of the group's row

**Every write to a group's row takes the hosting shard's local timestamp
(`next_raft_groups_row_timestamp()`). A value that must be the same on every replica
travels in the log entry and is stored as a cell value.** Mutations of the user table
keep the timestamp the leader gave them.

| Cells | The value comes from | Written by |
| --- | --- | --- |
| vote, term | this replica's Raft | `store_term_and_vote()` |
| snapshot index, term, configuration | this replica's Raft | `bootstrap()`, `write_snapshot_descriptor()` at a release, `store_descriptor()` at the end of commitlog replay |
| resize markers | a marker entry of the group's log | `make_resize_marker_mutation()`, when the entry is applied |
| truncate record | a truncate entry of the group's log | `make_truncate_record_mutation()`, when the entry is applied |
| the row's tombstone | the group leaves the shard for good | `erase_persisted_state()` |

- **What the timestamps are for.** They order the writes that meet in one row. All of
  them are made by the one shard that owns the row. No replica reads, compares or merges
  another replica's row: each replica has its own row in its own partition of a
  node-local table.
- **The orders that matter.** A later descriptor must win over an earlier one. The
  tombstone must be above every cell written before the erase, or part of the row
  survives and the group reads as bootstrapped. It must be below every write made after
  the erase, or the next bootstrap and the votes after it are shadowed.
- **One local counter gives all of them.** `next_raft_groups_row_timestamp()` is the
  wall clock, or the last value plus one if the clock did not advance, per shard. The
  counter belongs to this table, and the CQL statements (votes, bootstrap, the erase,
  the descriptor at the end of replay) pass it with `USING TIMESTAMP`.
- **The counter is seeded at startup.** It restarts from the wall clock with the process,
  and the clock may be behind the one an earlier run wrote the rows with.
  `seed_raft_groups_row_timestamp()` raises it to the highest timestamp the shard's part
  of the table holds. It runs once the commitlog's writes to the table are back in its
  memtable and before anything writes a row.
- **`end_resize` stores the leader's timestamp as its value.** The marker entry carries a
  timestamp from the leader's clock, and the children of the resized group use that
  number. As a cell value it is the same on every replica. `start_resize` is a flag.
  `truncated_at` of the truncate record is stored as a value in the same way.
- **An entry applied twice writes the same value at a newer local timestamp.** A shard
  applies a group's entries in log order, at replay too, and an entry that is applied
  again is followed by every later entry applied again. So the order of the local write
  times is the log order, and the last write is the right one.
- **Why the leader's timestamp is not the write time.** A group's clock is not the node's
  clock: it can be ahead of a follower's by any amount. A cell written at the leader's
  timestamp could survive the row's erase, which is stamped by the local clock. Raising
  the tombstone above the leader's timestamp would shadow the bootstrap and the votes
  written to the same row later.

### Truncate

`TRUNCATE TABLE` on a strongly consistent table is serialized in each tablet's Raft log as
a `truncate_command`, the alternative of `raft_command` next to `write_mutation`. The
group's leader stamps it with a write timestamp from the same generator as the writes
(`truncated_at`). The entry's position in the log is the linearization point: applying it
drops every write ordered before it and keeps every write ordered after it, which `apply()`
applies to the emptied tablet in log order like any other entry of the batch.

`apply()` handles the command with `apply_truncate_command()`. Commitlog replay calls the
same function:

```
apply_truncate_command(idx, command, record, entry_ref):
    if record.last_truncate_request_id == command.request_id and record.truncate_index != idx:
        return                               // a retry of a request that was applied
    table::truncate_tablet_locally()         // drops the tablet's data on this shard
    record = {command.truncated_at, command.request_id, idx}
    apply record to the system.raft_groups memtable, with entry_ref
```

- **`record`** is the group's truncate record: the last truncate entry the group applied
  (`truncated_at`, `last_truncate_request_id`, `truncate_index`). The state machine reads
  it from the group's row before it applies the entry. Replay keeps its own copy, read
  with the row and updated by the truncates it applies.
- **`entry_ref`** is a clone, under `system.raft_groups`, of the reference of the segment
  that holds the truncate entry (`pin_raft_groups_for_apply()`). It is empty during
  replay, where no write carries a reference.
- **`truncate_tablet_locally()`** drops memtables without flushing them and deletes
  sstables. The storage group stays writable for the entries that follow.
- **The record is written after the drop.** It is a receipt, not the intent; the intent
  is the entry in the log. A crash between the two leaves no record, and the entry is
  applied again.
- **No `system.truncated` record is written.** It would raise the minimum replay position
  of the shard and make the commitlog replay skip whole segments, together with the Raft
  entries of every other group stored in them.

**Retries.** The topology coordinator retries a `TRUNCATE` until every tablet has
committed its entry, and a retry can land a second entry with the same request id in the
same log. The second entry must not truncate: a read may have observed the writes
committed between the two entries, and they have to survive. The id is the topology
request's id, so a new `TRUNCATE` statement is a new truncate.

**The rule: the record identifies an applied entry by request id and index. The same
request id at the same index is the same entry being applied again, and it truncates
again. The same request id at another index is a retry, and is skipped.**

#### Why the same entry must truncate again

An entry can be applied a second time after a restart. The fact that it was committed is
on disk only once a later batch carries a commit index that covers it, so Raft may get
the entry back as uncommitted, commit it again and apply it again.

| Position in the commitlog | Written | Content |
| --- | --- | --- |
| 100 | batch A | entries 5 and 6, which are writes; the header says 4 is committed |
| 200 | batch B | entry 7, a truncate by request R; the header says 6 is committed |

Before the crash 5, 6 and 7 were applied, and the record "R, index 7" reached an sstable.
Both batches are still on disk, because their segment waits for an older one. No batch
was written after B, so nothing on disk says that 7 is committed.

1. **At 100** replay reads the group's row. It holds the record "R, index 7".
2. **At 200** the header says 6 is committed. Replay applies 5 and 6 to the tablet's
   memtable, as it does with every committed entry it reads: it cannot know whether
   their data was flushed. Entry 7 is buffered as uncommitted.
3. **After replay** Raft gets 7 back, commits it again and applies it. The record says
   index 7 and the entry is at 7, so it truncates, and the data of 5 and 6 goes. If
   entry 7 were skipped because "R is done", 5 and 6 would stay: truncated data would be
   back.

Truncating again loses nothing. It also drops the sstables with the writes made after
entry 7. By the suffix fact, if the batch of entry 7 is on disk, every later batch is on
disk too, and replay or Raft applies those writes again right after the truncate.

This is a general property: **nothing is applied again alone.** If an entry's batch is on
disk, every later batch is on disk too, and all of them are applied again, in log order,
with no gaps. A cell that later entries set or delete ends in the right state. The one
thing to watch is an apply that decides by reading the row, because the row on disk can
already hold the effect of a later entry. The truncate is the only such apply, which is
why its record holds the index.

#### Why the record travels with the entry's segment

**The record must not be lost while a retry of its request can still be replayed without
the original entry.** Otherwise replay meets the retry with no record and no original
entry, takes it for a new request, and truncates. That deletes the writes made between
the truncate and its retry, and their batches may be gone as well.

| Segment | Content |
| --- | --- |
| S1 | entry 7, a truncate by request R; entry 8, a write W |
| S2, newer | entry 9, a retry of R; then a batch whose header says 9 is committed |

Suppose the record were an ordinary write to the row, not tied to S1:

1. **All three entries are applied.** 7 drops the data and writes the record "R, index
   7". 8 puts W into the tablet. 9 is skipped as a retry.
2. **S1 is deleted.** W is flushed to an sstable, the group releases S1, and the row
   written by that release is flushed.
3. **The record is not in an sstable yet.** The flush that let S1 go says nothing about
   the memtable that holds the record.
4. **The record's copy in the commitlog does not help.** It was written when 7 was
   applied, which can be later in the commitlog than the batches of S2. Replay reads the
   group's row once, at the group's first batch, before it gets there.
5. **Crash.** Replay starts at S2, finds no record in the row, and applies entry 9 as a
   new truncate. W is lost.

With the clone of the reference, S1 cannot be deleted before the memtable that holds the
record is flushed. After a crash either the record is in an sstable and 9 is skipped, or
S1 is on disk: 7 is applied again and writes the record, 8 is applied again, and 9 is
skipped.

For the same reason the record never goes through the commitlog: it is applied to the
memtable only.

#### How the operation is driven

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
which missed the entry still holds the data until it catches up on the log, and a read
which is not linearizable may return pre-truncate data from it meanwhile; a linearizable
read runs a read barrier first and never does.

There is no single cut across the tablets: each tablet's group commits its entry at its own
moment, so a write running concurrently with the `TRUNCATE` may land before the entry on one
tablet and after it on another, and so be dropped on the first and survive on the second.
The same holds for a batch across tablets.

Not implemented yet, planned as a follow-up:

- Snapshot transfer has to carry the truncate record, and a replica installing a snapshot
  whose `truncate_index` is above its applied index has to drop all its local data for the
  tablet first: the truncate entry is below the snapshot, so the replica never applies it,
  and without the drop the data it holds from before the truncate would survive. The
  snapshot-transfer tickets do not mention this; it is written down only here.

### Group lifecycle and incarnations

What happens to a group's references and to its row when the group goes away:

```
group deletion at shutdown (group_deletion_reason::node_shutdown):
    abort the raft server
    detach every reference              // ~raft_commitlog(); the segments stay for replay

group deletion when the shard stops hosting the group (group_deletion_reason::tablet_left):
its tablet left the shard, a resize replaced the group, or its table was dropped:
    abort the raft server
    release_all()                       // the queue is cleared, every reference is dropped
    erase_persisted_state()             // DELETE of the group's row, synced to the commitlog

startup (groups_manager::start()), after the hosted groups are started:
    for each row whose group this shard does not host (load_group_boot_states()):
        drop the group's replayed entries, DELETE the row

cleanup of a tablet that left the shard (storage_service::cleanup_tablet()),
driven by the topology coordinator and repeated until it succeeds:
    groups_manager::wait_for_group_deletion()    // no batch of the group after this,
                                                 // and its row is erased
    table::cleanup_tablet():
        stop and clean the tablet's compaction groups
        write the commitlog cleanup record {the table, the tablet's token range,
                                            commitlog::last_written_position()}
```

- **Why the references can go at teardown.** Nothing will read the group's log on this
  shard again: replay skips the batches of a group that the shard does not host.
- **Why the references are detached at shutdown.** The entries that are not committed or
  not applied yet exist only in the commitlog, and the next start replays them.
- **Why the row is deleted.** A later return of the tablet would otherwise rejoin the
  group claiming a commit index whose entries it does not have.
- **Why the startup scan.** A deletion that was cut short by a crash leaves the row
  behind, and nothing in memory remembers it after the restart. The scan erases every row
  of the shard whose group is not among the started ones, before any cleanup is served.
- **A failed erase is fatal.** Nothing repeats it, and a row left behind would make the
  group read as bootstrapped.

#### An earlier incarnation's batches

A tablet can leave a shard and return to it. The shard's commitlog then holds, oldest
first: the batches of the old incarnation, the `DELETE` of its row, the bootstrap of the
new incarnation, and the new batches. The group id is the same, and the shard hosts the
group again, so replay cannot tell from the batches themselves that the old ones are
dead. Replaying them would be wrong:

- **Old committed writes would land in the tablet.** The cleanup dropped that data and the
  tablet came back with data from the other replicas. The old writes can bring back
  rows that were deleted or truncated in the meantime.
- **An old truncate would delete the data the tablet came back with.** Nothing in this
  node's log restores it.
- **The old uncommitted entries would be mixed into the new incarnation's log.**

The **commitlog cleanup record** fences them. It is the mechanism that protects every
tablet, not only strongly consistent ones:

- **The record.** Tablet cleanup (`table::cleanup_compaction_groups()`) writes, for the
  tablet it removes, the table, the tablet's token range, and a position, into
  `system.commitlog_cleanups`. Replay skips a mutation of that range at or below that
  position.
- **One rule covers both kinds of commitlog entry.** `commitlog_replayer` compares an
  entry's position with `token_min_pos(table, shard, token)`: for a mutation with the
  mutation's token, and for a Raft batch with the table and the last token of the
  group's tablet.
- **The position is `commitlog::last_written_position()`:** the end of the newest entry
  added on the shard when the cleanup runs. Everything the departed replica wrote, as
  mutations or as Raft batches, is at or below it. Everything a later incarnation writes
  is above it: no batch of the group is written after the teardown, and the tablet
  returns only after its cleanup has finished.
- **Why not the highest position applied to the table's memtables.** A Raft batch moves
  that position only when one of its entries is applied. Example: the group writes a
  batch at position 500 with entry 10, and the tablet leaves before entry 10 is applied.
  The last mutation applied to the table was at 400, so the record would say 400. The
  tablet returns and the node crashes. Replay would not skip the batch at 500, and entry
  10 of the old incarnation would join the new incarnation's log.
- **The record does not affect the group's row.** The row's own mutations in the
  commitlog (bootstrap, votes, the `DELETE`) belong to `system.raft_groups` and are
  replayed in log order.
- **Records live for one process run.** Every start ends by deleting all replayed
  segments, and then drops all records (`drop_all_commitlog_cleanup_records()`). So old
  batches can meet a new incarnation only when the tablet leaves, returns and the node
  crashes within one run.
- **Repair must not run on a strongly consistent table.** Repair also writes cleanup
  records, and its position means "flushed up to here". That says nothing about a Raft
  batch whose entries are not applied yet, so replay could skip a batch that is still
  needed. Nothing refuses such a repair yet, see the FIXME in `serving_replicas()`.

### Crash recovery (commitlog replay)

After a crash a group's state is in two places: its row, and the batches in the segments
that survived. Replay applies the committed commands to the user tables, and rebuilds
the row and the part of the log that is not committed yet.

The replayer reads a shard's segments in id order, which is the order they were written
in, and meets both normal mutation entries and Raft batches:

```
Commitlog replayer (startup)
    │
    ├── mutation entry → apply to memtable (existing path)
    │
    └── raft_commitlog_batch → raft_replay_consumer
```

`raft_replay_consumer` lives for this one replay. `main()` starts it on every shard right
before the replay, once tablet metadata is loaded, because it decides at construction
which groups the shard hosts.

Raft replay is a single pass. Nothing is collected and sorted afterwards: each batch is
processed as it is read. This bounds what is buffered to a group's uncommitted entries,
plus the committed ones that no batch header has reported yet.

```
// commitlog_replayer::impl::process(), one commitlog entry at a time

a mutation of table T with token t, at position p:
    if p <= token_min_pos(T, p's shard, t): skip
    apply it to the memtable
    // the CQL writes to the groups' rows land here, in log order

a raft batch of group g, at position p:
    if this shard does not host g: skip             // find_hosted_group()
    if p <= token_min_pos(the table of g's tablet, p's shard, the tablet's last token): skip
                                                    // an earlier incarnation
    add_batch(g, batch)

// raft_replay_consumer

add_batch(g, batch):
    st = the state of g
    if st is new:
        st.row = the group's row                    // load_descriptor(), read once
        internal error unless the row exists
        st.c = 0                                    // the latest commit index from a header
        st.top = none                               // the last index of the latest batch
        st.buf = []                                 // entries above st.c, oldest first
    first = batch.entries.front().idx
    internal error unless batch.commit_idx < first, and st.c <= batch.commit_idx
        or batch.commit_idx + 1 == first > max(st.row.snapshot_idx, the last entry applied)
           (a tail rewritten by a replay that stopped applying)
    hole unless st.top is none or first <= st.top + 1
    st.c = max(st.c, batch.commit_idx)
    apply and drop the buffered entries with idx <= st.c, until one cannot be applied yet
    drop the buffered entries with idx >= first     // the batch replaces them
    st.buf.append(batch.entries)
    st.top = batch.entries.back().idx

finalize(), after the pass, for each group:
    S = max(st.c, st.row.snapshot_idx)
    apply and drop the buffered entries with idx <= S
    accounted = max(st.row.snapshot_idx, the last entry applied)
    next = st.buf.front().idx, or st.top + 1 if st.buf is empty
    hole unless next == accounted + 1               // then accounted == S, unless applying stopped
    S = accounted
    if S > st.row.snapshot_idx:
        store_descriptor(S, the term of entry S, the newest configuration applied)   // CQL
    write st.buf as one batch with header S into the new commitlog

then: flush all memtables, delete the replayed segments, drop the cleanup records.
finalize() returns each group's rewritten entries with the reference of their batch
(recovered_raft_logs), and groups_manager::start() takes them. Queuing a group's start
hands the group its own, and the group makes a segment record of them. start() releases
the references of the groups the shard does not host. A log whose group has not started
yet when the node shuts down is detached, never released.
```

"Apply" an entry (`apply_committed()`): it must be at or below
`max(st.row.snapshot_idx, the last entry applied) + 1`, or replay stops applying the
group; a write goes to the memtable of its table; a resize marker goes to the group's row; a truncate runs
`apply_truncate_command()`; a configuration is remembered for the row that
`finalize()` writes. No write made by replay carries a segment reference: all
memtables are flushed before any replayed segment is deleted.

The checks and rules, one by one:

- **A group that this shard does not host is skipped.** The test is `hosts_raft_group()`,
  the same one that decides whether the running group is torn down, and it is
  stage-aware: a leaving replica stops hosting the group at `cleanup`, while it is still
  listed in `tablet_info::replicas`. Deciding by the replica list instead would recover a
  log whose references the teardown has already dropped. Tablet metadata at replay is
  not older than it was at the crash: it is kept in the schema commitlog, a separate
  commitlog that is replayed earlier in the start. The cleanup records are kept there
  too.
- **A batch at or below the tablet's cleanup record is skipped.** It belongs to an
  earlier incarnation.
- **The row is read once per group,** at the group's first batch that is not skipped. By
  then replay has applied every commitlog entry before the batch, and that is all a
  batch can depend on:

  | Write to the row | Through the commitlog? | Can a batch need it before replay reaches it? |
  | --- | --- | --- |
  | bootstrap | yes | No. It is written before the incarnation's first batch. |
  | `DELETE` when the tablet leaves | yes | The old incarnation's batches come before it, and the cleanup record skips them. |
  | vote | yes | No. Replay does not use it. |
  | release | no, memtable only | No. Replay takes the commit index from batch headers. |
  | resize marker | no, memtable only | No. Replay writes it again when it applies the marker entry. |
  | truncate record | no, memtable only | No. Either it is in an sstable, or the truncate entry is on disk and replay applies it again. |
  | the row written by `finalize()` | yes, in the new commitlog | No. A later replay computes the same value from the same segments. |

- **A hosted group with a batch that is not skipped always has a row.** The bootstrap row
  is written by CQL, synced, before the group's Raft server starts. A missing row is an
  internal error.
- **The header check.** A group's commit index never goes back while it runs, and a batch
  is written after the entries its commit index covers. A group restarts only through a
  replay, which leaves the row at or above every commit index the old batches carried,
  unless it stopped applying the group. Then the rewritten batch starts right after the
  last entry applied and carries that entry's index, and the next replay may read it
  after higher headers. Such a batch has its header right below its first index and
  starts above what is accounted for, since the next replay applies no more than the one
  that wrote it. It does not lower `st.c`. Any other header that breaks this is an
  internal error.
- **The hole check.** Every batch after the first one read continues the previous one or
  replaces its end: the commitlog deletes a shard's segments oldest first, so once one
  batch of the group is read, every later one is on disk too. A batch that starts beyond
  the end of the previous one means that the entries in between were in a segment file
  that is gone. Only a segment file lost outside of the commitlog leaves a hole, and a
  hole is an internal error that refuses the start (`cannot replay the raft log: group
  ... is missing indexes ...`).
- **The first batch read is judged later.** The entries before it were in segments that
  are deleted. They are at or below the row's index, or they are the start of a tail
  which an earlier replay rewrote before the node crashed while deleting the old segments;
  the rewritten copy comes later in the commitlog. The tail is uncommitted, unless that
  replay stopped applying the group. So replay checks
  only where the missing entries are needed: an entry is applied right after what is
  accounted for, the row's index or the last entry applied, and the log handed to Raft
  in `finalize()` continues right after what is accounted for.
- **The log handed to Raft continues right after what is accounted for.** It is a hole
  when it starts further on: a header committed entries that are in no segment. It is a
  hole too when the log read ends at or below the row's index: once one batch is read,
  every later segment is on disk, and a segment that held the rest is gone. When the
  check passes, what is accounted for is `S`, so the last entry applied is entry `S`
  whenever `S` is above the row's index. A group whose applying stopped is the exception,
  see below.
- **A refusal can come after a truncate was applied again.** Replay applies the
  entries in log order and finds a hole only when it reaches it, so a truncate before
  the hole may already have deleted the tablet's sstables, which held writes made after
  the truncate. Those writes are in the entries after the truncate, so the two ways out
  that the refusal names bring them back: replay over the restored segment files applies
  them again, and a rebuilt replica does not use the local sstables.
- **Entries are applied when a header covers them.** Raft never replaces a committed
  entry, so every index at or below a header's commit index had its current copy written
  before that batch, and replay has read it.
- **A later batch replaces the buffered entries from its first index on.** This is how
  stale copies are dropped, with no mark on disk and no comparison of terms. By the
  suffix fact, a stale copy that is still on disk is followed in the commitlog by its
  replacement, or the replacement was never written. In the second case the truncated
  entries are all on disk, Raft gets them back and truncates them again.
- **Every committed command that is read is applied, also those at or below the row's
  `snapshot_idx`.** They were applied before the crash, but maybe only to a memtable that
  the crash lost. Every later command is applied again after them.
- **The row's index is never the starting commit index.** A stale copy can sit at or
  below `snapshot_idx`, waiting for its replacement later in the commitlog. It can never
  sit at or below a commit index read from a header. So `st.c` starts at 0 and comes only
  from headers, and the row's index is used when the first entry is applied and in
  `finalize()`.
- **The row is written only if replay moved its index.** The write goes through CQL, and
  `system.raft_groups` has `wait_for_sync_to_commitlog`, so the row is in the new
  commitlog before the rewritten batch.
- **The rewritten batch** has the format that `store_log_entries()` writes. The starting
  group puts it through the same `account_batch()`, which gives the group a segment
  record with a reference in the new commitlog. A release drops it like any other.
- **A crash during startup converges.** Until the replayed segments are deleted, the next
  replay reads the same segments, followed by the new row and the rewritten batch. That
  batch only replaces the buffered entries with identical ones.
- **Replay stops applying a group at an entry it cannot apply yet** (SCYLLADB-5027).
  Usually it is a write in a schema version this node does not have: group0 and the
  tablet's group are independent, so a replica can commit writes in a version that
  group0 has not brought to it yet. Only a group0 barrier fetches the version, and group0
  does not run during replay. From that entry on nothing of the group is applied, since
  a later entry, such as a truncate, may depend on it. `finalize()` lowers `S` to what is
  accounted for, so the entry and the rest go back to Raft, and the state machine applies
  them after startup behind a barrier. This is possible only above the row's index, where
  Raft's log starts. At or below it the state machine applied the write before the crash,
  so the version is known, and an unknown one is an internal error. An entry that does
  not follow what was applied stops the applying too: after a crash during the deletion
  of the old segments, the tail rewritten by such a replay brings the entries in between
  later, and `finalize()` refuses the boot if nothing does. The rewritten tail is one
  batch, and it fits: the state machine never applied its first entry, so before the
  crash all of it was in Raft's log, and the commitlog holds a follower's whole log.

### Strictness

A problem that could lose or corrupt a group's log stops the node instead of being
skipped or retried.

- **A segment that could not be read in full refuses the boot,** once this shard hosts a
  strongly consistent group. The hole check catches a gap it can see. A lost end of the
  log is the case it cannot see: the batch that carried the higher commit index went
  down with the unread bytes, so Raft would get a log shorter than the one the node
  acknowledged. Replay stops at the first such segment and names it.
- **`strongly_consistent_tables_start_on_damaged_commitlog` is the operator's override**
  for that refusal. It is the way out while the commitlog still reports an intact
  segment as damaged (SCYLLADB-4853). A node started that way runs a log that may be
  short of entries the quorum committed. The end of a segment where writing stopped at
  the crash is not damage and is not reported.
- **A hole in a group's log refuses the boot,** see the hole check above.
- **A Raft batch that fails to decode or to apply fails the replay.** A mutation entry
  that fails is counted and skipped. Skipping a Raft batch would take its state
  transitions with it, and the rest of the pass would run against a commit index and a
  buffer that never saw them.
- **A release cannot fail,** see Releasing a segment.
- **A row that cannot be erased** is fatal.
- **Startup refuses to run with fewer shards than a tablet replica needs**
  (`check_tablet_replica_shards()`), so a group's segments are replayed by the shard that
  hosts the group.

# Failed writes and driver retries

A strongly consistent write that fails with a timeout, a write failure, a
server error or a connection error has an unknown outcome: it may have been
committed, or may be committed later, even after the application's later
writes. Timeouts are only the most frequent case.

The driver must not retry such a write on its own: a second attempt can apply
the write twice. Drivers retry statements marked idempotent, and may also send
them twice through speculative execution. Mark a write idempotent only if
applying it a second time, however late, does no harm. Query builders, object
mappers and session-wide defaults can mark writes on their own: remove the mark
from those that are not safe to apply twice. Reads are safe to mark. Some
drivers retry even unmarked writes after an unknown outcome. See
[Driver settings](#driver-settings).

The application can retry a write that is safe to apply twice. A plain
overwrite is safe to apply twice only if nothing, not even the same client,
later overwrites or deletes what it wrote.

Timeouts and write failures report the consistency level of the original
request, so a retry policy that retries at the reported level keeps it. Do
not use a retry policy that lowers the consistency level.

Timeouts, failures and Unavailable errors give the number of replicas the
request requires: a majority of the tablet's Raft voters for a write or a
read at QUORUM or LOCAL_QUORUM, and 1 for a read at ONE or LOCAL_ONE.

## What an error says about a request

An error on a strongly consistent table falls into one of three categories:

| Category | Meaning | Errors |
| --- | --- | --- |
| conclusive | had no effect, and gets the same error if sent again | SYNTAX_ERROR, INVALID, UNAUTHORIZED, FUNCTION_FAILURE, PROTOCOL_ERROR; a request the driver rejects without sending it |
| intermittent | had no effect, and may succeed if sent again after a delay | UNAVAILABLE, OVERLOADED, IS_BOOTSTRAPPING, UNPREPARED, READ_TIMEOUT, READ_FAILURE; a request the driver could not send |
| uncertain | may have run, or may still run | every other error, such as WRITE_TIMEOUT, WRITE_FAILURE and SERVER_ERROR; a timeout in the driver, even one that lists other errors; a lost connection; an error that doesn't tell whether the driver sent the request |

An error that holds one error per node, such as the Python driver's
`NoHostAvailable`, counts as its worst one: uncertain if any of them is, else
conclusive if any of them is, else intermittent.

An error may describe only one attempt. If the driver can retry a write after an
uncertain error or send it twice, as it can with one marked idempotent, no error
proves that the write had no effect.

After an uncertain error, a read can be sent again. Send a write again only if
it is safe to apply twice, or if the steps below show that it was not applied.
If the write depends on a read, start over from the read only if the steps show
that the write was not applied. Otherwise the old and the new write can both
take effect, and the old one can even overwrite the new one. Starting over
doesn't protect against other clients that write between the read and the write.

## Finding out whether a write was applied

After WRITE_TIMEOUT, WRITE_FAILURE or SERVER_ERROR, the steps below tell whether
a write was applied. They need a write that sets its timeout with
`USING TIMEOUT` and leaves something for good, such as a row with a unique ID.
A value that a later write can replace is not enough. If a write is not safe to
apply twice, always send it in this form. A batch has to set the timeout with
`BEGIN BATCH USING TIMEOUT`: a timeout on a statement inside the batch is
ignored, and a batch built with the driver's API can't set one.

1. After the error, wait for the write's timeout plus the largest clock skew
   between nodes. No node submits the write to Raft after this wait. Don't
   write the same data until the last step is done.
2. Write a marker to the same partition, in a row or column kept for this
   purpose, and repeat it until it succeeds. The earlier write is applied
   before the marker, or never. If step 3 looks for a row, put the marker in
   another row of the partition, because a marker creates the row it is written
   to. In a table without clustering columns, step 3 has to look for a column
   value that the write leaves for good.
3. Read, at QUORUM or LOCAL_QUORUM, what the write leaves for good. If it isn't
   there, the write was not applied and never will be.

The steps also work while the tablet migrates, but not if the table is truncated
or dropped in the meantime.

After any other uncertain error, such as a lost connection or a timeout in the
driver, a missing write proves nothing: the request may still be waiting on a
node. The same holds if an earlier attempt may have ended that way, or if the
driver gave up on a speculative execution.

## Driver settings

- Retry policy: one that, after an uncertain error, retries only statements
  marked idempotent. The defaults of the Rust and Java drivers do that. In
  Python, use `scylla-driver` 3.29.14 or later with the default `RetryPolicy`:
  older versions and `cassandra-driver` can retry any write under every policy.
  Don't use `ExponentialBackoffRetryPolicy`: it also retries unmarked writes. In
  gocql, use `SimpleRetryPolicy{NumRetries: 0}`, and in C#,
  `FallthroughRetryPolicy`.
- Consistency level: QUORUM or LOCAL_QUORUM. At LOCAL_ONE, the default of
  `scylla-driver` 3.29.14 and some other drivers, writes fail, and reads succeed
  but are not linearizable.
- Request timeout: above the timeout that the coordinator applies, with room
  for one retry, because in some drivers one timeout covers all attempts. The
  coordinator uses `USING TIMEOUT`, else the service level's timeout, else
  `write_request_timeout_in_ms` or `read_request_timeout_in_ms`. If the driver's
  timeout expires first, a missing write proves nothing.
- Client timestamps: off, for example with `use_client_timestamp = False` on
  the Python driver's session. The Raft leader sets the timestamp of a write.
  ScyllaDB ignores the one that the driver sends, and plans to reject it
  (SCYLLADB-4215). Use a separate session if eventually consistent tables need
  client timestamps.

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
- a leader whose clock stays unusable for 2Δ hands
  leadership to an up-to-date voter whose clock works. Followers report their clock health
  in `append_reply::clock_ok`.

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
the entry. The marker carries a timestamp taken by the leader which appended it. For `end_resize`
every replica stores that timestamp as the value of the cell, so every replica and every replay
records the same number. The cell itself is written at the replica's own local timestamp (see
Timestamps of the group's row). The kind of resize in progress comes from the tablet metadata,
not from the markers.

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
