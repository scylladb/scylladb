<!--
Copyright (C) 2026-present ScyllaDB
SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
-->

# Cluster Config

This document is the design for cluster config. It first defines the shared foundation — the model and mechanisms common to every option category — and then covers the option categories that build on it:

- Native Cluster Config Options
- Options Migrated From `db::config.cc`
- Options Migrated From Legacy Schema Properties

The initial implementation covers the shared foundation, native options and options migrated from `db::config.cc`. Options migrated from legacy schema properties are described here once they are designed.

Read the shared foundation first, then the category section for the option you are working with.

The target audience is Scylla developers implementing the feature and operators reasoning about the model.

## Overview

Cluster config is a centralized, feature-gated, schema-backed metadata system for a bounded set of supported configuration keys. It lets operators store overrides at multiple scopes, resolve an effective value through a fixed precedence order, inspect effective values through `DESCRIBE`, and apply supported options to a running node without a restart through registered callbacks.

The easiest way to think about it is:

- one logical override model for every scope
- one resolver that picks the effective value from the scope chain
- one schema-backed persistence path for all writes


Registry metadata lives in `db/cluster_config_registry.{hh,cc}` and is the source of truth for which keys exist, which scopes they support, what types they accept, and the cluster feature advertised for each. Resolution and callback dispatch center on `db::cluster_config_manager`, which loads from schema-backed metadata.

Every option, regardless of category, uses the same stored-override model — overrides live in a `configs` map column in the schema tables (see Storage Model) — and the same scope-resolution model. The categories differ only in two things: the CQL syntax used to set and read an option at each scope, and how (or whether) the resolved value is applied to a running node. The schema-version, digest, and prepared-statement consequences of a write are uniform across options (see Schema-Backed Ownership).

## Fundamental Model

### Scope Hierarchy

The feature defines six scopes, organized into two independent resolution domains that share `CLUSTER` as a common fallback:

- table-oriented domain: `TABLE -> KEYSPACE -> CLUSTER`
- node-oriented domain: `NODE -> RACK -> DATACENTER -> CLUSTER`

Each chain is listed from most specific to least specific. A lookup follows the chain for the domain implied by its target — not a single global ordering — and the first matching stored override along that chain wins. `CLUSTER` is the last scope consulted in both domains.

`CLUSTER` is only the last *scope*, not the last resort: if no scope in the chain — including `CLUSTER` — has a stored override, the lookup returns absence and the caller falls back to the option's built-in default (the hard-coded value, or the subsystem's own default). See [Resolution Precedence](#resolution-precedence).

### Stored Overrides and Effective Values

Each scope stores only overrides. Effective values are derived at read time by resolution across the scope chain.

The stored-override rule is simple:

- if a scope stores an override for a key, that key appears in the scope's `configs` map
- if a scope does not store an override for a key, the key is absent from the scope's `configs` map
- `= NULL` removes the stored override at the current scope by removing the key from that scope's `configs` map

The user-facing read rule is different. `DESCRIBE` reports a cluster-config option as one property line per option, in ordinary WITH-clause position, in one of two forms:

- a **live property** (`AND <option> = <value>`) is the *write view*: exactly what is stored at the described object's own scope
- a **commented-out property** (`-- AND <option> = <effective>`) is the *read view*: the effective value the object inherits without storing anything itself

Both forms end with a trailing inline comment carrying the value's provenance:

```
AND <option> = <value>  -- from <scope> (<scope>=<value|NULL>, ...)
-- AND <option> = <effective>  -- from <scope> (<scope>=<value|NULL>, ...)
```

**Live property rule.** A live property is emitted if and only if the object's own `configs` map stores the option. No folding, no inheritance: emitting an inherited or defaulted value as a live property would, on replay, invent an override at that scope and detach the object from later broader-scope changes. Because every live property is exactly a stored override, replaying `DESCRIBE` output as-is reproduces the stored `configs` maps (no invented overrides, no dropped ones), so later ALTERs at broader scopes and future default changes keep propagating exactly as they did in the source cluster.

**Commented property rule.** An option that stores nothing at the described scope but resolves through a broader scope appears as the same property line, commented out, carrying the effective value. The line is real, executable CQL behind its marker: erasing just the leading `-- ` and replaying pins the currently effective value at the described scope as an explicit override. Pinning is always this deliberate one-keystroke edit, never something replay does on its own.

**Provenance trailer.** To read the trailing comment:

- the scope after `from` names where the effective value comes from
- the parenthesized chain lists every scope of the option's domain chain visible at the described scope, most specific first, unconditionally; each entry shows the override stored at exactly that scope, or `NULL` when that scope stores nothing
- the effective value on the property's right-hand side is the resolution of exactly the printed chain (the leftmost non-`NULL` entry), so the value, the `from` scope, and the chain can never disagree
- values are rendered as CQL literals (text values single-quoted, numeric and boolean values bare) on both sides, so the effective value is directly executable
- the trailer stays a valid inline comment after the property is uncommented; it is informational only, is never replayed by CQL, and is a snapshot: after an uncomment-and-replay the next `DESCRIBE` regenerates it against the new stored state

For example, `DESCRIBE TABLE` on a table that stores nothing itself, under a keyspace storing `false` and a cluster storing `true`, emits

```
    -- AND some_option = false  -- from keyspace (table=NULL, keyspace=false, cluster=true)
```

and no live `AND some_option = ...` property: the keyspace holds the most specific stored override, and the table's own scope stores nothing.

**When nothing is shown.** An option with no stored override at any scope in the chain is invisible: no line in either form. (It resolves to its built-in default, which `DESCRIBE` does not report.)

**Tier rule.** `WITH INTERNALS` is the round-trip tier, emitted by backup: pure, replayable CQL with stored overrides only and no comments of either kind. `DESCRIBE KEYSPACE` and `DESCRIBE TABLE` emit the stored overrides as properties of the `CREATE` statements; `DESCRIBE SCHEMA` emits each scope's stored overrides as a standalone `cluster_config`, `keyspace_config` or `table_config` row instead (see [Introspection CQL Surface](#introspection-cql-surface)).

Two mechanical notes:

- in the plain tier the terminating `;` moves to its own line: the CQL `COMMENT` lexer token requires a newline terminator, so a trailing comment on the statement's last line would make the emitted `create_statement` fail to parse as a single request
- `DESCRIBE` visibility is a per-option policy decision, independent of a write's schema-version, digest, and prepared-statement consequences (see Schema-Backed Ownership)

### Schema-Backed Ownership

Cluster config treats configuration metadata as schema-owned metadata, not as a side channel.

That means:

- all scopes persist through schema-backed metadata
- all config mutations use the schema-backed mutation and agreement path
- because every write goes through that path, every config write — regardless of option or scope — bumps the global schema version and changes the schema digest
- prepared-statement invalidation is determined by scope, not by option: a write invalidates prepared statements for a table only when the write path raises a per-table schema-change notification for that table — for a native option that happens only at `TABLE` scope, and only for the targeted table; `KEYSPACE`, `CLUSTER`, `DATACENTER`, `RACK`, and `NODE` writes raise no per-table notification and invalidate no prepared statements

These consequences are uniform across options. There is no per-option "does this bump the version/digest" dial: schema-backed persistence implies version and digest participation for every write, because the schema path is also the agreement and versioning mechanism. The only consequence that varies is prepared-statement invalidation, and it varies by scope (whether the write path raises a per-table schema-change notification for the target table), not by option policy. The stored value lives out-of-band in the config tables, so even a `TABLE`-scope write does not change the target table's own per-table schema version; the invalidation comes from an explicit per-table notification raised for that one table.

This is the authoritative statement of those consequences; later sections refer back here rather than restating them.

## External Surfaces

### Management CQL Surface

Grammar lives in `cql3/Cql.g`. Statement execution will reuse existing alter-keyspace / alter-table paths where appropriate and add new node-oriented-scope statement support.

The management surface has two shapes:

- table-oriented scopes use `ALTER KEYSPACE|TABLE <target> WITH ...`
- node-oriented scopes use `ALTER DATACENTER|RACK|NODE <target> WITH ...`

`ALTER CLUSTER ... WITH ...` sets the shared `CLUSTER` fallback. Because `CLUSTER` is the final fallback for both domains, it is valid for a table-oriented or a node-oriented option.

For example, a table-oriented option is set through the table-oriented forms, with `CLUSTER` as the shared fallback:

```cql
ALTER CLUSTER WITH some_table_option = 1;
ALTER KEYSPACE ks WITH some_table_option = 2;
ALTER TABLE ks.tbl WITH some_table_option = 3;
```

A node-oriented option is set through the node-oriented forms (the datacenter, rack, and node targets are validated against the live topology), again with `CLUSTER` as the shared fallback:

```cql
ALTER CLUSTER WITH some_node_option = 7;
ALTER DATACENTER dc1 WITH some_node_option = 8;
ALTER RACK dc1 rack1 WITH some_node_option = 9;
ALTER NODE 7f4d8b1e-1c2a-4f3b-9e6d-0a1b2c3d4e5f WITH some_node_option = 10;
```

Values are not limited to scalars. An option whose value is a map reuses the CQL map spelling, e.g.,

```cql
ALTER CLUSTER WITH some_map_option = {'mode': 'repair', 'propagation_delay_in_seconds': '3600'};
ALTER KEYSPACE ks WITH some_map_option = {'mode': 'timeout', 'propagation_delay_in_seconds': '86400'};
ALTER TABLE ks.tbl WITH some_map_option = {'mode': 'disabled'};
```

Across both shapes, the user model is the same:

- setting a value creates or replaces the stored override at that scope
- if the value of the config option is a map, the override is atomic: the whole map at that scope becomes effective (missing keys are not inherited from broader scopes)
- setting `= NULL` removes the stored override at that scope
- if no stored override remains at the target scope, the value falls back to inheritance

For example, removing the table-scope override makes `ks.tbl` fall back to the keyspace value (or, if none, the cluster value, and finally the option's built-in default):

```cql
ALTER TABLE ks.tbl WITH some_table_option = NULL;
```

#### Common Validation Rules

- an option is rejected until its own cluster feature and the registry's base feature are enabled cluster-wide
- unknown keys are rejected before any schema mutation is generated
- known keys are validated against allowed scope and declared value type before write
- `= NULL` means remove the stored override at the addressed scope and return to inheritance. Only the bare `NULL` keyword removes: the string literal `= 'null'` is an ordinary value and is validated like any other, so a boolean or numeric option rejects it and a text option stores it
- a text value is at most 4096 bytes and must not contain a line break or `*/`: `DESCRIBE` echoes every effective value back inside a `-- ...` provenance comment (and, for a described CDC log or paxos table, inside a `/* ... */` block), and a CQL string literal has no escape for either, so such a value would make the dump stop being replayable
- scope identifiers must refer to existing cluster, datacenter, rack, node, keyspace, and table targets; non-existing targets are rejected
- topology-target existence is checked against the authoritative topology metadata maintained by the topology subsystem; the schema tables store config overrides, not the source of truth for whether a target exists

### Introspection CQL Surface

Rather than adding a dedicated query surface for reading effective config, cluster config reuses `DESCRIBE` as the primary way to inspect table-oriented options: their effective values appear directly in `DESCRIBE KEYSPACE` and `DESCRIBE TABLE` output, alongside the other table properties.

The required behavior is:

- `DESCRIBE KEYSPACE` and `DESCRIBE TABLE` show effective values for inheritable table-oriented config, formatted as described in [Stored Overrides and Effective Values](#stored-overrides-and-effective-values): live properties for stored overrides, commented-out properties for inherited values, each with the provenance trailer
- `DESCRIBE SCHEMA` emits the cluster-scope overrides in **all** tiers, as a single synthetic row (`keyspace_name = null`, `type = 'cluster_config'`, `name = 'cluster'`) whose `create_statement` holds one `ALTER CLUSTER WITH <option> = <value>;` statement per stored option, one per line (cluster scope is portable operator state; emitting it only under INTERNALS would make the default dump silently lossy: live statements are stored-only, so nothing else in the dump carries the cluster scope). The plain tier leads with it, before any keyspace, and annotates each statement with the provenance trailer Under `WITH INTERNALS` an option registered with `schema_prerequisite` (only `object_storage_endpoints`, which `CREATE KEYSPACE` with storage options needs) is left out of that row and emitted in a row of type `schema_prerequisite` that leads the dump, so a restore cannot defer or skip it with the config rows.
- under `WITH INTERNALS`, `DESCRIBE SCHEMA` emits the keyspace and table overrides likewise as standalone rows rather than properties of the `CREATE` statements, one type per scope so that the `name` column holds a single identifier like for every other row type: `type = 'keyspace_config'`, `name = <ks>` resp. `type = 'table_config'`, `name = <table>`, with `keyspace_name = <ks>`, holding one bare `ALTER KEYSPACE`/`ALTER TABLE ... WITH <option> = <value>;` statement per stored option, one per line. An object that stores nothing gets no row. All these rows form one block after all `CREATE` statements, the cluster row first. Like the cluster row, they dump the stored `configs` map as is, including options this node's registry does not know: the backup tier reproduces stored state, and replaying an option the target does not support fails loudly rather than dropping the override. This lets a restore tool tell config apart from schema by the `type` column alone (to filter it, or to apply it only after the data is restored, so that e.g. `auto_repair_enabled` does not schedule repairs while data is loading) without parsing CQL. Under `WITH INTERNALS`, `DESCRIBE KEYSPACE` and `DESCRIBE TABLE` emit no config rows: they keep the stored overrides as bare properties of the `CREATE` statements
- the node-oriented introspection surfaces (`DESCRIBE DATACENTER`, `DESCRIBE RACK`, `DESCRIBE NODE`, a `config` column on `DESCRIBE CLUSTER`, and a topology block in `DESCRIBE SCHEMA WITH INTERNALS`) are planned as a follow-up; until then an option migrated from `db::config.cc` (such as `tablets_per_shard_goal`) has no `DESCRIBE` read-back surface beyond the cluster-scope `ALTER CLUSTER` lines of `DESCRIBE SCHEMA`, and its effective value on a node is read from `system.config`
- these read surfaces require no special privileges beyond login: the config tables live in `system_schema` and are readable by any user, so a dump never silently omits config state depending on who runs it

In the plain tier, the per-object `DESCRIBE`s and the schema-dump cluster block all follow the two-form rule from [Stored Overrides and Effective Values](#stored-overrides-and-effective-values): the live property is the write view, the commented-out property is the read view.

Restore semantics are additive, not reconciling: replaying a dump stores exactly the overrides it contains and never emits `= NULL` for unset options. How backup config data is restored beyond that is a backup/restore-tool policy decision; the commented-out properties and provenance trailers are informational and are not replayed by CQL, and pinning an inherited value is only ever the user's deliberate uncomment edit.

`DESCRIBE TABLE ks.tbl` can produce any of (statement elided):

```
... AND some_table_option = 300000  -- from table (table=300000, keyspace=432000, cluster=864000)
;

...
    -- AND some_table_option = 432000  -- from keyspace (table=NULL, keyspace=432000, cluster=864000)
;

...
    -- AND some_table_option = 864000  -- from cluster (table=NULL, keyspace=NULL, cluster=864000)
;
```

Only the first case stores an override at table scope, so only it carries a live property; the other two say what is in force, and that nothing is stored here, through the commented-out property alone.

`DESCRIBE KEYSPACE ks` describes the shorter `keyspace -> cluster` chain, so it omits the `table` entry:

```
... AND some_table_option = 432000  -- from keyspace (keyspace=432000, cluster=864000)
;

...
    -- AND some_table_option = 864000  -- from cluster (keyspace=NULL, cluster=864000)
;
```

## Implementation Details

### Option Registry

Core component: `db::cluster_config_registry`.

The registry is the source of truth for:

- key discovery
- a one-line description
- declared value type, derived from the type of the built-in default
- allowed scopes
- the cluster feature advertised for it, derived from its name
- validation of textual values before persistence

An option's allowed scopes must belong to a single resolution domain: a scope set may combine `CLUSTER` with the table-oriented scopes (`KEYSPACE`, `TABLE`) or with the node-oriented scopes (`DATACENTER`, `RACK`, `NODE`), but never mix the two. A mixed-domain set is a registration error, rejected when the registry is built, so every option resolves through exactly one of the two precedence chains with no ambiguity about which one wins.

### Feature Gating

Every node advertises a cluster feature per registered option, named `CLUSTER_CONFIG_<NAME>` after the option, and an option can be set or described only once that feature is enabled cluster-wide, that is, once every node knows the option. Nothing is declared on the entry for this and nothing is operator-set. `CLUSTER_CONFIG` is the base feature that creates the config tables and the CQL surface; every option requires it as well.

Because each option is gated on its own, an option can be backported by cherry-picking its entry and its consumer into a release that has the registry: the patched nodes advertise the name, the option is accepted once every node in the cluster does, and a node upgraded from that release advertises the same name, so it can always join. A feature once enabled on a cluster must stay supported, or a node without it cannot join, so the feature name of an option that is removed or renamed goes to the registry's retired list, which the feature service advertises forever.

The cost is one feature name per option, about fifty bytes, in gossip and in `system.topology`, sent once per peer per restart. If the number of options ever makes that matter, the names can move to a transport of their own without changing the registry or the CQL paths.

### Value Encoding And Type Validation

Config values are stored and transported as text, regardless of an option's declared type. The registry type is the single point of validation: before any mutation is generated, the textual value is validated against it (`text`, `integer`, `floating_point`, `boolean`), and an invalid value is rejected before any schema mutation.

An `integer` or `floating_point` option may also declare a `valid_range` of the matching kind (`integer_range`, `floating_point_range`) that must contain the option's default; a value outside it is rejected the same way. An `integer_range` has inclusive bounds. A `floating_point_range` is an `interval<double>` (`utils/interval.hh`), so each bound may be inclusive, exclusive or absent: `make({0}, {1})` is `[0, 1]`, `make({0, false}, {1})` is `(0, 1]` and `make_starting_with({0})` is any non-negative number. A `floating_point` option rejects `NaN` whether or not it declares a range. The infinities are ordinary values to a range: an option without one accepts them, and a ranged option accepts an infinity only when a bound is that infinity or is absent, so `make_starting_with({0})` admits `Infinity` while `make({0}, {DBL_MAX})` is unbounded but finite.

For an option whose value cannot be expressed as a registry type, the option may instead declare a per-option parser and validator.

### Storage Model

Cluster config uses one logical storage model across all scopes, even though the physical rows live in more than one schema table.

The logical rule is simple:

- every scope stores only overrides
- all option overrides for a single target are stored together in one `configs` map, keyed by option name
- removing a key from `configs` is the persisted form of `... WITH <name> = NULL`
- effective values are resolved later by the scope waterfall, not pre-materialized everywhere

Physically, each scope's `configs` map is stored in a different schema table:

- The `configs` map in `system_schema.scylla_keyspaces` stores keyspace overrides.
- The `configs` map in `system_schema.scylla_tables` stores table overrides.
- The `configs` map in `system_schema.scylla_clusters` stores cluster overrides.
- The `configs` map in `system_schema.scylla_datacenters` stores datacenter overrides.
- The `configs` map in `system_schema.scylla_racks` stores rack overrides.
- The `configs` map in `system_schema.scylla_nodes` stores node overrides.

For node-oriented scopes, each row identifies one scope target and stores a `configs` map of overrides for that target.

#### Schema

The table-oriented scopes reuse two existing schema tables, each gaining one new column. `configs` is a non-frozen `map<text, text>` in all six tables:

```cql
-- existing table; `configs` is the only column added by this feature
CREATE TABLE system_schema.scylla_keyspaces (
    keyspace_name text PRIMARY KEY,
    ...
    configs map<text, text>
);

-- existing table; `configs` is the only column added by this feature
CREATE TABLE system_schema.scylla_tables (
    keyspace_name text,
    table_name text,
    ...
    configs map<text, text>,
    PRIMARY KEY (keyspace_name, table_name)
);
```

The remaining four scopes — `CLUSTER` plus the three node-oriented scopes — get one new table each, keyed by the scope target:

```cql
CREATE TABLE system_schema.scylla_clusters (
    cluster_name text PRIMARY KEY,
    configs map<text, text>
);

CREATE TABLE system_schema.scylla_datacenters (
    dc_name text PRIMARY KEY,
    configs map<text, text>
);

CREATE TABLE system_schema.scylla_racks (
    dc_name text,
    rack_name text,
    configs map<text, text>,
    PRIMARY KEY (dc_name, rack_name)
);

CREATE TABLE system_schema.scylla_nodes (
    host_id uuid PRIMARY KEY,
    configs map<text, text>
);
```

### Schema Mutation Path

All config mutations go through schema mutation machinery, for every scope.

That implies:

- group0 serialization with other schema changes
- schema agreement behavior rather than a side metadata agreement path
- authoritative persistence for all scopes through the same schema-owned mutation path
- existing client-visible `SCHEMA_CHANGE` events for keyspace/table mutations, but no new node-oriented-scope protocol event shape in the minimum implementation
- schema version and digest participation for every config write, because every write uses this path

The schema-version, digest, and prepared-statement consequences of using this path are stated in [Schema-Backed Ownership](#schema-backed-ownership).

### Cluster Config Manager

Core component: `db::cluster_config_manager`.

Responsibilities:

- load stored overrides from schema-backed metadata for all scopes
- resolve effective values by scope precedence
- provide a readiness barrier for users that require authoritative cache contents
- invoke each option's registered callback whenever its effective value changes
- expose lookup helpers for resolving an option's effective value
- monitor topology changes and automatically drop overrides whose node-oriented target no longer exists

The manager has one load model over schema-owned metadata.

Authoritative-load rule:

- after group0 state and topology state are authoritative, load schema-backed cluster-config metadata for all scopes
- the first callback pass must complete before the manager opens its readiness barrier
- only after that load and first callback pass complete should the manager open its readiness barrier
- consumers that require authoritative config must wait on that barrier rather than reading partially initialized state during startup, join, or restart

### Orphaned Override Cleanup

Node-oriented overrides (`NODE`, `RACK`, `DATACENTER`) are addressed to a topology target. Topology-target existence is validated at write time, but a target can disappear later through node replacement or removal, or datacenter decommission, while overrides for it still exist.

The proposed manager behavior is to handle this automatically:

- it monitors topology changes
- when a node-oriented target ceases to exist, the manager drops the overrides addressed to that target
- the cleanup goes through the same schema-backed mutation path as any other config change, so it converges consistently across the cluster

Operators do not need to manually remove overrides for decommissioned targets, and resolution never has to account for overrides addressed to a non-existent target.

### Initial Cluster Config

The `initial_cluster_config_file` option of `db::config` gives a new cluster its first overrides. It names a file with `ALTER CLUSTER`, `ALTER DATACENTER` and `ALTER RACK` statements; `db::initial_cluster_config` parses them and checks each one against the registry. There is no option that takes the statements themselves: a file needs no quoting beyond CQL's own and is copied to every node as a unit. The user-facing rules are in `docs/cql/cluster-config.rst`.

How it is applied:

- every node that has no group0 yet loads and validates the file before it creates or joins group0; an invalid config fails the start of the node that creates the cluster, before any cluster state is written, and is logged as a warning by a node that joins, which would ignore it anyway; the recovery procedure, in which existing members also have no group0, does not load it
- the node that creates the cluster adds the override rows to the write that creates the cluster's initial state (`storage_service::raft_initialize_discovery_leader()`), with the same timestamp, so no cluster exists without them and a later `ALTER` always wins
- the same write records the settings under the `initial_cluster_config` key of `system.scylla_local`, one per line as `initial_cluster_config::fingerprint()` renders them; the key is part of the group0 snapshot
- a node that joins, a node that restarts and a node in the recovery procedure do not apply their own initial config; once the node is a member and has an initial config, it compares it with the recorded one and logs a warning if they differ or if the cluster has no record; the comparison is on the text of the record, so a version that changes the canonical form of an option's value reports a difference for an unchanged file
- `main` waits for a cluster config refresh after `join_cluster()`, so everything started after that point, the protocol servers in particular, sees the config the node created the cluster with or joined

Compatibility: the record is one more `system.scylla_local` row in the group0 snapshot. A node of a version without this feature applies it with the rest of the snapshot and never reads it, so a mixed-version cluster and a downgrade need no handling. A cluster created by a version without this feature has no record, so a node of it that sets the option logs the "no record" warning on every start until the options are removed.

A datacenter or rack named in the initial config does not have to exist, because the cluster has no nodes yet. [Orphaned Override Cleanup](#orphaned-override-cleanup) therefore has to tell a target that ceased to exist from one that has not joined yet. `ALTER NODE` is rejected because host IDs do not exist either.

All of the creating node's features are enabled by the creation write, so every option it knows is supported and no feature check is needed.

Known limit: if the creating node stops after the creation write but before it persists the group0 ID, the next start repeats the write with a newer timestamp. Like the rest of that write, the second attempt adds to the first; an override that was removed from the initial config in between stays stored, while the record describes the second config only.

### Resolution Precedence

`resolve_config()` resolves through the domain chains from [Scope Hierarchy](#scope-hierarchy) — `table -> keyspace -> cluster` for a table target, `node -> rack -> datacenter -> cluster` for a node target. Since each option's scopes are constrained to one domain at registration (see [Option Registry](#option-registry)), every key resolves through exactly one chain, with `cluster` as the shared last scope.

If no scope has a stored override, lookup returns absence and the caller falls back to the option's built-in or subsystem default.

### Live Config Application

A consuming subsystem reads an option's effective value in one of two ways:

- **poll**: read the value on demand through the manager lookup helpers — normally the typed accessors (`resolve_boolean_config`, `resolve_integer_config`, `resolve_floating_point_config`, `resolve_text_config`), which take the registry entry (looked up once with `cluster_config_registry::find`), resolve the chain and return the effective value in the option's native type, applying the registered default when no scope stores an override. `resolve_config` returns `std::optional<sstring>` instead, for callers that need to distinguish "no override stored" from a value (the per-scope `get_*_config` getters are private to the manager, so every consumer goes through the precedence chain). This fits options whose consumer only needs the current value when it acts, and needs no registration.
- **callback**: register a callback once, and the manager invokes it whenever the effective value changes. This fits options whose consumer must act the moment the value changes — for example to apply it to a running node without a restart.

The rest of this section describes the callback path.

A subsystem registers a callback for an option, keyed by config name, with the manager (`register_config_callback`). Registration returns a shard-local RAII handle; destroying the handle unregisters that callback on the shard where it was registered. Callbacks work for options in **either** resolution domain — node-oriented and table-oriented alike:

```cpp
config_callback_registration register_config_callback(
        sstring config_name,
        std::function<future<>(const cluster_config_registry::option&, const lookup_context&, std::optional<sstring>)> on_change);
```

When an option's value changes, the manager refreshes cached values on all shards, resolves it for each affected target, and invokes registered callbacks with the target context and the resolved value. Registration itself only installs/uninstalls the callback; initial application is performed by the normal refresh path. `std::nullopt` means no scope has an effective value, so the consumer should fall back to the option's registered default; passing the callback's value through the matching `cluster_config_registry::to_*` converter does that, and keeps the callback and poll paths agreeing on both the parse and the default. The `lookup_context` identifies which target each call applies to. How many targets a refresh touches depends on the option's domain:

- a **node-oriented** option has a single target, the local node, so the manager resolves once and calls `on_change(opt, node_ctx, value)`
- a **table-oriented** option targets a single table, so the manager resolves per affected table and calls `on_change(opt, table_ctx, value)` for each.

For a given registration, the manager invokes callbacks serially on the local shard and waits for the returned `future<>` before invoking that registration again. The manager never invokes a callback after its registration is destroyed. The callback must still be idempotent: the manager may re-emit the same effective value after registration, restart, or a coalesced refresh. The manager only resolves the value and fans the call out. The callback owns everything behavior-specific — where the value lands and what the restore-on-unset baseline is; the manager does not snapshot anything on the subsystem's behalf.

Destroying a registration while a refresh callback pass is in progress is safe: unregistration takes effect immediately for subsequent invocations and deferred cleanup guarantees iteration stability. This avoids stale callback pointers being invoked after subsystem teardown.

Destroying a registration, or calling `unregister()`, does not wait for an invocation that is suspended at that point: it keeps running. A consumer whose callback can suspend and uses state that is destroyed before the manager stops must await the registration's `stop()` first. `stop()` unregisters the callback and resolves once the invocation in flight, if any, has returned. It must not be awaited from inside the callback itself.

A native option registers a callback when its consumer must react to changes (see [Native Cluster Config Options](#native-cluster-config-options)).

Join and restart follow the same sequencing: receive authoritative topology/schema state first, refresh the manager from schema-backed metadata, then re-invoke the callbacks.

### Permissions and Authorization

Authorization is per option and per scope target, through the standard RBAC statements. Reads stay open: `DESCRIBE` and the config tables need no permission beyond login, so a dump never omits config state depending on who runs it.

#### Model

One permission, `CONFIGURE`, allows setting or removing (`= NULL`) an option. It is granted on the scope target itself, optionally narrowed to named options:

```cql
GRANT CONFIGURE ON ALL SCOPES TO config_admin;
GRANT CONFIGURE (auto_repair_enabled, auto_repair_threshold_in_seconds) ON ALL SCOPES TO repair_admin;
GRANT CONFIGURE (auto_repair_enabled) ON KEYSPACE tenant_a_ks TO tenant_a;
GRANT CONFIGURE ON DATACENTER dc1 TO dc1_ops;
```

The option is to a scope target what a column is to a table in an SQL column privilege (`GRANT UPDATE (col) ON t`).

Scope targets map to auth resources:

- `KEYSPACE` and `TABLE` targets are the existing data resources.
- `CLUSTER`, `DATACENTER`, `RACK` and `NODE` are a new resource kind, `cluster`, whose tree is the topology. Its root, the cluster, is above every scope of both chains and is written `ALL SCOPES` in `GRANT`, `REVOKE` and `LIST PERMISSIONS`: `CLUSTER` is an unreserved keyword that can name a table, so `ON cluster` already means that table, while `ALL` is reserved.

Each statement checks the resource it names. A grant on a resource covers that scope target and every narrower one, so the lookup walks the cluster config scope chain:

```
TABLE ks.t    ->  KEYSPACE ks   ->  ALL KEYSPACES  ->  CLUSTER
NODE host_id  ->  RACK dc rack  ->  DATACENTER dc  ->  CLUSTER
```

Setting option `o` at target `T` is allowed when the role holds `CONFIGURE`, for all options or for `o`, on any resource of `T`'s chain. `ALL KEYSPACES` covers every keyspace and table scope but not `ALTER CLUSTER`.

Reusing the data resources for the table-oriented targets is what makes the grants follow the object's lifecycle: `DROP KEYSPACE` and `DROP TABLE` already revoke everything granted on the resource, so a re-created object does not inherit a stale grant. It also makes both wildcards expressible: every option in a subtree (`CONFIGURE ON KEYSPACE ks`) and one option everywhere (`CONFIGURE (o) ON ALL SCOPES`). A tree keyed by option first, with the target below it, can express only the second, and needs its own cleanup for every option when a keyspace or a table is dropped.

#### Restricted And Owner-Settable Options

A registry entry declares `access`:

- `option_access::restricted` (the default): `CONFIGURE` is required at every scope. `ALTER` on the data resource is neither needed nor sufficient, so an operator role can manage an option on tenant tables without schema rights, and a table owner cannot override the operator's setting.
- `option_access::owner_settable`: at `KEYSPACE` and `TABLE` scope the statement's own data permission (`ALTER`) also suffices. This is where a legacy schema property lands when it migrates, so that its released semantics hold.

The default is the safe direction: changing an option from restricted to owner-settable only adds access, while the reverse takes access away from existing owners. All current options are restricted.

A statement that only sets config options needs no `ALTER`, but still goes through the rules that refuse an `ALTER` of system and internal keyspaces and tables (`client_state::check_alter_rules()`). A statement that also changes other properties needs `ALTER` for those, `CREATE TABLE ... WITH <option>` needs `CREATE` as before, and the statement fails as a whole if any check fails.

#### Rules

- `CONFIGURE` is not part of `GRANT ALL` (like the `*_SEARCH_INDEXING` permissions) and is left out of the automatic grant to the creator of a keyspace or a table. An existing `GRANT ALL ON KEYSPACE ks TO tenant` therefore does not hand out restricted options. `REVOKE ALL` revokes it, with the per-option grants on the resource, when the revoking role holds `CONFIGURE` for every option on the resource, directly or through its scope chain. A role that only has `AUTHORIZE`, such as the creator of a table, cannot take away what an operator was granted there.
- Superusers hold it everywhere. `AllowAllAuthorizer` and the maintenance socket authorizer hand it out, as they do every other permission. `AllowAllAuthorizer` does not hand it out on cluster resources, so with an authenticator that requires authentication `ALTER CLUSTER/DATACENTER/RACK/NODE` still require a superuser, as they did before this model; this includes a client whose login failed under `TransitionalAuthenticator`. With an authenticator that does not require authentication the permission check lets every client configure cluster resources. `TransitionalAuthorizer` hands it out on data resources only, next to `ALTER`.
- `GRANT` and `REVOKE` of `CONFIGURE` need `AUTHORIZE` on the resource or on a resource of its scope chain, and the role must itself hold what it grants. A table creator has `AUTHORIZE` on its table but holds no `CONFIGURE`, so it cannot grant itself anything.
- `REVOKE CONFIGURE ON <resource>` without an option list also revokes the per-option grants on that resource.
- `GRANT` validates that the resource exists (a datacenter, rack or node against the topology), that the option is registered, and that the option supports a scope at or below the resource. It does not depend on the option's own feature, so grants can be prepared during an upgrade. `REVOKE` checks none of these for a cluster resource or an option, so a grant can be removed after its datacenter, rack, node or option is gone. A datacenter, rack or node that is not in the topology is checked as the cluster, so the revoking role then needs `AUTHORIZE` and `CONFIGURE` on `ALL SCOPES`. For a node that left, the datacenter and rack in the resource name are taken from the role's grants that still name it.
- A host ID is stored in its canonical spelling, whatever case it was typed in.
- `LIST PERMISSIONS` shows a per-option grant as `CONFIGURE (option)` on the resource; a recursive listing on a data resource includes the cluster. `LIST CONFIGURE (option)` shows the grants that cover the option. `DESCRIBE SCHEMA WITH INTERNALS` emits the grants in replayable form, except those on a node: a host ID exists in one cluster only, and the node's config overrides are not in the dump either.
- A non-superuser role that replays a schema dump needs `CONFIGURE ON ALL SCOPES` besides its data permissions.

#### Implementation

- `auth::permission::CONFIGURE`, and `auth::resource_kind::cluster` with up to three parts: datacenter, rack, host ID. A node is named by its place in the topology (`cluster/<dc>/<rack>/<host_id>`), so its parents are its rack and its datacenter and nothing after the statement needs the topology. `GRANT ... ON NODE` and `ALTER NODE` look the node's datacenter and rack up once. Datacenter and rack names are free-form, so every character outside `[A-Za-z0-9_.-]` is percent-encoded in the stored name.
- A per-option grant is a grant of `CONFIGURE` on a sub-resource of the target: `auth::resource` carries an optional config option, stored as `config/<option>/<name of the resource>` (`config/auto_repair_enabled/data/ks`, `config/<option>/cluster/dc1`). No resource kind has the root `config`, so the name of an existing resource is never read as a sub-resource, whatever characters its parts contain. Parsing needs no registry lookup: the rows of a removed option stay listable and revocable.
- Because a grant is still a (role, resource) row with a permission set, the authorizer interface, `system.role_permissions`, the permissions cache and role inheritance are unchanged.
- `auth::config_scope_parent()` gives the next resource of the scope chain; it is `resource::parent()` plus the step from `ALL KEYSPACES` to `CLUSTER`. `service::client_state::check_has_config_permission()` walks it, looking at the resource and at its sub-resource for the option at each step: at most eight lookups in the permissions cache, on DDL only.
- The statements call it from `check_access()`, which runs before `validate()`. The check therefore uses the option names only and must not canonicalize values. The permissions cache has no size limit, so `ALTER CLUSTER/DATACENTER/RACK/NODE` does not look up a sub-resource for an unregistered option, and checks an unknown datacenter, rack or node against the cluster resource.
- `default_authorizer::revoke_all()` deletes by name prefix for a keyspace, a table, a datacenter, a rack and a node, and matches a per-option sub-resource by the name of the resource it belongs to.

#### Upgrade

`GRANT` and `REVOKE` of `CONFIGURE`, and of anything on a cluster resource, are rejected until the `CLUSTER_CONFIG_RBAC` feature is enabled: a node without it fails to read a row that names an unknown permission or resource. Releases before this model authorize `ALTER KEYSPACE` and `ALTER TABLE` with `ALTER` and the other scopes with superuser. Until the feature is enabled the statements keep those rules, so that every node of a cluster under upgrade answers the same way and no role loses access before it can be granted `CONFIGURE`. From the moment the feature is enabled `CONFIGURE` is required: a role that relied on `ALTER` to set an option on its own table needs a grant then.

#### Not Implemented Yet

Grants on a datacenter, a rack or a node are not revoked when the target leaves the topology. This belongs with [Orphaned Override Cleanup](#orphaned-override-cleanup), which has to remove the grants together with the overrides. Until then a grant on a removed node is inert, since a host ID is never reused, and a grant on a removed datacenter or rack applies again if one with the same name is added, as its stored overrides do. Such a grant can be revoked by hand. A grant on a node does not carry over to the node that replaces it.

## Tests

### Unit and Boost Tests

Primary areas common to all categories:

- scope caches and waterfall resolution
- schema-backed load/refresh behavior for all scopes
- registry validation and scope rejection
- schema-version/digest and prepared-statement-invalidation behavior across scopes

Main files:

- `test/boost/cluster_config_manager_test.cc` — registry, resolution, and manager behavior
- `test/boost/schema_change_test.cc` — schema-version/digest effects of config writes
- `test/boost/cql_query_test.cc` — `ALTER ... WITH ...` CQL surface, including the node-oriented path via a test-only injected option

### Cluster Tests

Primary areas common to all categories:

- end-to-end `ALTER ... WITH ...` behavior across scopes
- `= NULL` override removal across scopes
- joining-node behavior with pre-existing schema-backed config metadata

Main file:

- `test/cluster/test_cluster_config.py`

### Authorization Tests

- `test/boost/auth_resource_test.cc`: naming, parsing and encoding of the cluster resources and the per-option sub-resources, and the scope chain
- `test/boost/cluster_config_auth_test.cc`: grants on a datacenter, rack and node, and an owner-settable option, with test-only options
- `test/cluster/auth_cluster/test_cluster_config_permissions.py`: `AllowAllAuthorizer` with authentication, a failed login under `TransitionalAuthenticator`, `TransitionalAuthorizer`, revoking grants on departed topology targets, and a rolling upgrade (needs a binary without the permission next to the built one, `scylla.no.cluster.config.rbac`)
- `test/cqlpy/test_cluster_config_permissions.py`: the checks of each statement, per-option and all-option grants at every resource, delegation with `AUTHORIZE`, role inheritance, revocation on drop, `LIST` and `DESCRIBE` output

Each category section lists the additional, category-specific test areas.

## Native Cluster Config Options

This section is the implementation-oriented design and developer guide for **native cluster-config options**: keys that are designed for cluster config from the start and carry no legacy surface to preserve.

The shared model — scopes, storage, resolution, schema-backed ownership, the manager, callbacks, the CQL management surface, and tests — is defined in the shared foundation above. This section covers only what is specific to native cluster-config options.

### The Native-Option Model

A native cluster-config option is designed for cluster config from the start, rather than migrated from an existing schema property or an existing `db::config.cc` entry.

The model for native cluster-config options is:

- the registry defines the canonical option name, type, supported scopes, and the feature advertised for it
- the CQL surface uses the registry-defined name directly rather than preserving a legacy property spelling
- stored overrides use the same `configs`-based override model
- if you do not set the value at a scope, that scope keeps no override for it
- the effective value comes from the same normal scope resolution rules used for other cluster-config keys
- node behavior and `DESCRIBE` visibility are per-option policy decisions; a write's schema-version, digest, and prepared-statement consequences are uniform (see [Schema-Backed Ownership](#schema-backed-ownership))
- if the owning subsystem registers a callback, the manager invokes it with the resolved value whenever it changes; otherwise the option remains persisted metadata read on demand

In short, native options use the cluster-config model directly: they do not inherit legacy schema-property or `db::config.cc` rules, but they share the same stored-override and scope-resolution model. Use this category whenever a key is designed for cluster config from the start with no legacy surface to preserve.

#### Default Values

The registry owns a native option's name, type, supported scopes, advertised feature, and built-in default. The default is declared in the option's native type, as `default_value` on the registry entry:

```cpp
option{
    .name = "auto_repair_enabled",
    .description = "Enable automatic repair for tablet-based tables",
    .scopes = table_oriented_scopes,
    .default_value = false,
}
```

Declaring it there gives every option's default a single definition that consumers read instead of hard-coding their own literal, and makes a changed default visible in a diff between two releases. `default_value` is a `std::variant` with one alternative per `value_type`, and the option's type is the alternative the default holds, so there is no separate type declaration to keep in sync and the value a consumer reads with `std::get<T>` is always in the type `validate_value()` would have accepted for a stored override.

The default takes no part in the stored-override model: it is never written to a `configs` map and never participates in scope resolution. If no scope stores an override, `resolve_config` returns absence and the consumer falls back to the registered default. If a user explicitly stores the same value as that default, the override is still persisted in `configs`.

Consumers do not read `default_value` directly. They read an option through the registry's `to_boolean`/`to_integer`/`to_floating_point`/`to_text` converters — or, more usually, through the manager's typed accessors that wrap them (see [Live Config Application](#live-config-application)) — so that turning a resolved value or its absence into a usable value happens in exactly one place and no call site can substitute a default of its own. A stored value that fails to parse (only reachable through a corrupt or out-of-band write, since the CQL path validates before writing) is logged and treated as absent, so a bad row degrades to the default instead of failing the read.

Because defaults live in code rather than in persisted state, an option whose default changes between releases resolves differently on upgraded and not-yet-upgraded nodes for the duration of a rolling upgrade. The mechanism is the same as changing a `db/config.cc` default, but the consequence is wider: a `db::config` default is node-local, whereas a cluster-config option is meant to resolve to one value cluster-wide, so mid-upgrade two coordinators can act on different effective values for the same target. An operator who needs a stable value across an upgrade can store it explicitly first (`ALTER CLUSTER WITH <option> = <value>`), since a stored override is persisted and outranks any default.

### External Surfaces

The shared CQL management surface and common validation rules are defined in the shared foundation above.

A native option declares which scopes it supports in the registry, and the CQL surface uses the registry-defined name directly. `auto_repair_enabled` is registered for the table-oriented scopes (`CLUSTER`, `KEYSPACE`, `TABLE`), so it is set through the table-oriented forms, with `CLUSTER` as the shared fallback:

```cql
ALTER CLUSTER WITH auto_repair_enabled = true;
ALTER KEYSPACE ks WITH auto_repair_enabled = false;
ALTER TABLE ks.tbl WITH auto_repair_enabled = true;
```

`auto_repair_threshold_in_seconds` (integer seconds counted from the start of the last successful unfiltered repair, default `86400`, `0` disables time-based repair) is registered the same way and is set through the same forms.

So are the two options of the size-based trigger: `auto_repair_threshold_size_fraction` (floating point, from `0` to `1`, default `0.1`, `0` disables the size-based trigger) and `auto_repair_threshold_min_size_in_bytes` (integer, `0` or more, default `10485760`), which together repair a tablet once the average unrepaired size of its replicas reaches that fraction of their average SSTable size and at least that many bytes. Logstor data is not classified by repair, so it is in neither term and a table stored in logstor is repaired on the interval alone. The fraction is bounded by a floating-point `valid_range`. How the trigger gets its input and how it combines with the time-based one is described in [auto-repair-triggers.md](auto-repair-triggers.md).

#### Consumer: The Tablet Repair Scheduler

Both options are read on demand (the poll model) by the tablet load balancer when it builds a repair plan: once per table it resolves each option with `resolve_config` for the table's `lookup_context` and passes a stored value through the registry's `to_boolean`/`to_integer` converter. When no scope stores an override, the scheduler falls back to the node's `auto_repair_enabled_default` and `auto_repair_threshold_default_in_seconds` from `db/config.cc` rather than to the registered default, so clusters configured through `scylla.yaml` keep working and a stored override at any scope always wins over the yaml value. The yaml options are deprecated (a node that sets them warns at startup) and the fallback is temporary: once they are removed, the scheduler reads the options through the typed accessors and the registered default becomes the only default. They are not migrated through the registry because `value_status::Deprecated` in `db::config` means "accepted but ignored", which would drop the fallback in the same release.

#### Introspection Limits In The Proposed First Version

Read-back coverage depends on the option's scopes:

- a schema-scoped native option such as `auto_repair_enabled` is table-oriented: its effective value is rendered in `DESCRIBE KEYSPACE` and `DESCRIBE TABLE` (an inherited value as a commented-out property with the provenance trailer), so it has a defined read-back path from day one.
- the node-oriented introspection surfaces are planned as a follow-up (see [Introspection CQL Surface](#introspection-cql-surface)); a native option registered for the node-oriented scopes has no `DESCRIBE` read-back surface yet.

Both forms follow the rules in [Stored Overrides and Effective Values](#stored-overrides-and-effective-values). For `auto_repair_enabled`, whose chain is `table -> keyspace -> cluster`, `DESCRIBE TABLE ks.tbl` renders, for example:

```
... AND auto_repair_enabled = true  -- from table (table=true, keyspace=false, cluster=NULL)
;

...
    -- AND auto_repair_enabled = false  -- from keyspace (table=NULL, keyspace=false, cluster=true)
;

...
    -- AND auto_repair_enabled = true  -- from cluster (table=NULL, keyspace=NULL, cluster=true)
;
```

`DESCRIBE KEYSPACE ks` describes the shorter `keyspace -> cluster` chain and omits the `table` entry.

Until the node-oriented `DESCRIBE` surfaces exist, the stored overrides for node-oriented scopes are readable by querying the `system_schema.scylla_clusters`, `system_schema.scylla_datacenters`, `system_schema.scylla_racks`, and `system_schema.scylla_nodes` tables directly; effective values are readable in code through `resolve_config` and the typed `resolve_*_config` accessors (the per-scope `get_*_config` getters are private to the manager, see [Live Config Application](#live-config-application)).

### Implementation Details

The shared registry, storage model, manager, resolution precedence, and callback model are defined in the shared foundation above. The points below are specific to native options.

#### Callbacks For Native Options

A native option that needs to react to changes registers a callback with the manager — the same interface every option uses (see [Live Config Application](#live-config-application)):

```cpp
auto registration = mgr.local().register_config_callback(
        "auto_repair_enabled",
        [] (const cluster_config_registry::option& opt, const lookup_context& ctx, std::optional<sstring> value) -> future<> {
            // The registered default when no scope stores an override.
            bool enabled = cluster_config_registry::to_boolean(opt, value);
            /* apply enabled to ctx's table */
            co_return;
        });
```

`register_config_callback` registers on the calling shard only, and the manager invokes the callback only on that shard (see [Live Config Application](#live-config-application)). The returned registration handle must be kept alive for as long as the callback should remain registered; destroying it unregisters the callback. Register on a single shard to react once, or on every shard (`invoke_on_all`) for per-shard behavior. The callback mechanics are defined in [Live Config Application](#live-config-application).

#### Reading A Native Option

A native option is read either through a registered callback or by resolving it on demand. Both paths use the same `lookup_context` and resolution rules described in [Resolution Precedence](#resolution-precedence).


### Extending the Feature: Adding a Native Option

Use this path when the key is persisted in cluster config and consumed directly by a subsystem (it does not exist in `db/config.cc`).

1. Add the key to `db/cluster_config_registry.cc`.
2. Define which scopes it supports.
3. Nothing to declare for upgrades or backports: the feature service advertises `CLUSTER_CONFIG_<NAME>` for the entry, and the option is accepted once every node advertises it. If the option is later removed or renamed, move its old feature name to the retired list in the registry source (see [Feature Gating](#feature-gating)).
4. Decide whether its consumer reads the value on demand or needs a callback.
5. If it needs a callback, register one with the manager, keep the returned registration handle alive, and make the callback idempotent — `register_config_callback(name, on_change)` (see [Live Config Application](#live-config-application)).
6. Define clear parsing, defaulting, and restore-on-unset behavior for that consumer. For a period, interval or threshold option, `0` means disabled and a positive value is the period, as with the corresponding `db/config.cc` options; do not introduce a negative sentinel.
7. Add coverage for schema persistence, resolution, and any behavioral side effects.


### Tests

The shared test areas and main test files are listed in [Tests](#tests) above. Category-specific areas for native options:

- callback application and source-clearing behavior for native options with callbacks
- options without callbacks are persisted and resolved but cause no behavioral side effect
- registry validation and scope rejection for newly added native keys

The proposed v1 implementation should cover `auto_repair_enabled` in these areas: the table-oriented CQL surface and persistence in `test/boost/cql_query_test.cc`, and the schema-version/digest and prepared-statement behavior in `test/boost/schema_change_test.cc`.

## Options Migrated From `db::config.cc`

This section is the implementation-oriented design and developer guide for **options migrated from `db::config.cc`**: existing config-framework options that become manageable through cluster config, with multi-scope overrides and inheritance.

The shared model (scopes, storage, resolution, schema-backed ownership, the manager, callbacks, the CQL management surface, and tests) is defined in the shared foundation above. This section covers only what is specific to this category.

### The `db::config.cc` Migration Model

A migrated option keeps `db::config` as the home of its effective value. Cluster config stores overrides in front of it and applies the resolved value to `db::config` on the node, so every existing reader of the option (the subsystem that consumes it, the REST API, `system.config`) keeps reading `db::config` and sees the effective value without being rewired. These options are purely behavioral: they affect node behavior, not schema. They belong to the node-oriented domain, `node -> rack -> datacenter -> cluster`, because a `db::config` entry is per node and has no table dimension. An option whose value one node consumes on behalf of the whole cluster, such as a tablet load balancer setting read on the group0 leader, registers only the `CLUSTER` scope of that domain: a value that differs between nodes would depend on which node happens to be the leader.

The model is:

- the registry entry keeps the `db::config` entry's name, declares `option_kind::db_config`, and declares the option's type through `default_value` as every option does; for an integral entry narrower than `int64_t` it also declares a `valid_range` within the entry's type (at most `[0, UINT32_MAX]` for a `uint32_t`, narrower when the consumer needs it: `tablets_per_shard_goal` excludes 0), so `ALTER ... WITH` rejects values the entry could not hold or the consumer could not use
- stored overrides use the same `configs`-based override model and the same scope resolution as every other key
- when the option resolves to an effective value, `db::cluster_config_db_config_bridge` applies it to the `db::config` entry on every shard with config source `ClusterConfig`
- when the option no longer resolves to an effective value, the bridge restores the shard's pre-cluster value and source
- the fallback when no scope stores an override is the node's own `db::config` value (yaml, command line, or built-in default), not the registry's `default_value`. The registry default only declares the option's type, and the manager's typed `resolve_*_config` accessors report an internal error for a `db_config` option so that no consumer can substitute the registry default for the node's own value
- like every config write, a write to such an option bumps the schema version and digest, and like every node-oriented write it invalidates no prepared statements (see [Schema-Backed Ownership](#schema-backed-ownership))

Only a live-updateable `db::config` entry (`liveness::LiveUpdate`) can be migrated. The bridge checks this when it binds the entry and reports an internal error otherwise, so an accepted `ALTER ... WITH ...` always takes effect immediately on every node.

The yaml and command-line settings are not deprecated by the migration: they remain the per-node baseline that the override sits on top of and that `= NULL` returns to. A bootstrapping node runs on its baseline until it has received the cluster config; it also has no host ID yet that `ALTER NODE` could address.

### External Surfaces

A migrated option is exposed at the node-oriented scopes it registers, and never at the table-oriented ones. The first migrated option, `tablets_per_shard_goal`, registers `CLUSTER` only:

```sql
ALTER CLUSTER WITH tablets_per_shard_goal = 200;
ALTER CLUSTER WITH tablets_per_shard_goal = NULL;
```

An option that registers the full chain is also settable per datacenter, rack and node:

```sql
ALTER DATACENTER dc1 WITH <option> = <value>;
ALTER RACK dc1 rack1 WITH <option> = <value>;
ALTER NODE 00000000-0000-0000-0000-000000000001 WITH <option> = <value>;
```

Value validation is the registry's: the type check plus the option's `valid_range`. The bridge converts the stored text with the same registry converters, and checks at startup that the range fits the entry's native type, so a value that passes `ALTER` cannot fail to apply on a node.

On a node where an override is in effect, `system.config` shows the effective value with source `cluster_config`:

```sql
SELECT name, source, value FROM system.config WHERE name = 'tablets_per_shard_goal';
```

While an override is in effect, a node-local write of the same option through a REST setter or through `UPDATE system.config` is rejected with an error naming the `ALTER ... WITH` forms. The cluster-wide setting wins for as long as it is set; the node-local writers work again once the override is removed. A yaml reload while an override is in effect leaves the option alone, as it does today for a value set through the API, so the baseline is not refreshed from yaml: `= NULL` returns the node to the value it had when the override was first applied, and a yaml edit made in between applies on the next reload or restart.

### Implementation Details

#### Config Source And Restore-To-Baseline

`utils::config_file::config_source` gains a `ClusterConfig` value. `named_value::restore(value, source)` sets a value and its source unconditionally, which `operator()` cannot do for a baseline whose source is `None`. The enum order matters only to a yaml reload, which skips any value whose source ranks above `SettingsFile`, so `ClusterConfig` is placed above it. Otherwise the source is a provenance tag and the framework applies values last-writer-wins; the bridge enforces "cluster config wins while set, baseline wins once unset" by applying the override on set, restoring the snapshot on clear, and rejecting the node-local writers in between.

The baseline is per node, because yaml and command-line values differ per node. It is held per shard, because `db::config` holds its values per shard; the source, however, is one field shared by all shards, so only shard 0 records and restores it. The snapshot's lifecycle:

- on the first applied override for an entry, the bridge snapshots the entry's current value and source
- later overrides for the same entry and yaml reloads do not replace the snapshot
- when the entry no longer resolves to an override, the bridge restores the snapshot and drops it
- after a restart, `db::config` is initialized from yaml and the command line before the first cluster config refresh runs, so the snapshot is taken from the correct pre-cluster state on every boot

#### The Bridge

`db::cluster_config_db_config_bridge` (`db/cluster_config_db_config_bridge.{hh,cc}`) is a sharded service with one typed binding per migrated option on every shard. It is started after the cluster config manager and stopped before it, in `main()` and in the test environment. Each binding registers a callback with its shard's manager for its option (see [Live Config Application](#live-config-application)); the callback checks the delivered text with the registry's `validate_value()` and ignores a value this node rejects (during an upgrade or rollback the coordinator that accepted it may run a binary with other rules), converts the text to the entry's native type, applies it to the shard's value, or restores the shard's baseline, and logs what it did on shard 0. The callback is synchronous: a callback that suspended could resume after the binding is destroyed, since `stop()` only unregisters. A node-oriented option has the local node as its single callback target, so the callback runs once per change on each shard.

The bindings are an explicit list in the bridge constructor (`bind(cfg.tablets_per_shard_goal)`), one line per option, which keeps each binding typed with its entry's native type. The constructor cross-checks the list against the registry: every `option_kind::db_config` entry must be bound, and every bound entry must be registered as `db_config` with a matching type (and, for an integral entry, a `valid_range` within the entry's type, where an option without one accepts any `int64_t`) and be live-updateable. A mismatch is an internal error at startup.

An entry whose type is not a scalar needs a branch in the binding that converts the stored text to the entry's type. `object_storage_endpoints` is the first one: the registry declares it as text with a custom parser that accepts a JSON list of endpoints, and the binding decodes that list into the entry's `std::vector<object_storage_endpoint_param>`. An override replaces the node's list as a whole.

The value of a structured option is JSON text. The registry parses it strictly (`rjson`, so no YAML flow syntax, no key given twice, no member of the wrong JSON type) and stores its canonical form, the compact print of the parsed document, through the option's `custom_canonicalizer`. The size limit of a text value applies to the canonical text, and readers of the stored value can rely on that form.

`main()` runs one refresh before it loads the user keyspaces, in addition to the one after: a keyspace on object storage opens its sstables through an endpoint, and the endpoint list can be stored in cluster config only. The config tables are system tables, so the values they held at shutdown are available at that point.

A consumer that decides once at boot which entry to follow (for example an updater that picks one of two entries depending on which is set) does not see an override applied to the entry it did not pick. Such a consumer has to be changed to recompute from both entries on either change before its option is migrated.

### Tests

The shared test areas are listed in [Tests](#tests) above. Category-specific areas for `db::config.cc` options:

- an override is applied to `db::config` on every shard with source `ClusterConfig`
- the scopes the option does not register are rejected by `ALTER`
- a node-local API write is rejected while an override is in effect and works again once it is removed
- values outside the entry's range are rejected by `ALTER`
- a stored value the node rejects is ignored and the override in effect stays
- `= NULL` restores the pre-cluster value and source, and the baseline is captured once

Cluster tests: an override is reported by `system.config` on every node with source `cluster_config` while a node-local `UPDATE system.config` is refused, removing it returns each node to its own yaml value and source, a restarted node re-applies the override, and a node that joins after the override was set applies it.

The first migrated option, `tablets_per_shard_goal`, is covered in `test/boost/cluster_config_manager_test.cc` and `test/cluster/test_cluster_config.py`. `object_storage_endpoints` is covered in the same boost file and in `test/cluster/object_store/test_cluster_config_endpoints.py`. The node-oriented chain itself is covered by the test-only node-oriented option in the same boost file.

### Extending the Feature: Migrating a `db::config` Option

1. Confirm the `db::config` entry is live-updateable (`liveness::LiveUpdate`). A `MustRestart` entry cannot be migrated.
2. Add the registry entry in `db/cluster_config_registry.cc` with the entry's name, the scopes it supports (`node_oriented_scopes`, or `CLUSTER` only for a value one node consumes for the whole cluster), a `default_value` of the matching registry type, `.kind = option_kind::db_config`, and, for an integral entry narrower than `int64_t`, a `valid_range` that fits its native type. Nothing is declared for feature gating: the feature service advertises `CLUSTER_CONFIG_<NAME>` for the entry, as for a native option.
3. Add `bind(cfg.<entry>)` to the bridge constructor.
4. Check that every consumer of the entry follows it dynamically (through `observe()` or an `updateable_value`), not through a choice made once at boot.
5. Add boost coverage for apply, the scopes the option registers and rejects, the refused node-local write, validation and restore, and cluster coverage for the override as reported by `system.config` on every node, restore, restart and join.
