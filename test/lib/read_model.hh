/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

#include <fmt/core.h>

#include "mutation/mutation.hh"
#include "utils/chunked_vector.hh"

// A model of writes and reads,
// for use as an oracle in paging and reconciliation tests.
//
// The model has one table:
//
//     CREATE TABLE cf (pk int, ck int, s int static, v1 int, v2 int, PRIMARY KEY (pk, ck))
//
// Some assumptions:
// - All writes have distinct timestamps.
// - Tombstones are never purged.
// - A clustering row exists when its row marker or one of its regular cells
//   is live. The selected columns do not matter.
// - The static row exists when its static cell is live.
// - Without a clustering restriction, a query over a partition which
//   has a live static row but no live clustering row returns one static-only row.
//   Its clustering key and regular columns are null.
//   The decision whether to emit a static-only row is made before filtering.
// - A read which asks for static content returns the static-only row with a
//   clustering restriction too: for a partition which has a live static row
//   but no live clustering row which the restriction selects.
// - A DISTINCT query returns one row for each partition which has a live static
//   row or a live clustering row.
// - A query of listed partitions (WHERE partition_key IN ...) returns them in the order of
//   their (undecorated) keys, as CQL sorts their type. A query of the whole ring returns
//   partitions in ring order, which is the order of their tokens. The rows
//   of each partition come in clustering order (possibly reversed).
// - The filter, the per-partition limit and the limit apply in this order.
//   Both limits count the rows which the filter accepts.
// - The partition limit counts the partitions which give at least one row.
// - A list of clustering keys (WHERE ck IN ...) is a clustering restriction.
//   Its rows come in clustering order, whatever the order of the list.
// - A restriction of the token (WHERE token(pk) > ...) keeps the partitions
//   whose tokens it accepts. It does not change their order.

namespace tests::read_model {

// The CQL statement which creates the modeled table `ks.cf`, with tombstone GC disabled.
std::string create_table_statement(std::string_view ks, std::string_view cf);

// The schema of the modeled table.
schema_ptr make_schema(std::string_view ks = "ks", std::string_view cf = "cf");

// Returns `pks` sorted in ring order.
std::vector<int32_t> ring_order(const schema& s, std::vector<int32_t> pks);

// The token of partition `pk`.
int64_t token_of(const schema& s, int32_t pk);

// The lifetime of a written value, relative to the query time.
enum class lifetime {
    // Written without a TTL.
    permanent,
    // Written with a TTL which expired before the query time.
    expired,
    // Written with a TTL which expires after the query time.
    expiring,
};

enum class regular_column { v1, v2 };

// A write of the static cell `s`. A value of nullopt writes a cell tombstone.
struct static_cell_write {
    int32_t pk;
    std::optional<int32_t> value;
    api::timestamp_type ts;
    lifetime life = lifetime::permanent;
};

// A write of a regular cell of row `ck`. A value of nullopt writes a cell
// tombstone.
struct regular_cell_write {
    int32_t pk;
    int32_t ck;
    regular_column column;
    std::optional<int32_t> value;
    api::timestamp_type ts;
    lifetime life = lifetime::permanent;
};

// A write of the row marker of row `ck`, like an INSERT.
struct row_marker_write {
    int32_t pk;
    int32_t ck;
    api::timestamp_type ts;
    lifetime life = lifetime::permanent;
};

struct row_deletion {
    int32_t pk;
    int32_t ck;
    api::timestamp_type ts;
};

// A bound of a clustering range.
struct bound {
    int32_t ck;
    bool inclusive;
};

// A deletion of the clustering rows between `start` and `end`. A bound of
// nullopt is unbounded.
struct range_deletion {
    int32_t pk;
    std::optional<bound> start;
    std::optional<bound> end;
    api::timestamp_type ts;
};

struct partition_deletion {
    int32_t pk;
    api::timestamp_type ts;
};

using operation = std::variant<static_cell_write, regular_cell_write, row_marker_write, row_deletion, range_deletion, partition_deletion>;

// The writes to the table. Their order does not matter.
using history = std::vector<operation>;

// Throws std::invalid_argument if `h` is not a valid history. Every write
// needs a timestamp, the timestamps must be distinct, cell tombstones cannot
// have a TTL, and range deletions cannot be empty.
void validate(const history& h);

// The mutations of `h`, one for each partition, in ring order. Values with a
// TTL expire relative to `query_time`. Throws if validate(h) throws.
utils::chunked_vector<mutation> to_mutations(schema_ptr s, const history& h, gc_clock::time_point query_time);

// Format `op` and `h` as C++ expressions.
// (This can be used to easily turn a failing random case into a non-random regression test).
std::string describe(const operation& op);
std::string describe(const history& h);

// How random_history_groups() correlates its writes. With the defaults, every
// write chooses its keys on its own, among 4 partitions and 5 clustering keys.
struct history_shape {
    // The writes use the partition keys 1 to `partitions`.
    int32_t partitions = 4;
    // The writes use the clustering keys 1 to `clustering_keys`.
    int32_t clustering_keys = 5;
    // A run is a write of a row which repeats over consecutive clustering
    // keys. This is the largest number of keys of a run. With 1, the history
    // has no runs.
    int32_t max_run = 1;
    // A partition run is a write which repeats over partitions which are
    // consecutive in ring order. This is the largest number of partitions of
    // a partition run. With 1, the history has no partition runs.
    int32_t max_partition_run = 1;
};

// A random shape. Three quarters of the shapes are narrow: 1 to 4 partitions
// and 5, 12 or 40 clustering keys, and half of them have runs, of up to 4 or
// 16 keys. The others are wide: 16 or 48 partitions and 2 or 5 clustering
// keys, with partition runs of up to 4 or 16 partitions, and sometimes runs
// of up to 4 keys.
history_shape random_shape();

// A random valid history, as groups of writes. Each group is one random
// write, a run, or a partition run. The writes of a run are equal except for
// their clustering keys, which are consecutive, and their timestamps, which
// are consecutive too. A run is a row marker write, a regular cell write or a
// row deletion. It gives a partition many rows, or many row tombstones in a
// row. The writes of a partition run are equal except for their partition
// keys, which are consecutive in ring order, and their timestamps. A
// partition run is a write of any kind. It gives a scan many partitions in a
// row which are alike: live, deleted, or with only a static row.
//
// The history has at most `max_writes` groups. Tests shouldn't make other
// assumptions about it.
std::vector<history> random_history_groups(size_t max_writes = 12, const history_shape& shape = {});

// The writes of random_history_groups(), in one history.
history random_history(size_t max_writes = 12, const history_shape& shape = {});

// A column which a query can filter on: a non-key column, or the partition
// key. A restriction on the partition key which is not part of the list of
// partitions requires filtering, except an equality.
enum class column { s, v1, v2, pk };

enum class comparison { eq, lt, gt };

// The restriction `col op value` of a query with filtering. A null value
// never satisfies it.
struct predicate {
    column col;
    comparison op;
    int32_t value;
};

// A bound of a token range.
struct token_bound {
    int64_t token;
    bool inclusive;
};

struct select_query {
    // The partitions to read: pk IN (...). nullopt reads the whole ring.
    std::optional<std::vector<int32_t>> partitions;
    // The restriction of the token of the partition key: token(pk) > ...
    // A bound of nullopt is unbounded. Only a query of the whole ring can
    // have one.
    std::optional<token_bound> token_start;
    std::optional<token_bound> token_end;
    // The restriction of the clustering key. Without either bound and without
    // `clustering_keys`, the query has no clustering restriction.
    std::optional<bound> ck_start;
    std::optional<bound> ck_end;
    // The clustering keys to read: ck IN (...). The read then has one
    // clustering range for each key. Excludes `ck_start` and `ck_end`.
    std::optional<std::vector<int32_t>> clustering_keys;
    // Reverses the clustering order. The order of partitions does not change.
    bool reversed = false;
    // SELECT DISTINCT: at most one row for each partition.
    bool distinct = false;
    // The selected non-key columns. The partition key and, except for
    // DISTINCT, the clustering key are always selected.
    bool select_s = true;
    bool select_v1 = true;
    bool select_v2 = true;
    // A conjunction of restrictions, which requires filtering.
    std::vector<predicate> filter;
    std::optional<uint64_t> limit;
    std::optional<uint64_t> per_partition_limit;
    // The partition limit of a read command. CQL has no equivalent.
    std::optional<uint64_t> partition_limit;
    // Whether the read asks for static content: the option
    // always_return_static_content of a read command. CQL has no equivalent.
    // The reads of the old values of a lightweight transaction and of a CDC
    // preimage set it. Like them, such a query must list its partitions, and
    // cannot filter nor be DISTINCT.
    bool static_content = false;
};

// Throws std::invalid_argument if the model does not support `q`.
//
// A DISTINCT query can only select the static column, filter on the
// partition key and have a limit. A query can have at most one restriction
// on the partition key, and only if it does not list its partitions. A query
// with a partition limit cannot filter, because a read command counts
// partitions before filtering. A list of partitions or of clustering keys
// cannot be empty, and its keys must be distinct. The clustering range and
// the token range cannot be empty, and the limits must be positive. A query
// with a list of clustering keys cannot have a clustering range. A query with
// a token restriction cannot list its partitions, nor restrict the partition
// key.
void validate(const select_query& q);

// The CQL statement of `q` on table `ks.cf`, without paging options.
//
// Throws std::invalid_argument if validate(q) throws, or if CQL cannot
// express `q`. CQL cannot express a partition limit, nor a read which asks
// for static content. It also cannot express a reversed query of more than
// one partition, because CQL orders the rows of several partitions by their
// clustering key.
std::string to_cql(const select_query& q, std::string_view ks, std::string_view cf);

// A random query which CQL can express. Its keys cover the keys which
// random_history() uses with `shape`, and a little more. The bounds of its
// token restriction are tokens of these keys.
select_query random_query(const history_shape& shape = {});

// A row of a query's answer.
struct answer_row {
    int32_t pk;
    // nullopt for a static-only row and for a row of a DISTINCT query.
    std::optional<int32_t> ck;
    // The values of the selected columns. nullopt for a null value and for a
    // column which the query does not select.
    std::optional<int32_t> s;
    std::optional<int32_t> v1;
    std::optional<int32_t> v2;

    bool operator==(const answer_row&) const = default;
};

// The complete answer of `q` over `h`, in the order which the rules above
// describe. `s` must be a schema of the model's table. Throws if validate(h)
// or validate(q) throws.
std::vector<answer_row> evaluate(const schema& s, const history& h, const select_query& q);

} // namespace tests::read_model

template <>
struct fmt::formatter<tests::read_model::answer_row> : fmt::formatter<string_view> {
    auto format(const tests::read_model::answer_row& r, fmt::format_context& ctx) const -> decltype(ctx.out());
};

// Formats a query as C++ code, which a test can use to replay it.
template <>
struct fmt::formatter<tests::read_model::select_query> : fmt::formatter<string_view> {
    auto format(const tests::read_model::select_query& q, fmt::format_context& ctx) const -> decltype(ctx.out());
};
