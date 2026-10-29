/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <optional>
#include <ranges>
#include <unordered_map>
#include <variant>
#include <vector>

#include <seastar/core/future.hh>
#include <seastar/core/shared_ptr.hh>
#include <seastar/core/sharded.hh>

#include "exceptions/coordinator_result.hh"
#include "keys/full_position.hh"
#include "locator/host_id.hh"
#include "mutation_query.hh"
#include "query/query-result.hh"
#include "service/reconciliation_limit_exponents.hh"
#include "utils/assert.hh"
#include "utils/small_vector.hh"

// Coordinator decisions which turn replica replies into a page for the client.
//
// A read has up to two kinds of rounds:
// - The first round sends a data request to one replica, or sometimes two,
//   and digest requests to the others. A digest is a hash of the page which
//   the replica would return. If the digests match, the data reply becomes
//   the page.
// - If the digests differ, reconciliation rounds follow. Each replica returns
//   a mutation page: its data together with its tombstones. The coordinator
//   merges the mutation pages and computes the page itself. A round can also
//   decide that the replies are not enough, and ask for another round.
//
// This code does not send requests, choose replicas, or handle errors and
// timeouts. storage_proxy does that and passes the successful replies here.
// Tests can therefore drive these decisions with chosen replies.

namespace service {

// The state of the first round of a read when enough replies arrived to
// satisfy the consistency level.
struct digest_read_result {
    // The first data reply.
    foreign_ptr<lw_shared_ptr<query::result>> result;
    // Whether the digests of the replies received until then match.
    bool digests_match;
    // Whether every reply received until then has a frontier. See
    // query::read_frontier.
    bool all_have_frontiers = false;
    // If they all have one, the earliest frontier stop, or nullopt if each of
    // them reached the end of its range.
    std::optional<full_position> min_stop;
};

// Collects the successful data and digest replies of the first round of a
// read, and reports when they reach the consistency level.
//
// Every reply counts toward the consistency level. storage_proxy handles
// errors and timeouts, and calls fail() when the request fails.
//
// Once the replies reach the consistency level, or the request fails, the
// collector ignores later replies and failures, like digest_read_resolver.
// So the decision of the page sees the replies which reached the
// consistency level.
class foreground_reply_collector {
    struct digest_and_last_pos {
        query::result_digest digest;
        std::optional<full_position> last_pos;
        std::optional<query::read_frontier> frontier;

        digest_and_last_pos(query::result_digest digest, std::optional<full_position> last_pos, std::optional<query::read_frontier> frontier)
            : digest(std::move(digest)), last_pos(std::move(last_pos)), frontier(std::move(frontier))
        { }
    };

    schema_ptr _schema;
    size_t _block_for;
    size_t _targets_count = 0;
    size_t _cl_responses = 0;
    promise<exceptions::coordinator_result<digest_read_result>> _cl_promise;
    bool _cl_reported = false;
    // Whether the replies reached the consistency level or the request failed.
    bool _stopped = false;
    foreign_ptr<lw_shared_ptr<query::result>> _data_result;
    utils::small_vector<digest_and_last_pos, 3> _digest_results;
    api::timestamp_type _last_modified = api::missing_timestamp;

    void got_response();
    // Fills in the frontiers of `r` from the replies received so far.
    void set_frontiers(digest_read_result& r) const;
public:
    // The consistency level requires `block_for` replies, including at least
    // one data reply.
    foreground_reply_collector(schema_ptr schema, size_t block_for);

    // Adds `count` targets to the number of replies to wait for.
    void add_wait_targets(size_t count);

    // Adds a successful reply.
    void add_data(foreign_ptr<lw_shared_ptr<query::result>> result);
    // `frontier` is the frontier of the digest reply, if the replica sent
    // one. See query::read_frontier.
    void add_digest(query::result_digest digest, api::timestamp_type last_modified, std::optional<full_position> last_pos,
            std::optional<query::read_frontier> frontier);

    // Drops the collected replies, and resolves has_cl() with `ex`. Does
    // nothing if has_cl() already resolved.
    void fail(exceptions::coordinator_exception_container ex);

    // Resolves when the replies reach the consistency level, or when the
    // request fails before that. The result holds the first data reply.
    //
    // The continuation runs after the reply which reached the consistency
    // level was added. The collector does not change after that, so this
    // object shows the same replies as the result.
    future<exceptions::coordinator_result<digest_read_result>> has_cl();

    // The number of replies which the collector holds.
    size_t response_count() const {
        return _digest_results.size();
    }
    // The number of replies up to the one which reached the consistency
    // level, or all replies if none did.
    size_t cl_responses() const {
        return _cl_responses;
    }
    size_t block_for() const {
        return _block_for;
    }
    // Whether the collector holds a data reply. The collector hands the first
    // data reply over to has_cl() when the consistency level is reached.
    bool has_data() const {
        return bool(_data_result);
    }
    // Whether has_cl() resolved with the replies.
    bool cl_reported() const {
        return _cl_reported;
    }
    api::timestamp_type last_modified() const {
        return _last_modified;
    }

    // Whether the digests of all replies received so far match.
    bool digests_match() const;
    // The earliest last position of all replies received so far. A reply's
    // last position is where its reader was when the page ended; see
    // replica::read_data_page(). A reply without one sorts first.
    const std::optional<full_position>& min_position() const;
};

// The functions of foreground_reply_collector on the path of every read are
// inline, so that storage_proxy can inline them.

inline foreground_reply_collector::foreground_reply_collector(schema_ptr schema, size_t block_for)
    : _schema(std::move(schema))
    , _block_for(block_for)
{}

inline void foreground_reply_collector::add_wait_targets(size_t count) {
    _targets_count += count;
}

inline void foreground_reply_collector::add_data(foreign_ptr<lw_shared_ptr<query::result>> result) {
    if (_stopped) {
        return;
    }
    // if only one target was queried digest_check() will be skipped so we can also skip digest calculation
    auto digest = _targets_count == 1 ? query::result_digest() : *result->digest();
    if (auto frontier = result->frontier()) {
        _digest_results.emplace_back(std::move(digest), std::nullopt, std::move(frontier));
    } else {
        _digest_results.emplace_back(std::move(digest), result->last_position(), std::nullopt);
    }
    _last_modified = std::max(_last_modified, result->last_modified());
    if (!_data_result) {
        _data_result = std::move(result);
    }
    got_response();
}

inline void foreground_reply_collector::add_digest(query::result_digest digest, api::timestamp_type last_modified,
        std::optional<full_position> last_pos, std::optional<query::read_frontier> frontier) {
    if (_stopped) {
        return;
    }
    _digest_results.emplace_back(std::move(digest), std::move(last_pos), std::move(frontier));
    _last_modified = std::max(_last_modified, last_modified);
    got_response();
}

inline void foreground_reply_collector::got_response() {
    if (!_cl_reported) {
        _cl_responses++;
        if (_cl_responses >= _block_for && _data_result) {
            _cl_reported = true;
            _stopped = true;
            digest_read_result r{std::move(_data_result), digests_match()};
            set_frontiers(r);
            _cl_promise.set_value(std::move(r));
        }
    }
}

inline future<exceptions::coordinator_result<digest_read_result>> foreground_reply_collector::has_cl() {
    return _cl_promise.get_future();
}

inline bool foreground_reply_collector::digests_match() const {
    SCYLLA_ASSERT(response_count());
    if (response_count() == 1) {
        return true;
    }
    auto it = std::ranges::begin(_digest_results);
    const auto& first_digest = it->digest;
    return std::ranges::all_of(std::ranges::subrange(++it, std::ranges::end(_digest_results)),
                               [&first_digest] (const digest_and_last_pos& digest) {
                                   return digest.digest == first_digest;
                               });
}

inline void foreground_reply_collector::set_frontiers(digest_read_result& r) const {
    const full_position* min = nullptr;
    for (const auto& reply : _digest_results) {
        if (!reply.frontier) {
            r.all_have_frontiers = false;
            return;
        }
        const auto& stop = reply.frontier->stop;
        if (stop && (!min || full_position::cmp(*_schema, *stop, *min) < 0)) {
            min = &*stop;
        }
    }
    r.all_have_frontiers = true;
    if (min) {
        r.min_stop = *min;
    }
}

// The data reply may be returned to the client.
struct accepted_digest_page {
    foreign_ptr<lw_shared_ptr<query::result>> result;
};

// The digests do not match; the coordinator must reconcile the replicas'
// mutations.
struct digest_page_mismatch {};

using digest_page_decision = std::variant<accepted_digest_page, digest_page_mismatch>;

// Decides what to do when the first round of a read reaches the consistency
// level.
//
// `cmd` is the command of the read. `cl_result` is the value of
// `replies.has_cl()`. The decision compares the digests which `cl_result`
// saw. `empty_replica_pages` and `read_frontiers` tell whether the cluster
// features of these names are enabled.
//
// When the digests match, the page ends where the earliest reply ended:
// - With `read_frontiers`, if every reply which `cl_result` saw has a
//   frontier, let E be the earliest frontier stop of these replies. Their
//   matching digests mean that the data reply has no row at or after E.
//   Replies which arrived later do not count, because their digests may
//   differ. If no reply stopped, the page is the
//   data reply, without a cursor. If E lies inside a partition, before the end of its
//   clustering rows, and the data reply ends with a static-only row of that
//   partition, a clustering row after E may cancel the static-only row. If
//   the command allows short reads and asks for partition keys, the page is
//   the data reply without that row, it is short, and its cursor is E.
//   Otherwise the decision is a mismatch. Otherwise, if the data reply reached its
//   row or partition limit, the page's cursor is E. Otherwise, if the
//   command allows short reads, the page is short and its cursor is E.
//   Otherwise the page may not end there, and the decision is a mismatch,
//   so that the coordinator reconciles.
//   A cursor before the static row becomes a cursor before the clustering
//   rows.
// - Otherwise, if `empty_replica_pages` is true, the decision lowers the
//   page's last position to replies.min_position(), the earliest one of
//   the replies. If a reply has no last position, the page loses its own.
//   Only a read without `read_frontiers` reaches this case. With it, the
//   command asks for frontiers, and a replica fails a read whose reply has
//   none, see check_reply_has_frontier() in storage_proxy.cc.
namespace detail {

// The parts of decide_digest_page() off the path of a read which reaches the
// end of its range.
digest_page_decision decide_digest_page_at_stop(const schema& s, const query::read_command& cmd,
        foreign_ptr<lw_shared_ptr<query::result>> result, const full_position& stop);
void lower_to_min_position(const schema& s, query::result& result, const foreground_reply_collector& replies);

} // namespace detail

// The part of decide_digest_page() for replies which all have a frontier and
// whose digests match. `min_stop` is the earliest frontier stop of the
// replies, or nullopt if each of them reached the end of its range.
inline digest_page_decision decide_digest_page_by_frontiers(const schema& s, const query::read_command& cmd,
        foreign_ptr<lw_shared_ptr<query::result>> result, const std::optional<full_position>& min_stop) {
    if (min_stop) {
        return detail::decide_digest_page_at_stop(s, cmd, std::move(result), *min_stop);
    }
    // The page reached the end of its range, so it needs no cursor.
    result->set_last_position(std::nullopt);
    return accepted_digest_page{std::move(result)};
}

inline digest_page_decision decide_digest_page(const schema& s, const query::read_command& cmd, digest_read_result cl_result,
        const foreground_reply_collector& replies, bool empty_replica_pages, bool read_frontiers) {
    if (!cl_result.digests_match) {
        return digest_page_mismatch{};
    }
    auto& result = cl_result.result;
    if (read_frontiers && cl_result.all_have_frontiers) {
        return decide_digest_page_by_frontiers(s, cmd, std::move(result), cl_result.min_stop);
    }
    if (empty_replica_pages && replies.response_count() > 1) {
        detail::lower_to_min_position(s, *result, replies);
    }
    return accepted_digest_page{std::move(result)};
}

// Collects the replies which the participants of the PREPARE phase of a
// paxos round return with their promises, and decides whether the round may
// use the data of a reply as the current values. See
// paxos::promise::data_or_digest and paxos_response_handler::prepare_ballot().
// One participant returns data, and the others digests. A participant whose
// read failed returns neither.
//
// The round may use the data only if every participant returned data or a
// digest, and the digests match. If the command asks for frontiers, see
// prepare_serial_read(), every reply must also have one, and the page ends
// at the earliest frontier stop, as in decide_digest_page(). The decision
// sees all the replies, so the earliest stop covers them all.
class prepare_reply_collector {
public:
    using data_or_digest = std::variant<foreign_ptr<lw_shared_ptr<query::result>>, query::result_digest>;
private:
    bool _digests_match = true;
    std::optional<query::result_digest> _digest;
    foreign_ptr<lw_shared_ptr<query::result>> _data;
    bool _all_have_frontiers = true;
    std::optional<full_position> _min_stop;
public:
    // Adds the reply of a participant: its data or digest, or nullopt if its
    // read failed, and its frontier, if it has one. Positions are in the
    // order of `s`, the schema of the read.
    void add(const schema& s, std::optional<data_or_digest> reply, std::optional<query::read_frontier> frontier);

    // The values which the participants agree on, or null if the round must
    // read them. Call once, after the last reply. `s` and `cmd` are the
    // schema and the command of the read.
    foreign_ptr<lw_shared_ptr<query::result>> take_values(const schema& s, const query::read_command& cmd);
};

using mutations_per_partition_key_map =
        std::unordered_map<partition_key, std::unordered_map<locator::host_id, std::optional<mutation>>, partition_key::hashing, partition_key::equality>;

// A mutation page returned by one replica in a reconciliation round.
struct mutation_page_reply {
    locator::host_id from;
    foreign_ptr<lw_shared_ptr<reconcilable_result>> result;
};

// A reconciled page which the coordinator may return to the client.
struct accepted_mutation_page {
    // The client-visible page. The original command limits it.
    query::result result;
    // For each partition and replica, the mutation which the replica lacks
    // compared to the merged replies, if any. The mutations use the table
    // schema, also for reversed queries.
    mutations_per_partition_key_map repair_diffs;
};

// The replies are not enough to build the page, and the coordinator must run
// another round.
struct mutation_page_retry {
    // The command for the next round. Its limits may be larger than the
    // limits of the original command.
    lw_shared_ptr<query::read_command> cmd;
};

using mutation_page_resolution = std::variant<accepted_mutation_page, mutation_page_retry>;

// Sets the options of the command which a reconciliation round sends to the
// replicas. `empty_replica_mutation_pages` tells whether the
// empty_replica_mutation_pages cluster feature is enabled. Its option lets a
// replica end a mutation page without a live row.
void prepare_mutation_read(query::read_command& cmd, bool empty_replica_mutation_pages);

// Reconciles the replies of all targets of one reconciliation round.
//
// `cmd` is the command sent to the replicas in this round. `original_cmd` is
// the client's command, which limits the returned page. In the first round,
// both have the same limits. For a logstor table, `cmd` is a copy which
// selects all columns, see make_reconcile_command() in storage_proxy.
//
// For reversed queries, `schema` is the reversed schema, and the replies are
// in native reversed format.
future<mutation_page_resolution> resolve_mutation_page(schema_ptr schema, const query::read_command& original_cmd,
        const query::read_command& cmd, std::vector<mutation_page_reply> replies);

// The largest useful exponent of a reconciliation's limits, see
// reconciliation_partition_row_limit() and reconciliation_row_limit(). With
// it, each limit saturates for every client limit of at least 1.
constexpr uint8_t max_reconciliation_limit_exponent = 64;

// The largest per-partition row limit of a reconciliation round. It is below
// query::partition_max_rows, which means no limit, and which a DISTINCT
// slice takes as a limit of 1.
constexpr uint64_t max_reconciliation_partition_row_limit = query::partition_max_rows - 1;

// The per-partition row limit which a reconciliation round sends to the
// replicas: the client's limit `limit` (see
// query::effective_partition_row_limit()) times 2 to the power `exponent`,
// saturated at max_reconciliation_partition_row_limit. Without a client's
// limit, the round has no limit either.
uint64_t reconciliation_partition_row_limit(uint64_t limit, uint8_t exponent);

// The row limit which a reconciliation round sends to the replicas: the
// client's limit `limit` times 2 to the power `exponent`, saturated at
// `cap`, but never below `limit`.
uint64_t reconciliation_row_limit(uint64_t limit, uint8_t exponent, uint64_t cap);

// Reconciles a page in rounds which follow the frontiers of the replies. Use
// it only if the read_frontiers cluster feature is enabled, so that every
// mutation reply has a frontier. See query::read_frontier.
//
// Each round reads a mutation page from every target. The reconciliation
// merges the replies and finds their common frontier E: the earliest stop of
// the replies, and in each partition the earliest point where a reply left
// the partition at the per-partition row limit. It keeps only the merged
// data before E, which every reply covers, and computes the repair
// mutations from that data. A partition which a reply left at the
// per-partition limit, but which holds fewer live rows than the limit after
// the merge, is incomplete, and E moves back to it.
//
// The reconciliation then converts the data of all rounds to the client's
// page, within the client's limits. A static-only row depends on the whole
// partition, so the conversion leaves out a partition which E cuts before
// the end of its clustering rows, if the partition has no live clustering
// row before E. The pager then continues the partition, see
// service::pager::paging_state::get_partition_row_pending(). The page ends:
// - where the conversion stopped, if the limits stopped it;
// - at the end of the range, if E is at the end;
// - short at E, if the command allows short reads.
// Otherwise another round reads from E, with the client's limits scaled as
// described below.
//
// The rounds send a per-partition row limit X to the replicas, which may be
// larger than the client's limit L: X = L * 2^k, see
// reconciliation_partition_row_limit(). A replica leaves a partition after X
// of its own live rows, but the merge can find those rows dead. Then E moves
// back to the replica's skip, and the other replicas read again what they
// read past it. With X = L, each such round or page would move E by only L
// rows. The conversion applies the client's limit, so X changes only how far
// the replicas read, never which rows the page returns. After each round, k
// changes:
// - if E is at an incomplete skip, k grows by 1, so that a partition whose
//   live rows on one replica are dead on another takes logarithmically many
//   rounds, not linearly many;
// - otherwise, if every partition with a skip before E produced in this round
//   at least twice the live rows which it still needed to reach L, k shrinks
//   by 1, but not below 0. The gap between the two rules keeps X from
//   alternating between two values;
// - otherwise, k stays.
// A round without a skip before E tells nothing about X, and k stays. The
// stop's partition, if it has no skip, also counts if it produced twice what
// it needed, because replicas count rows up to X toward the row limit.
//
// The row limit has the same problem, and the same solution with its own
// exponent j. A replica stops after R of its own live rows, where R is the
// client's row limit, and the merge can find those rows dead. So the rounds
// send R * 2^j, see reconciliation_row_limit(), but at most the cap which
// the caller gives, usually the page size. An unpaged read has no cap, so
// its rounds can ask for up to query::max_rows rows, within the memory
// limits of an unpaged read. The rows which the per-partition
// limit adds also count toward the replicas' row limit, so j also grows
// when they fill it. After each round, j changes:
// - if E is at the earliest stop, a reply which stopped there reached its
//   row limit, and the rows which this round adds to the page are fewer than
//   the page still needs, j grows by 1, unless the limit is at its cap;
// - otherwise, if this round adds at least twice the rows which the page
//   still needs, j shrinks by 1, but not below 0;
// - otherwise, if a reply which stopped at E reached its row limit, j stays.
// Otherwise the round tells nothing about the row limit, and j stays. The
// rows which a round adds count each partition up to L, like the conversion.
//
// The pager carries both exponents from page to page, see
// service::pager::paging_state::get_reconciliation_partition_row_limit_exponent()
// and get_reconciliation_row_limit_exponent().
//
// Every round moves E forward, because every replica reads at least one
// fragment after the start of its page.
//
// Each partition is converted once, when it becomes final: all partitions
// but the last one, because the next round starts in the last partition or
// after it. Only the last partition is converted again in each round, and
// it keeps only its live data between rounds. So the work of a round does
// not grow with the rounds before it.
class frontier_reconciliation {
    schema_ptr _schema;
    lw_shared_ptr<const query::read_command> _cmd;
    dht::partition_range _range;
    lw_shared_ptr<query::read_command> _round_cmd;
    dht::partition_range _round_range;
    // The common frontier of the previous round, where this round starts.
    std::optional<full_position> _round_start;
    // The exponents of the limits of the next round, and whether a round so
    // far told something about each.
    reconciliation_limit_exponents _exponents;
    bool _partition_row_limit_exponent_decided = false;
    bool _row_limit_exponent_decided = false;
    // The largest row limit of a round, see reconciliation_row_limit().
    uint64_t _row_limit_cap;
    // The reconciled data which is not converted yet, in ring order. It uses
    // the query schema. Between rounds, it holds at most the last partition.
    utils::chunked_vector<mutation> _reconciled;
    // The conversions of the final partitions, in ring order, and the rows
    // and partitions which they count toward the client's limits. They never
    // reach the limits, or the page would have ended.
    std::vector<foreign_ptr<lw_shared_ptr<query::result>>> _converted;
    uint64_t _converted_rows = 0;
    uint32_t _converted_partitions = 0;
    mutations_per_partition_key_map _diffs;

    // Converts the first `count` partitions of `_reconciled`, within the
    // limits which the kept conversions left. The result's frontier tells
    // where the limits stopped the conversion, if they did.
    future<query::result> convert(size_t count);
    // Adds a conversion to `_converted`, without its frontier.
    void keep(query::result result);
    // The page of all conversions so far, without a cursor.
    query::result converted_page();
    // Sets the limits of `_round_cmd` from the client's command and the
    // exponents.
    void set_round_limits();
public:
    // Reconciles the page of `range` which the client's command `cmd` asks
    // for. `cmd` must ask for frontiers, see
    // query::partition_slice::option::send_read_frontier. For reversed
    // queries, `schema` is the reversed schema, and the replies are in native
    // reversed format. The first round's limits have the exponents
    // `exponents`. No round's row limit exceeds `row_limit_cap`, unless the
    // client's row limit does, and then the rounds use the client's.
    frontier_reconciliation(schema_ptr schema, lw_shared_ptr<const query::read_command> cmd, dht::partition_range range,
            reconciliation_limit_exponents exponents = {}, uint64_t row_limit_cap = query::max_rows);

    // The command and the range which the next round sends to the replicas.
    // The command's options are set with prepare_mutation_read().
    const lw_shared_ptr<query::read_command>& round_command() const {
        return _round_cmd;
    }
    const dht::partition_range& round_range() const {
        return _round_range;
    }

    // Adds the replies of all targets of a round. Returns the page if the
    // replies of all rounds so far decide it. Otherwise returns nullopt, and
    // round_command() and round_range() describe the next round.
    future<std::optional<accepted_mutation_page>> add_round(std::vector<mutation_page_reply> replies);

    // The exponents of the limits which the rounds so far suggest for the
    // next round or page.
    suggested_reconciliation_limit_exponents suggested_limit_exponents() const {
        return {
            _partition_row_limit_exponent_decided ? std::optional(_exponents.partition_row_limit) : std::nullopt,
            _row_limit_exponent_decided ? std::optional(_exponents.row_limit) : std::nullopt,
        };
    }
};

} // namespace service
