/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <bitset>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <fmt/core.h>

#include "service/pager/paging_state.hh"
#include "service/reconciliation_limit_exponents.hh"
#include "test/lib/read_model.hh"

class cql_test_env;

// Runs queries of the read model's table through the production read path,
// with simulated replicas which hold different parts of a history. A history
// is a sequence of writes. Tests compare the pages with the complete answer of
// read_model::evaluate().
//
// Terms:
// - The consistency level decides which replica replies the coordinator
//   needs before it can answer.
// - A digest is a hash of a replica's result. In the first round of a read,
//   some replicas get a data request and the others get a digest request. If
//   all digests match, the coordinator returns the data reply.
// - Reconciliation is what the coordinator does when the digests differ. It
//   reads mutations from the replicas, merges them into a page, and computes
//   a repair mutation for each replica which lacks some of the merged data.
//   It may need several rounds.
// - The cursor of a result is query::result::last_position(): the position of
//   the last fragment which the replica's reader consumed. The reader may
//   consume fragments which the result omits, such as tombstones, so the
//   cursor can lie after the last row of the result.
// - The schedule is the set of random choices of the coordinator. See
//   read_options::schedule_seed.
//
// The CQL layer is the production one. The harness prepares the statement of
// read_model::to_cql() and executes it with
// select_statement::execute_with_query_function(). The statement builds the
// read command, the pager and the result. The harness passes the serialized
// paging state from one page to the next, like a client.
//
// CQL cannot ask for static content, see select_query::static_content. For a
// query which does, the harness prepares the statement of the query without
// it, and the query function sets the option always_return_static_content on
// the read command, as the caller of storage_proxy does in production. Such
// a query must be unpaged, like the reads which ask for static content in
// production. The pager cannot page it: every page of a partition would
// return the static content again.
//
// The query function plays the coordinator. For each partition range, it
// runs the production decisions of service/read_page_resolution.hh:
// foreground_reply_collector and decide_digest_page() in the first round,
// and frontier_reconciliation in the reconciliation rounds, or
// prepare_mutation_read() and resolve_mutation_page() without
// read_frontiers. It merges the results of several ranges with
// query::result_merger, like storage_proxy::query_singular() and
// storage_proxy::query_partition_key_range(). The glue of storage_proxy
// around these decisions is production code too: prepare_non_serial_read()
// prepares the command, and make_non_serial_read_result() makes the result
// for the pager. A serial read runs paxos rounds with read_cas_values() and
// serial_read_request, like storage_proxy::cas() and
// storage_proxy::do_query_with_paxos().
//
// Each replica holds the mutations of its part of the history. It reads its
// pages with the production page driver, replica::read_data_page() and
// replica::read_mutation_page(), without tombstone GC.
//
// Compared with storage_proxy, the harness:
// - reads every range from all replicas, or with partial_contact from some
//   of them. The consistency level requires the replies of all replicas
//   except the extra ones, or with rotating_replicas of as many replicas;
// - has no topology. It splits scans at the vnode boundaries of the schedule,
//   and all replicas own all ranges;
// - delivers the replies of a read only after all contacted replicas read
//   their pages;
// - sends the data and mutation replies of the replicas other than the
//   coordinator's own through the IDL, like the replies of the read verbs. A
//   digest reply carries only what the digest verb carries;
// - reads every page of a replica on one shard, with read_data_page() or
//   read_mutation_page(). It does not run the code of a node with several
//   shards: replica::query_data_on_all_shards(),
//   replica::query_mutations_on_all_shards(), and their shard queriers.
//   database_table runs them;
// - reads with fresh readers, or keeps queriers in a querier cache for each
//   replica, with random evictions;
// - checks the frontier of every data, digest and mutation reply, see
//   query::read_frontier. A reply has one only if its command asks for one.
//   A new querier which reads only the replica's contents that the frontier
//   covers, without the row and partition limits, must return the same
//   page. The covered contents of a mutation reply end at its skips; a data
//   reply has none, so its read keeps the per-partition limit. The frontier
//   of a short reply must be a stop, and the stop must be
//   after the start of the page;
// - checks that no data or mutation reply has more live rows in a partition
//   than the per-partition limit of its command. A DISTINCT command which
//   does not ask for a frontier takes one row of each partition, whatever
//   its per-partition limit, like on the replicas which preceded
//   read_frontiers;
// - fails a reconciliation when a round repeats an earlier round: the
//   limits, with each limit clamped to the history's bounds, and for
//   frontier_reconciliation also the range and the slice. storage_proxy
//   would retry until the read times out;
// - reports an internal error of the production code as a failed page,
//   instead of aborting. See outcome::allowed_error for the one it allows;
// - checks that no repair mutation adds data which no replica has, and
//   applies the repair mutations to the replicas iff apply_repairs is set;
// - ignores the preferred replicas and the read repair decision of the paging
//   state.

namespace tests::paged_read {

// The largest number of replicas which a case can have.
inline constexpr size_t max_replicas = 32;

// A set of replicas. Bit i stands for replica i.
using replica_set = std::bitset<max_replicas>;

// A write of a history, and the replicas which hold it.
struct placed_operation {
    read_model::operation op;
    replica_set replicas;
};

using placed_history = std::vector<placed_operation>;

// The writes of `h`, on whichever replicas.
read_model::history complete_history(const placed_history& h);

// Places every write of `h` on the replicas in `replicas`.
placed_history on_replicas(const read_model::history& h, replica_set replicas);

// `h` as C++ code, which a test can use to replay it.
std::string describe(const placed_history& h);

struct read_options {
    // The total number of replicas, including extra replicas (see below).
    // The harness considers the consistency level reached when all replicas
    // which are not extra have replied, and some replica has sent data. It
    // makes the reply collector wait for as many replies as that takes. Every
    // write must be on at least one replica which is not extra. So every read
    // sees every write, and must return the answer of the whole history.
    size_t replica_count = 2;
    // The number of extra replicas. They let a write be on a minority of the
    // replicas, while every read must still see it. The reply of an extra
    // replica may arrive before the consistency level is reached. It then
    // takes part in the comparison of digests, and may supply the data reply.
    // In the replica bitset, extra replicas are the ones with the highest bits.
    size_t extra_replicas = 0;
    // The page size of the CQL query, in rows. A query with a page size of 0
    // is unpaged.
    int32_t page_size = 100;
    // The page size in bytes, which the coordinator puts into each read
    // command instead of the configured one. It limits reads which allow
    // short reads. nullopt keeps the configured size.
    std::optional<uint64_t> page_size_in_bytes;
    // The tombstone limit of each read command, instead of the configured
    // one. nullopt keeps the configured limit. Like storage_proxy, the
    // coordinator limits tombstones only when empty_replica_pages is enabled.
    std::optional<uint64_t> tombstone_limit;
    // Whether the cluster features empty_replica_pages and
    // empty_replica_mutation_pages are enabled. A cluster which enables the
    // second one also enables the first one, because its nodes are newer.
    bool empty_replica_pages = true;
    bool empty_replica_mutation_pages = true;
    // Whether the cluster feature native_reverse_queries is enabled. A
    // cluster which enables it also enables empty_replica_mutation_pages.
    // Without it, the coordinator sends reversed reads to the replicas other
    // than its own in the legacy reversed format, and the replicas convert
    // them back, like storage_proxy::handle_read().
    bool native_reverse_queries = true;
    // Whether the cluster feature read_frontiers is enabled. A cluster which
    // enables it also enables native_reverse_queries. With it, the replicas
    // compute digests which cover what proves that each row is live, like
    // storage_proxy's digest_algorithm(), and the coordinator asks the
    // replicas for frontiers and decides pages by them, see
    // service::frontier_reconciliation. Without it, replicas which disagree
    // about a row can have matching digests.
    bool read_frontiers = true;
    // Whether the coordinator runs a version older than read_frontiers, not
    // only a version which has the feature disabled. Such a coordinator's
    // filtering pager also sets the per-partition limit of a DISTINCT
    // command, to the page size. The replicas of its version ignored that
    // limit, and took one row of each partition. The coordinator sends such
    // commands, and the harness checks that each replica still takes one row
    // of each partition. Requires read_frontiers to be disabled.
    bool old_coordinator = false;
    // Whether the query reads at the SERIAL consistency level, like
    // storage_proxy::do_query_with_paxos(). Requires a query of one partition.
    // The statement still runs at ALL, because select_statement would
    // bounce a SERIAL read to the shard which owns the partition, and the
    // harness runs on one shard. Only select_statement's choice of the
    // shard differs.
    //
    // Each paxos round reads the current values. The replicas which count
    // toward the consistency level take part in it, like with LOCAL_SERIAL.
    // In the PREPARE phase, one of them returns data, the coordinator's own
    // replica if it takes part, and the others return digests, all with the
    // command of the whole read. If all of them reply and their digests
    // match, the round uses the data. With read_frontiers, the replies also
    // carry frontiers, and the data ends at the earliest one, see
    // service::prepare_reply_collector. If the round cannot use the data, it
    // reads with a non-serial read. The schedule chooses which replicas fail their PREPARE read, and
    // whether a round loses to a contending round and starts over.
    bool serial = false;
    // Whether each replica keeps its queriers between pages in a querier
    // cache, like replica::database. Otherwise the replicas read every page
    // with new queriers.
    bool querier_cache = false;
    // Whether the coordinator applies the repair mutations of each accepted
    // reconciled page to the replicas before it reads further. Otherwise it
    // only checks them. A case cannot both apply repairs and keep queriers,
    // because a cached querier keeps reading the contents from before the
    // repair.
    bool apply_repairs = false;
    // The exponents of the reconciliations' limits which the client puts
    // into the first paging state that it sends back, instead of the
    // coordinator's, like a client which forges its paging state. See
    // service::pager::paging_state::get_reconciliation_row_limit_exponent().
    // nullopt sends the paging state as it is.
    std::optional<service::reconciliation_limit_exponents> forged_limit_exponents;
    // Seeds the schedule, which is the set of random choices of the
    // coordinator. For the whole query, the seed chooses:
    // - up to 4 vnode boundaries at which a scan splits;
    // - whether each round of a scan merges its contiguous ranges, as with
    //   vnodes, or reads them apart, as with tablets;
    // - the replica which the coordinator runs on, if any.
    // Before each read which the statement makes, each replica with a
    // querier cache may evict one or all of its cached queriers. In each
    // read of a range, the seed chooses:
    // - the replicas which get a data request: one which counts toward the
    //   consistency level, and sometimes another one;
    // - the order in which the replies arrive;
    // - how many replies arrive after the consistency level is reached, but
    //   before the continuation which decides the page runs. The reply
    //   collector ignores them;
    // - whether the reconciliation reads from all replicas, from the
    //   replicas which replied before the decision, or from the replicas
    //   which count toward the consistency level;
    // - the order of the mutation replies in each reconciliation round.
    // In each paxos round of a serial read, the seed chooses the replica
    // which returns data in the PREPARE phase if the coordinator's own
    // replica does not take part, which replicas fail their PREPARE read,
    // and whether the round loses to a contending round.
    // nullopt makes the canonical choices: scans do not split, the
    // coordinator runs on replica 0, no replica evicts queriers, replica 0
    // gets the only data request, all replies arrive in replica order before
    // the decision, the reconciliation reads from all replicas, and the
    // first paxos round succeeds without failed PREPARE reads.
    std::optional<uint32_t> schedule_seed;
    // The options below draw their choices from the schedule too, each from
    // its own random sequence, so that they do not change the choices above.
    // Without a schedule seed, they change nothing.
    //
    // Whether a read can fail its page, like a request which times out. The
    // client then retries the page with the paging state which it sent, like
    // a driver. At most two attempts of a page fail. A read can fail:
    // - before the consistency level is reached;
    // - in a reconciliation round;
    // - in the PREPARE phase of a paxos round.
    // Some of the replicas read their pages before the failure, and save
    // their queriers if they keep them. So the retry finds queriers which
    // are ahead of its paging state.
    bool client_retries = false;
    // Whether each read chooses anew the replicas which count toward the
    // consistency level, like a coordinator which reads from any quorum.
    // Every set of that many replicas must then hold every write: a write
    // must be on more replicas than the extra ones. Otherwise the replicas
    // which count toward the consistency level are the first ones in every
    // read.
    bool rotating_replicas = false;
    // Whether a read can leave out replicas which do not count toward the
    // consistency level, like a coordinator which contacts only some
    // replicas. Such a replica does not read, and keeps the queriers of its
    // earlier pages. Otherwise every read contacts all replicas.
    bool partial_contact = false;
    // Whether each read of the statement has another coordinator: other
    // vnode boundaries, another choice of merging ranges, and another replica
    // which the coordinator runs on. This is like a client which sends each
    // page to another node, during a change of the topology. Otherwise the
    // seed makes these choices once for the whole query.
    bool changing_coordinator = false;
    // The page from which the cluster enables every feature, and the
    // coordinator is a current one. The pages before it run with the
    // features of the options above, so this is like an upgrade which ends
    // during the query. Requires read_frontiers to be disabled. The run has
    // contract::upgrade.
    std::optional<size_t> upgrade_at_page;
};

// A query over a history, with the options of its run.
struct read_case {
    placed_history history;
    read_model::select_query query;
    read_options options;
};

// `c` as C++ code, which a test can use to replay it.
std::string describe(const read_case& c);

struct page {
    std::vector<read_model::answer_row> rows;
    // The paging state which the page gives to the client. nullptr when the
    // query is exhausted.
    lw_shared_ptr<const service::pager::paging_state> state;
    // What the coordinator did: the read commands, the replies and the
    // decisions.
    std::vector<std::string> trace;
};

struct outcome {
    std::vector<page> pages;
    // The rows of all pages, in order.
    std::vector<read_model::answer_row> rows;
    // Why the client stopped before the query was exhausted: a paging state
    // which repeats an earlier one, too many pages, or a failed page. A page
    // fails also when the statement makes too many reads for it. A failed
    // attempt which the client retries is not an error, see
    // read_options::client_retries.
    std::optional<std::string> error;
    // Whether `error` is an internal error of the production code.
    bool internal_error = false;
    // A failed page which the case's configuration allows, instead of
    // `error`. Without read_frontiers, and before upgrade_at_page, the
    // coordinator can return a short
    // page which has neither a partition nor a cursor. The pager then fails
    // the page with an internal error of
    // query::result_view::calculate_last_position(). The client gets an
    // error instead of wrong rows, so the harness allows it.
    std::optional<std::string> allowed_error;
    // The number of repair mutations which the coordinator planned.
    size_t repair_mutations = 0;
    // The number of failed attempts of pages which the client retried. See
    // read_options::client_retries.
    size_t retried_pages = 0;
    // With read_options::upgrade_at_page, the first page which the upgraded
    // cluster read, if the run reached it, and the paging state which the
    // client sent with that page. The state is null if that page is the
    // first one.
    std::optional<size_t> upgraded_page;
    lw_shared_ptr<const service::pager::paging_state> upgrade_state;
    // With read_options::querier_cache, the number of reads which looked up
    // a cached querier, and the number of them which found one and reused
    // it. A replica looks one up for every read of a page after the first.
    size_t querier_lookups = 0;
    size_t reused_queriers = 0;
    // The properties which the coordinator's reads violated: a repair
    // mutation adds data which no replica has, the result of a range
    // exceeds the limits of its command, a reply has more rows of a partition
    // than its command allows, a page which a replica read with a
    // cached querier differs from the page which a fresh querier would read,
    // a reply's frontier is wrong, or a reconciliation round asks for more
    // rows than the page may return. Each property appears once.
    std::vector<std::string> coordinator_violations;
};

// What a run must satisfy.
enum class contract {
    // The run returns the complete answer.
    full,
    // Without read_frontiers, the coordinator runs the pre-READ_FRONTIERS
    // code, whose defects stay: it may lose or invent rows, and its retries
    // may not end. The run must still avoid internal errors other than
    // outcome::allowed_error, and the properties of
    // outcome::coordinator_violations, which check the replicas and the
    // repairs.
    no_internal_error,
    // With read_options::upgrade_at_page, the pages before the upgrade run
    // the pre-READ_FRONTIERS code, under the no_internal_error contract.
    // The pages from the upgrade on run the current code, which must
    // continue the query from the paging state which the old code left,
    // under the full contract. Their rows must equal the answer resumed at
    // that state, see resumed_answer().
    upgrade,
};

// The contract of a run with `opts`: full with read_frontiers, upgrade
// with upgrade_at_page, and no_internal_error otherwise.
contract contract_of(const read_options& opts);

// The answer of `q` over `h` which a query resumed at the paging state
// `state` returns, like query_pager: the rows after the state's cursor, at
// most get_remaining() of them. The page continues the cursor's partition
// only if the cursor lies in its clustering rows, and either the rows have
// clustering keys or the partition's row is pending. It then returns the
// partition's rows after the cursor, and its static-only or DISTINCT row only
// if that row is pending. It returns at most the per-partition limit of rows
// of a partition, less get_rows_fetched_for_last_partition() in the cursor's
// partition. A null state resumes nothing, so the answer is the complete one.
// `s` must be a schema of the model's table.
std::vector<read_model::answer_row> resumed_answer(const schema& s, const read_model::history& h, read_model::select_query q,
        const service::pager::paging_state* state);

// The rows which check() compares a run of `c` with, under the contract of
// its options: for contract::upgrade, the answer resumed at
// outcome::upgrade_state of `o`, and otherwise the complete answer. `s` must
// be a schema of the model's table.
std::vector<read_model::answer_row> expected_answer(const schema& s, const read_case& c, const outcome& o);

// The properties which `o` violates, compared with the rows `expected`, see
// expected_answer(). The full contract checks that:
// - after every page, the rows so far are a prefix of `expected`;
// - the client reaches the end of the query, unless a page failed with
//   outcome::allowed_error;
// - the rows of all pages equal `expected`, with the same exception;
// - the properties of outcome::coordinator_violations hold.
// The no_internal_error contract checks only that no page failed with an
// internal error, except outcome::allowed_error, and the last property. The
// upgrade contract checks the same before the upgrade. From the upgrade on,
// it checks the first three properties for the pages from
// outcome::upgraded_page on. Every failure ends the run, so a failure of a
// run which reached the upgrade is a violation, also when it is not an
// internal error.
std::vector<std::string> check(const outcome& o, const std::vector<read_model::answer_row>& expected, contract ct = contract::full);

// The kind of a failure: its violation messages with all digits removed.
// Shrinking a case keeps the kind of its failure.
std::string violation_kind(const std::vector<std::string>& violations);

// A report of a run which violates `violations`: the case, the expected and
// actual rows, the upgrade if any, and every page with its trace.
std::string report(const read_case& c, const outcome& o, const std::vector<read_model::answer_row>& expected,
        const std::vector<std::string>& violations);

// A table of the read model, whose queries read from simulated replicas.
//
// All functions which run a case must run in a seastar thread.
class harness {
    cql_test_env& _env;
    std::string _ks;
    std::string _cf;
public:
    // Creates table `ks.cf` of the read model. Keyspace `ks` must exist, and
    // the tombstone_gc extension must be registered.
    harness(cql_test_env& env, std::string_view ks, std::string_view cf);

    schema_ptr schema() const;

    // Runs the query of `c` page by page, until the query is exhausted or the
    // client stops.
    outcome run(const read_case& c);

    // The properties which a run of `c` violates under the contract of its
    // options. See check() and contract_of().
    std::vector<std::string> violations(const read_case& c);

    // A smaller case whose run fails like the run of `c`. The run of `c`
    // must fail. Greedily removes writes, replicas, options and clauses of
    // the query, and places writes on fewer replicas, while the kind of the
    // failure stays the same.
    read_case shrink(read_case c);
};

// The options of a run of database_table.
struct database_read_options {
    // The page size of the CQL query, in rows. A query with a page size of 0
    // is unpaged.
    int32_t page_size = 100;
    // The page size in bytes, and the tombstone limit, of each read command.
    // See read_options.
    std::optional<uint64_t> page_size_in_bytes;
    std::optional<uint64_t> tombstone_limit;
    // Whether a read of a range which several shards own reads mutations
    // and converts them to data, like
    // storage_proxy::query_nonsingular_data_locally() for a command which
    // lacks the option range_scan_data_variant. Otherwise it reads data.
    bool scan_mutations = false;
    // Whether each read of data also asks for a digest, like a read from
    // several replicas.
    bool with_digest = false;
    // Whether each read of a range also reads a digest page and a mutation
    // page with the command of the read, like a replica which gets a digest
    // request, and a reconciliation round. The coordinator only checks
    // these replies. Their reads do not use the querier cache, so they do
    // not change the queriers which the reads of data save.
    bool extra_reads = false;
};

// A table of the read model in the database of a cql_test_env, which holds
// a history. Its queries read through the production replica code of a node
// with several shards, like storage_proxy::query_result_local() and
// storage_proxy::query_mutations_locally(): a range which one shard owns
// with replica::database::query() or replica::database::query_mutations() on
// that shard, and another range with replica::query_data_on_all_shards() or
// replica::query_mutations_on_all_shards(). The shards keep their queriers in
// the database's querier caches. The table is in a keyspace with vnodes or
// with tablets. With tablets, one shard owns every range which a scan reads.
//
// The CQL layer is the production one, as in harness. The query function
// plays a coordinator whose only replica is the node, with read_frontiers.
// Like storage_proxy::query_partition_key_range(), it splits scans at the
// boundaries of the vnodes or tablets, and reads them in rounds. It decides
// each range with decide_digest_page(), and reconciles the range if the data
// reply is not enough. It checks every reply like harness checks a reply of
// a simulated replica, see query::read_frontier, and then sends it through
// the IDL, like a replica on another node.
//
// The checks allow three differences from a read of the history, which make
// only the digests of replicas differ:
// - A table's readers emit range tombstones which the slice leaves empty,
//   depending on whether they read a memtable or sstables. Such a range
//   tombstone makes a read enter its partition. So a reply must equal a read
//   of what its frontier covers from the mutations or from a memtable.
// - A reader emits such a range tombstone as a change of the tombstone and a
//   change back, at the same position. A page can stop after the first
//   change. The next page of the cached querier then gets only the second
//   change, which does not enter the partition, but a page which a new
//   reader reads gets both. So a reply of a read which reused a cached
//   querier may also not enter the partition which it starts inside, if the
//   slice leaves nothing of it before the frontier.
// - A shard which resumes a cached querier inside a partition replays the
//   range tombstone which is open there, see
//   read_context::dismantle_compaction_state(). A page which a new reader
//   reads does not enter the partition if the slice leaves nothing of it,
//   but such a page does. So a reply of a read on several shards which
//   reused a cached querier may also enter the partition which it starts
//   inside. Pages which one shard reads do not replay the range tombstone,
//   see replica::querier.
// Also, the table holds the history's expired values as dead cells, see
// the constructor.
//
// There is one replica, so a run must return the complete answer, under
// contract::full.
//
// All functions run in a seastar thread.
class database_table {
    cql_test_env& _env;
    std::string _ks;
    std::string _cf;
    read_model::history _history;
    bool _flushed;
    // The mutations of the history, in ring order.
    utils::chunked_vector<mutation> _contents;
public:
    // Creates table `ks.cf` of the read model, and writes `h` into it.
    // Keyspace `ks` must exist, and the tombstone_gc extension must be
    // registered. With `flush`, the table then flushes its memtables, so
    // that queries read sstables.
    database_table(cql_test_env& env, std::string_view ks, std::string_view cf, read_model::history h, bool flush);

    schema_ptr schema() const;

    const read_model::history& history() const {
        return _history;
    }

    // Runs `q` page by page, until the query is exhausted or the client
    // stops. Its outcome has no trace of failed attempts, nor repairs. Its
    // querier lookups are the lookups of all shards' querier caches during
    // the run.
    outcome run(const read_model::select_query& q, const database_read_options& opts);

    // A report of a run of `q` with `opts`, like paged_read::report().
    std::string report(const read_model::select_query& q, const database_read_options& opts, const outcome& o,
            const std::vector<read_model::answer_row>& expected, const std::vector<std::string>& violations) const;
};

} // namespace tests::paged_read

// Formats the options as C++ code, which a test can use to replay them.
template <>
struct fmt::formatter<tests::paged_read::read_options> : fmt::formatter<string_view> {
    auto format(const tests::paged_read::read_options& o, fmt::format_context& ctx) const -> decltype(ctx.out());
};

// Formats the options as C++ code, which a test can use to replay them.
template <>
struct fmt::formatter<tests::paged_read::database_read_options> : fmt::formatter<string_view> {
    auto format(const tests::paged_read::database_read_options& o, fmt::format_context& ctx) const -> decltype(ctx.out());
};
