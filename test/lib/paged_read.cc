/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "test/lib/paged_read.hh"

#include <algorithm>
#include <cctype>
#include <map>
#include <random>
#include <ranges>
#include <set>
#include <stdexcept>
#include <type_traits>

#include <fmt/ranges.h>
#include <seastar/core/on_internal_error.hh>
#include <seastar/core/thread.hh>
#include <seastar/util/defer.hh>

#include "compaction/compaction_garbage_collector.hh"
#include "cql3/query_options.hh"
#include "cql3/query_processor.hh"
#include "cql3/statements/select_statement.hh"
#include "cql3/untyped_result_set.hh"
#include "locator/token_range_splitter.hh"
#include "mutation_query.hh"
#include "query/query-result-writer.hh"
#include "query/query_result_merger.hh"
#include "query_ranges_to_vnodes.hh"
#include "readers/from_mutations.hh"
#include "readers/mutation_source.hh"
#include "replica/database.hh"
#include "replica/memtable.hh"
#include "replica/multishard_query.hh"
#include "replica/querier.hh"
#include "schema/schema_registry.hh"
#include "test/lib/read_page.hh"
#include "service/query_state.hh"
#include "service/read_page_resolution.hh"
#include "service/paxos/prepare_response.hh"
#include "service/storage_proxy.hh"
#include "test/lib/cql_test_env.hh"
#include "test/lib/reader_concurrency_semaphore.hh"
#include "transport/messages/result_message.hh"
#include "serializer_impl.hh"
#include "idl/frozen_mutation.dist.hh"
#include "idl/full_position.dist.hh"
#include "idl/keys.dist.hh"
#include "idl/paxos.dist.hh"
#include "idl/position_in_partition.dist.hh"
#include "idl/query.dist.hh"
#include "idl/reconcilable_result.dist.hh"
#include "idl/result.dist.hh"
#include "idl/uuid.dist.hh"
#include "idl/frozen_mutation.dist.impl.hh"
#include "idl/full_position.dist.impl.hh"
#include "idl/keys.dist.impl.hh"
#include "idl/paxos.dist.impl.hh"
#include "idl/position_in_partition.dist.impl.hh"
#include "idl/query.dist.impl.hh"
#include "idl/reconcilable_result.dist.impl.hh"
#include "idl/result.dist.impl.hh"
#include "idl/uuid.dist.impl.hh"

namespace tests::paged_read {

namespace {

// The message of the internal error which a page without a partition and
// without a cursor causes in query::result_view::calculate_last_position().
// See outcome::allowed_error.
constexpr std::string_view page_without_partition_or_cursor = "calculate_last_position(): the result has no partition";

using read_model::answer_row;
using query_result = exceptions::coordinator_result<service::storage_proxy_coordinator_query_result>;

// The failure of a read which fails its page. See
// read_options::client_retries.
struct page_failure : std::runtime_error {
    using std::runtime_error::runtime_error;
};

locator::host_id replica_id(size_t i) {
    return locator::host_id{utils::UUID(0, i + 1)};
}

// Replicas 0 to `count` - 1.
replica_set first_replicas(size_t count) {
    return ~replica_set() >> (max_replicas - count);
}

// `c` without replica `r`. The writes which only `r` holds disappear, and the
// replicas after `r` move down by one.
read_case without_replica(read_case c, size_t r) {
    const size_t block_for = c.options.replica_count - c.options.extra_replicas;
    placed_history h;
    for (const auto& w : c.history) {
        const auto rest = (w.replicas & first_replicas(r)) | ((w.replicas >> (r + 1)) << r);
        if (rest.any()) {
            h.push_back(placed_operation{w.op, rest});
        }
    }
    c.history = std::move(h);
    --c.options.replica_count;
    if (r >= block_for) {
        --c.options.extra_replicas;
    }
    return c;
}

// Splits the ring at fixed tokens, like the splitter of a ring of vnodes.
class fixed_token_splitter : public locator::token_range_splitter {
    // Sorted, without duplicates.
    std::vector<dht::token> _tokens;
    std::vector<dht::token>::const_iterator _next;
public:
    explicit fixed_token_splitter(std::vector<dht::token> tokens)
        : _tokens(std::move(tokens))
        , _next(_tokens.begin())
    { }
    void reset(dht::ring_position_view pos) override {
        _next = std::ranges::lower_bound(_tokens, pos.token());
    }
    std::optional<dht::token> next_token() override {
        if (_next == _tokens.end()) {
            return std::nullopt;
        }
        return *_next++;
    }
};

// Merges consecutive contiguous ranges, like
// storage_proxy::query_partition_key_range_concurrent() does with vnodes.
// storage_proxy merges two ranges only if enough replicas own both. The
// simulated replicas own every range, so this condition always holds. Like
// storage_proxy, the function does not merge a range which ends at the end of
// the ring, nor ranges which may be discontiguous.
dht::partition_range_vector merge_contiguous(const schema& s, dht::partition_range_vector ranges) {
    dht::partition_range_vector merged;
    for (auto& r : ranges) {
        if (!merged.empty()) {
            auto& last = merged.back();
            if (last.end() && r.start() && last.end()->value().equal(s, r.start()->value())
                    && (last.end()->is_inclusive() || r.start()->is_inclusive())) {
                last = dht::partition_range(last.start(), r.end());
                continue;
            }
        }
        merged.push_back(std::move(r));
    }
    return merged;
}

// A mutation source over `contents`. A reader reads the contents at the time
// it is created.
mutation_source make_source(lw_shared_ptr<const utils::chunked_vector<mutation>> contents) {
    return mutation_source([contents = std::move(contents)] (schema_ptr s, reader_permit permit, const dht::partition_range& range,
            const query::partition_slice& slice, tracing::trace_state_ptr, streamed_mutation::forwarding fwd, mutation_reader::forwarding) {
        return make_mutation_reader_from_mutations(std::move(s), std::move(permit), *contents, range, slice, fwd);
    });
}

// `m` without what lies at or after `pos` in the order of `query_schema`,
// which is reversed for a reversed query. `m` uses the table's schema. The
// partition tombstone precedes every position of the partition, and the static
// row precedes every clustering position.
mutation cut_before(const schema& query_schema, const mutation& m, position_in_partition_view pos) {
    const auto& s = *m.schema();
    const bool reversed = query_schema.version() != s.version();
    switch (pos.region()) {
    case partition_region::partition_start:
        return mutation(m.schema(), m.decorated_key());
    case partition_region::static_row: {
        mutation header(m.schema(), m.decorated_key());
        header.partition().apply(m.partition().partition_tombstone());
        return header;
    }
    case partition_region::clustered: {
        if (position_in_partition(pos).is_before_all_clustered_rows(query_schema)) {
            return m.sliced({});
        }
        // The positions before `pos` in the query's order.
        auto before = reversed
                ? position_range(position_in_partition(pos.reversed()), position_in_partition::after_all_clustered_rows())
                : position_range(position_in_partition::before_all_clustered_rows(), position_in_partition(pos));
        auto range = position_range_to_clustering_range(before, s);
        return m.sliced(range ? query::clustering_row_ranges{*range} : query::clustering_row_ranges{});
    }
    case partition_region::partition_end:
        return m;
    }
    std::abort();
}

// `m` without what lies before clustering position `pos` in the order of
// `query_schema`, which is reversed for a reversed query. `m` uses the
// table's schema. It keeps the partition tombstone and the static row.
mutation cut_from(const schema& query_schema, const mutation& m, position_in_partition_view pos) {
    const auto& s = *m.schema();
    const bool reversed = query_schema.version() != s.version();
    // The positions at or after `pos` in the query's order.
    auto from = reversed
            ? position_range(position_in_partition::before_all_clustered_rows(), position_in_partition(pos.reversed()))
            : position_range(position_in_partition(pos), position_in_partition::after_all_clustered_rows());
    auto range = position_range_to_clustering_range(from, s);
    return m.sliced(range ? query::clustering_row_ranges{*range} : query::clustering_row_ranges{});
}

// `cmd` without the row, partition and tombstone limits. It keeps the
// per-partition limit, and DISTINCT, which is a per-partition limit of one.
query::read_command without_page_limits(const query::read_command& cmd) {
    auto unlimited = cmd;
    unlimited.set_row_limit(query::max_rows);
    unlimited.partition_limit = query::max_partitions;
    unlimited.tombstone_limit = static_cast<uint64_t>(query::tombstone_limit::max);
    return unlimited;
}

// `cmd` without its row, partition, per-partition and tombstone limits. A
// DISTINCT query has a per-partition limit of one, so the command loses the
// distinct option too.
query::read_command without_limits(const query::read_command& cmd) {
    auto unlimited = without_page_limits(cmd);
    unlimited.slice.set_partition_row_limit(query::partition_max_rows);
    unlimited.slice.options.remove<query::partition_slice::option::distinct>();
    return unlimited;
}

// The most live rows which a reply to `cmd` may have in a partition. A
// DISTINCT command takes one row of each partition. Only a command which asks
// for a frontier can raise that with a per-partition limit: the replicas
// which preceded read_frontiers ignored the per-partition limit of a DISTINCT
// command, and the coordinators of their version sent one.
uint64_t partition_row_limit_of(const query::read_command& cmd) {
    const auto& options = cmd.slice.options;
    if (options.contains<query::partition_slice::option::distinct>()
            && (!options.contains<query::partition_slice::option::send_read_frontier>() || cmd.slice.partition_row_limit() == query::partition_max_rows)) {
        return 1;
    }
    return cmd.slice.partition_row_limit();
}

// Finds the most rows which a data result has in a partition. A partition
// with only a static row has one.
struct partition_rows_visitor {
    uint64_t max_rows = 0;

    void accept_new_partition(const partition_key&, uint64_t row_count) {
        accept_new_partition(row_count);
    }
    void accept_new_partition(uint64_t row_count) {
        max_rows = std::max(max_rows, std::max(row_count, uint64_t(1)));
    }
    void accept_new_row(const clustering_key&, const query::result_row_view&, const query::result_row_view&) { }
    void accept_new_row(const query::result_row_view&, const query::result_row_view&) { }
    void accept_partition_end(const query::result_row_view&) { }
};

int32_t pk_of(const read_model::operation& op) {
    return std::visit([] (const auto& o) { return o.pk; }, op);
}

// Upper bounds of what a read of the history can return: rows, rows of one
// partition, and partitions. They count every written row and static row,
// before deletions and expiry, because a replica may lack a deletion. A
// static row counts even in a partition with clustering rows, because the
// replicas which lack those rows may return a static-only row.
struct history_bounds {
    uint64_t rows = 0;
    uint64_t partition_rows = 0;
    uint64_t partitions = 0;
};

history_bounds bounds_of(const placed_history& h) {
    struct partition_rows {
        std::set<int32_t> clustering_keys;
        bool has_static = false;
    };
    std::map<int32_t, partition_rows> partitions;
    for (const auto& w : h) {
        auto& p = partitions[pk_of(w.op)];
        std::visit([&] (const auto& op) {
            using operation = std::decay_t<decltype(op)>;
            if constexpr (std::is_same_v<operation, read_model::regular_cell_write>
                    || std::is_same_v<operation, read_model::row_marker_write>) {
                p.clustering_keys.insert(op.ck);
            } else if constexpr (std::is_same_v<operation, read_model::static_cell_write>) {
                p.has_static = true;
            }
        }, w.op);
    }
    history_bounds b{.partitions = partitions.size()};
    for (const auto& [pk, rows] : partitions) {
        const uint64_t count = rows.clustering_keys.size() + rows.has_static;
        b.rows += count;
        b.partition_rows = std::max(b.partition_rows, count);
    }
    return b;
}

int32_t int_value(bytes_view b) {
    return value_cast<int32_t>(int32_type->deserialize(b));
}

std::string describe(const schema& s, const partition_key& pk) {
    auto components = pk.explode(s);
    return components.empty() ? "no partition" : fmt::format("pk {}", int_value(components.front()));
}

std::string describe(const schema& s, position_in_partition_view pos) {
    if (!pos.has_key()) {
        return fmt::format("{}", pos);
    }
    auto components = pos.key().explode(s);
    if (components.empty()) {
        return fmt::format("{}", pos);
    }
    return fmt::format("ck {} (weight {})", int_value(components.front()), int(pos.get_bound_weight()));
}

std::string describe(const schema& s, const std::optional<full_position>& pos) {
    if (!pos) {
        return "none";
    }
    return fmt::format("{}, {}", describe(s, pos->partition), describe(s, position_in_partition_view(pos->position)));
}

std::string describe(const schema& s, const std::optional<query::read_frontier>& frontier) {
    if (!frontier) {
        return "none";
    }
    return frontier->stop ? fmt::format("stop at {}", describe(s, frontier->stop)) : std::string("end of range");
}

// The skips of `r`, with the keys of their partitions. See
// reconcilable_result::skips().
std::vector<full_position> skips_of(const reconcilable_result& r) {
    return r.skips() | std::views::transform([&] (const partition_skip& skip) {
        return full_position(r.partitions()[skip.partition].mut().key(), skip.position);
    }) | std::ranges::to<std::vector>();
}

std::string describe(const schema& s, const reconcilable_result& r) {
    auto out = describe(s, r.frontier());
    for (const auto& skip : skips_of(r)) {
        out += fmt::format(", skip at {}", describe(s, std::optional<full_position>(skip)));
    }
    return out;
}

// The cursor of `r`, or its frontier if it holds one.
std::string describe_position(const schema& s, const query::result& r) {
    if (auto frontier = r.frontier()) {
        return fmt::format("frontier {}", describe(s, frontier));
    }
    return fmt::format("cursor {}", describe(s, r.last_position()));
}

std::string describe(const schema& s, const dht::partition_range& range) {
    if (range.is_singular() && range.start()->value().has_key()) {
        return describe(s, *range.start()->value().key());
    }
    return fmt::format("{}", range);
}

// A readable summary of a paging state, for traces and error messages. It
// omits the query id and the replicas, which the harness does not vary.
std::string describe(const schema& s, const service::pager::paging_state& state) {
    return fmt::format("{}, {}, remaining {}, rows fetched for the partition {}{}, limit exponents {}/{}", describe(s, state.get_partition_key()),
            describe(s, state.get_position_in_partition()), state.get_remaining(), state.get_rows_fetched_for_last_partition(),
            state.get_partition_row_pending() ? ", row of the partition pending" : "", state.get_reconciliation_partition_row_limit_exponent(),
            state.get_reconciliation_row_limit_exponent());
}

std::string_view describe(query::short_read sr) {
    return sr ? "short" : "not short";
}

std::vector<answer_row> rows_of(::shared_ptr<cql_transport::messages::result_message> msg) {
    cql3::untyped_result_set rs(msg);
    std::vector<answer_row> rows;
    for (const auto& r : rs) {
        rows.push_back(answer_row{
            .pk = r.get_as<int32_t>("pk"),
            .ck = r.get_opt<int32_t>("ck"),
            .s = r.get_opt<int32_t>("s"),
            .v1 = r.get_opt<int32_t>("v1"),
            .v2 = r.get_opt<int32_t>("v2"),
        });
    }
    return rows;
}

// `state` with the reconciliation limit exponents `exponents`.
lw_shared_ptr<const service::pager::paging_state> forge_limit_exponents(const service::pager::paging_state& state,
        service::reconciliation_limit_exponents exponents) {
    return make_lw_shared<service::pager::paging_state>(state.get_partition_key(), state.get_clustering_key(), state.get_remaining_low_bits(),
            state.get_query_uuid(), state.get_last_replicas(), state.get_query_read_repair_decision(),
            state.get_rows_fetched_for_last_partition_low_bits(), state.get_remaining_high_bits(),
            state.get_rows_fetched_for_last_partition_high_bits(), state.get_clustering_key_weight(), state.get_partition_region(),
            state.get_query_plan(), state.get_partition_row_pending(), exponents.partition_row_limit, exponents.row_limit);
}

lw_shared_ptr<const service::pager::paging_state> paging_state_of(const ::shared_ptr<cql_transport::messages::result_message>& msg) {
    auto rows = dynamic_pointer_cast<cql_transport::messages::result_message::rows>(msg);
    if (!rows) {
        throw std::runtime_error("The statement did not return rows");
    }
    return rows->rs().get_metadata().paging_state();
}

// `reply`, a reply to `cmd`, as a node receives it from another node: through
// the IDL, like the replies of the read verbs. The wire does not tell a
// frontier which reached the end of the ranges from no frontier. So, like
// storage_proxy's send_read_data() and send_read_mutation_data(), the
// receiver reinterprets the position of the reply as a frontier if the
// command asked for one.
template <typename Reply>
Reply through_the_wire(const query::read_command& cmd, const Reply& reply) {
    auto copy = ser::deserialize_from_buffer(ser::serialize_to_buffer<bytes>(reply), std::type_identity<Reply>());
    if (cmd.slice.options.contains<query::partition_slice::option::send_read_frontier>()) {
        copy.reinterpret_position_as_frontier();
    }
    return copy;
}

// The trace of a run's current page, and the properties which the run
// violated.
class run_log {
    std::vector<std::string> _trace;
    std::vector<std::string> _violations;
public:
    template <typename... Args>
    void trace(fmt::format_string<Args...> format, Args&&... args) {
        _trace.push_back(fmt::format(format, std::forward<Args>(args)...));
    }

    // Records a violated property. Each property appears once, so that the
    // kind of a failure does not depend on how often it occurred.
    void violation(std::string what) {
        trace("  violation: {}", what);
        if (std::ranges::find(_violations, what) == _violations.end()) {
            _violations.push_back(std::move(what));
        }
    }

    std::vector<std::string> take_trace() {
        return std::exchange(_trace, {});
    }

    std::vector<std::string> take_violations() {
        return std::exchange(_violations, {});
    }
};

// Checks the frontiers of the replies of a replica, see query::read_frontier.
// A new querier which reads only the replica's contents that the frontier of
// a reply covers, without the row and partition limits, must return the same
// page. The checks report to a run_log.
class frontier_oracle {
    // The table's schema.
    const schema& _schema;
    // The mutations of the replica, sorted in ring order.
    const utils::chunked_vector<mutation>& _contents;
    // The number of the replica, for the trace.
    size_t _replica;
    // Whether a reply may also equal a read of the covered contents from a
    // memtable, instead of a read from the mutations. Readers differ in how
    // they slice range tombstones. A memtable's reader emits a range
    // tombstone which the slice leaves empty, as a change of the tombstone
    // and a change back at the start of a clustering range. A read of the
    // mutations emits none. The empty range tombstone makes a read enter its
    // partition, which a digest and a mutation page show. A table emits such
    // range tombstones depending on whether it reads a memtable or sstables,
    // and on the direction of the read.
    bool _memtable_too;
    tests::reader_concurrency_semaphore_wrapper& _semaphore;
    run_log& _log;

    // The contents of the replica which `frontier` and `skips` cover. See
    // query::read_frontier and reconcilable_result::skips().
    //
    // With `enter_stop_partition`, the covered contents of the stop's
    // partition get a partition tombstone older than every write. It makes a
    // read enter the partition without changing its rows. See
    // check_data().
    // With `memtable`, the contents come from a memtable. With
    // `enter_partition`, the covered contents of that partition get the
    // same tombstone as with `enter_stop_partition`. With `cut_start`, the
    // covered contents of its partition lack what lies before its position.
    mutation_source covered_contents(const schema& query_schema, const query::read_frontier& frontier,
            const std::vector<full_position>& skips, bool memtable, bool enter_stop_partition = false,
            const partition_key* enter_partition = nullptr, const full_position* cut_start = nullptr) const {
        auto covered = make_lw_shared<utils::chunked_vector<mutation>>();
        for (const auto& m : _contents) {
            const auto after = [&] (const full_position& pos) {
                return m.key().ring_order_tri_compare(_schema, pos.partition);
            };
            if (frontier.stop && after(*frontier.stop) > 0) {
                break;
            }
            const auto skip = std::ranges::find_if(skips, [&] (const full_position& pos) { return after(pos) == 0; });
            if (frontier.stop && after(*frontier.stop) == 0) {
                covered->push_back(cut_before(query_schema, m, frontier.stop->position));
                if (enter_stop_partition) {
                    covered->back().partition().apply(tombstone(api::min_timestamp, gc_clock::time_point()));
                }
            } else if (skip != skips.end()) {
                covered->push_back(cut_before(query_schema, m, skip->position));
            } else {
                covered->push_back(m);
            }
            if (enter_partition && m.key().equal(_schema, *enter_partition)) {
                covered->back().partition().apply(tombstone(api::min_timestamp, gc_clock::time_point()));
            }
            if (cut_start && m.key().equal(_schema, cut_start->partition)) {
                covered->back() = cut_from(query_schema, covered->back(), cut_start->position);
            }
        }
        if (!memtable) {
            return make_source(std::move(covered));
        }
        auto mt = make_lw_shared<replica::memtable>(_schema.shared_from_this());
        for (const auto& m : *covered) {
            mt->apply(m);
        }
        return mt->as_data_source();
    }

    // Checks the properties of the frontier of a reply to a read of `range`
    // with `cmd` which a new querier cannot check: the reply has a
    // frontier if and only if the command asked for one, a short reply
    // stopped, the skips are in order before the stop, and the stop is after
    // the page's start. Returns whether the reply has a frontier.
    bool check_frontier_shape(const schema& query_schema, const query::read_command& cmd, const dht::partition_range& range,
            const std::optional<query::read_frontier>& frontier, const std::vector<full_position>& skips, query::short_read short_read) {
        if (!cmd.slice.options.contains<query::partition_slice::option::send_read_frontier>()) {
            if (frontier || !skips.empty()) {
                _log.violation("A reply has a frontier which its command did not ask for");
            }
            return false;
        }
        if (!frontier) {
            _log.violation("A reply has no frontier");
            return false;
        }
        const auto ring_cmp = [&] (const full_position& a, const full_position& b) {
            return a.partition.ring_order_tri_compare(query_schema, b.partition);
        };
        if (short_read && frontier->reached_end()) {
            _log.trace("  replica {} returns a short reply which reached the end of its range", _replica);
            _log.violation("A short reply has a frontier at the end of its range");
        }
        for (size_t i = 0; i < skips.size(); ++i) {
            const auto& skip = skips[i];
            if ((i > 0 && ring_cmp(skips[i - 1], skip) >= 0) || (frontier->stop && ring_cmp(skip, *frontier->stop) >= 0)
                    || skip.position.region() != partition_region::clustered) {
                _log.trace("  replica {} returns the frontier {} with a skip at {}", _replica, describe(query_schema, frontier),
                        describe(query_schema, std::optional<full_position>(skip)));
                _log.violation("A frontier has a skip out of order or outside the clustering rows");
            }
        }
        // The page starts inside the first partition of the range if the
        // range includes it. Its fragments before the start of its first
        // clustering range are the partition's state, which an earlier page
        // already read.
        if (auto pk = query_result_builder::start_partition_of(range); pk && frontier->stop) {
            const auto& ranges = cmd.slice.row_ranges(query_schema, *pk);
            const full_position start(*pk, ranges.empty() ? position_in_partition::after_all_clustered_rows()
                    : position_in_partition::for_range_start(ranges.front()));
            if (full_position::cmp(query_schema, *frontier->stop, start) <= 0) {
                _log.trace("  replica {} returns the frontier {}, which does not move past the page's start {}", _replica, describe(query_schema, frontier),
                        describe(query_schema, std::optional<full_position>(start)));
                _log.violation("A frontier does not move past the start of its page");
            }
        }
        return true;
    }

    // How a read of the covered contents treats the partition which the page
    // starts inside, see database_table:
    // - as_held: like the other partitions;
    // - entered: the read enters the partition, like a page which a
    //   reused querier reads on several shards;
    // - cut: the partition lacks what lies before the page's start. A
    //   memtable's reader then emits no empty range tombstone at the start,
    //   like a reused querier which emitted it during the previous page.
    enum class start_variant { as_held, entered, cut };

    // The variants of a read of the covered contents, from a memtable or
    // not, if the page starts inside a partition, and the replica reused a
    // querier for it on several shards or not.
    static std::vector<start_variant> start_variants(bool memtable, bool starts_inside_partition, bool on_several_shards) {
        std::vector<start_variant> variants{start_variant::as_held};
        if (starts_inside_partition && on_several_shards) {
            variants.push_back(start_variant::entered);
        }
        if (starts_inside_partition && memtable) {
            variants.push_back(start_variant::cut);
        }
        return variants;
    }

    // The partition which a page of `range` with `cmd` starts inside, and
    // the position in it at which the page starts, if the page starts
    // inside a partition. The position is the start of the partition's first
    // clustering range.
    static std::optional<full_position> page_start_of(const schema& query_schema, const query::read_command& cmd,
            const dht::partition_range& range) {
        const auto* pk = query_result_builder::start_partition_of(range);
        if (!pk) {
            return std::nullopt;
        }
        const auto& ranges = cmd.slice.row_ranges(query_schema, *pk);
        return full_position(*pk, ranges.empty() ? position_in_partition::before_all_clustered_rows()
                : position_in_partition::for_range_start(ranges.front()));
    }

public:
    frontier_oracle(const schema& s, const utils::chunked_vector<mutation>& contents, size_t replica, bool memtable_too,
            tests::reader_concurrency_semaphore_wrapper& semaphore, run_log& log)
        : _schema(s)
        , _contents(contents)
        , _replica(replica)
        , _memtable_too(memtable_too)
        , _semaphore(semaphore)
        , _log(log)
    { }

    // Checks the frontier of `reply`, which the replica returned for a read
    // of `range` with `cmd` and `opts`: a new querier which reads only what the
    // frontier covers, without the row and partition limits, returns the same
    // page and digest. A data reply does not say where the read left
    // partitions at the per-partition limit, so that read keeps the
    // per-partition limit.
    //
    // With `reused_querier`, the replica reused a cached querier for the
    // page. A page which a reused querier reads from a memtable may then not
    // enter the partition which it starts inside, see database_table. With
    // `on_several_shards` too, the replica read the page on several shards,
    // so the page may also enter that partition.
    void check_data(const schema_ptr& query_schema, const query::read_command& cmd, query::result_options opts,
            const dht::partition_range& range, const query::result& reply, bool reused_querier = false, bool on_several_shards = false) {
        if (!check_frontier_shape(*query_schema, cmd, range, reply.frontier(), {}, reply.is_short_read())) {
            return;
        }
        const auto page_start = reused_querier ? page_start_of(*query_schema, cmd, range) : std::nullopt;
        auto read_covered = [&] (bool memtable, bool enter_stop_partition, start_variant start) {
            auto permit = _semaphore.make_permit();
            permit.set_max_result_size(query::max_result_size(query::result_memory_limiter::unlimited_result_size));
            return tests::read_data_page(covered_contents(*query_schema, *reply.frontier(), {}, memtable, enter_stop_partition,
                    start == start_variant::entered ? &page_start->partition : nullptr, start == start_variant::cut ? &*page_start : nullptr),
                    query_schema, std::move(permit), without_page_limits(cmd), opts, {range}, {},
                    query::result_memory_accounter{query::result_memory_limiter::unlimited_result_size}, tombstone_gc_state::no_gc(), {}, nullptr).get();
        };
        decltype(read_covered(false, false, start_variant::as_held)) covered;
        for (const bool memtable : {false, true}) {
            if (memtable && !_memtable_too) {
                break;
            }
            for (const auto start : start_variants(memtable, page_start.has_value(), on_several_shards)) {
                covered = read_covered(memtable, false, start);
                // A page enters the partition which it stops in, because it
                // stops after a fragment of the partition which reached its
                // consumer. The digest covers the key of each partition which
                // the page enters, also when the page has no row of it. The
                // fragment can be a range tombstone change at the stop, which
                // the covered contents lack. The read then enters the
                // partition only with a tombstone which makes it enter.
                if (reply.buf() == covered->buf() && reply.digest() != covered->digest() && reply.frontier()->stop) {
                    covered = read_covered(memtable, true, start);
                }
                if (reply.buf() == covered->buf() && reply.digest() == covered->digest()) {
                    return;
                }
            }
        }
        _log.trace("  replica {} returns {}, with the frontier {}", _replica, reply.pretty_printer(query_schema, cmd.slice),
                describe(*query_schema, reply.frontier()));
        _log.trace("  replica {} holds {} within the frontier", _replica, covered->pretty_printer(query_schema, cmd.slice));
        _log.violation("A reply differs from a read of what its frontier covers");
    }

    // Like check_data(), for a mutation page. The covered contents
    // end at the reply's skips, so the read has no limits. With
    // `reused_querier`, the reply may also equal a read from a memtable of
    // the covered contents without what lies before the page's start, see
    // check_data(). With `on_several_shards` too, the reply may also have
    // the partition which it starts inside, empty, first.
    void check_mutations(const schema_ptr& query_schema, const query::read_command& cmd, const dht::partition_range& range,
            const reconcilable_result& reply, bool reused_querier = false, bool on_several_shards = false) {
        const auto skips = skips_of(reply);
        if (!check_frontier_shape(*query_schema, cmd, range, reply.frontier(), skips, reply.is_short_read())) {
            return;
        }
        const auto page_start = reused_querier ? page_start_of(*query_schema, cmd, range) : std::nullopt;
        auto read_covered = [&] (bool memtable, bool cut_start = false) {
            auto permit = _semaphore.make_permit();
            permit.set_max_result_size(query::max_result_size(query::result_memory_limiter::unlimited_result_size));
            return tests::read_mutation_page(covered_contents(*query_schema, *reply.frontier(), skips, memtable, false, nullptr,
                    cut_start ? &*page_start : nullptr), query_schema, std::move(permit),
                    without_limits(cmd), range, {}, query::result_memory_accounter{query::result_memory_limiter::unlimited_result_size},
                    tombstone_gc_state::no_gc(), {}, nullptr).get();
        };
        const auto* start_partition = page_start && on_several_shards ? &page_start->partition : nullptr;
        const auto matches = [&] (const reconcilable_result& covered) {
            if (reply == covered) {
                return true;
            }
            const auto& partitions = reply.partitions();
            return start_partition && !partitions.empty() && partitions.front().row_count() == 0
                    && partitions.front().mut().key().equal(*query_schema, *start_partition)
                    && partitions.front().mut().unfreeze(query_schema).partition().empty()
                    && std::ranges::equal(partitions | std::views::drop(1), covered.partitions());
        };
        auto covered = read_covered(false);
        if (matches(covered)) {
            return;
        }
        if (_memtable_too) {
            covered = read_covered(true);
            if (matches(covered)) {
                return;
            }
            if (page_start) {
                covered = read_covered(true, true);
                if (matches(covered)) {
                    return;
                }
            }
        }
        _log.trace("  replica {} returns {}", _replica, reply.pretty_printer(query_schema));
        _log.trace("  replica {} holds {} within the frontier", _replica, covered.pretty_printer(query_schema));
        _log.violation("A reply differs from a read of what its frontier covers");
    }
};

// The coordinator of the simulated reads. Its query() replaces
// storage_proxy::query_result().
class coordinator {
    schema_ptr _schema;
    // The mutations of each replica, sorted in ring order. Applied repairs
    // change them.
    std::vector<lw_shared_ptr<utils::chunked_vector<mutation>>> _contents;
    std::vector<mutation_source> _replicas;
    // The merged contents of all replicas. A repair must not change them.
    utils::chunked_vector<mutation> _merged;
    // The time relative to which the values of the contents expire.
    gc_clock::time_point _query_time;
    // upgrade() changes the features.
    read_options _opts;
    const history_bounds _bounds;
    tests::reader_concurrency_semaphore_wrapper _semaphore;
    // Replies and results hold memory units of this limiter, so it must
    // outlive them.
    query::result_memory_limiter _limiter{query::result_memory_limiter::maximum_result_size * 100};
    run_log _log;
    size_t _repair_mutations = 0;
    // The lookups of cached queriers, and the ones which found a querier.
    size_t _querier_lookups = 0;
    size_t _reused_queriers = 0;
    // The random choices of the reads. Without a schedule seed, every choice
    // is the canonical one.
    std::optional<std::mt19937> _schedule;
    // The choices of the options which were added later come from their own
    // generators, so that they do not change the other choices of a seed,
    // which tests pin: the failures of pages, the replicas of each read, and
    // the coordinator of each read.
    std::optional<std::mt19937> _page_failure_schedule;
    std::optional<std::mt19937> _replica_schedule;
    std::optional<std::mt19937> _coordinator_schedule;
    // Whether a read may fail the current attempt of a page, and whether one
    // did. See read_options::client_retries.
    bool _page_failures_allowed = false;
    bool _page_failed = false;
    // The vnode boundaries at which a scan splits, sorted. The same for all
    // pages.
    std::vector<dht::token> _split_tokens;
    // Whether a round of a scan merges its contiguous ranges, as with vnodes,
    // or reads them apart, as with tablets.
    bool _merge_ranges = false;
    // The replica which the coordinator runs on, if any. This replica reads
    // reversed queries in the native format even without
    // native_reverse_queries.
    std::optional<size_t> _local_replica;
    // The querier cache of each replica, if the replicas keep queriers. The
    // cached queriers hold permits of `_semaphore`, so the caches must be
    // destroyed before it.
    std::vector<std::unique_ptr<replica::querier_cache>> _caches;
    // Whether the query filters. The statement then reads with a filtering
    // pager.
    bool _filtering;
    // The exponents of the limits of the reconciliations, and the largest
    // row limit of their rounds, from the options of the statement's read.
    service::reconciliation_limit_exponents _query_limit_exponents;
    uint64_t _query_row_limit_cap = query::max_rows;
    // The exponents of the limits of the reconciliations of the current
    // non-serial read, the largest row limit of their rounds, and the largest
    // exponents which they suggest, like storage_proxy::query_singular().
    service::reconciliation_limit_exponents _limit_exponents;
    uint64_t _row_limit_cap = query::max_rows;
    service::suggested_reconciliation_limit_exponents _suggested_limit_exponents;
    // The rows which the current page may still return, from the client's
    // page size, not from the pager. nullopt for an unpaged read, including
    // one which the statement does not page because its limit fits a page.
    std::optional<uint64_t> _page_rows_left;

    template <typename... Args>
    void trace(fmt::format_string<Args...> format, Args&&... args) {
        _log.trace(format, std::forward<Args>(args)...);
    }

    // A choice of 0 to `count` - 1 from `gen`.
    static size_t pick(std::mt19937& gen, size_t count) {
        return std::uniform_int_distribution<size_t>(0, count - 1)(gen);
    }

    // A choice of 0 to `count` - 1, or `canonical` without a schedule.
    size_t choose(size_t count, size_t canonical) {
        if (!_schedule) {
            return canonical;
        }
        return pick(*_schedule, count);
    }

    // Chooses whether a read of `count` replicas fails its page. Returns the
    // number of the replicas which read their pages before the failure, or
    // nullopt if the read does not fail. See read_options::client_retries.
    std::optional<size_t> choose_page_failure(size_t count) {
        if (!_opts.client_retries || !_page_failure_schedule || !_page_failures_allowed || pick(*_page_failure_schedule, 8) != 0) {
            return std::nullopt;
        }
        return pick(*_page_failure_schedule, count + 1);
    }

    // Fails the page. `what` says which read failed.
    [[noreturn]] void fail_page(std::string_view what) {
        trace("  {} fails, and so does the page", what);
        _page_failed = true;
        throw page_failure(fmt::format("{} failed", what));
    }

    // Draws the coordinator of a read from `gen`: its view of the ring, and
    // the replica which it runs on, if any.
    void draw_coordinator(std::mt19937& gen) {
        // Up to 4 vnode boundaries. Each one is at the token of a partition,
        // right before it, or at a random token. A range ends at its
        // boundary, so a boundary at the token of a partition puts the
        // partition at the end of a range.
        _split_tokens.clear();
        for (size_t n = pick(gen, 5); n > 0; --n) {
            const auto kind = _merged.empty() ? 2 : pick(gen, 3);
            const auto t = kind == 2 ? dht::token(std::uniform_int_distribution<int64_t>()(gen))
                    : _merged[pick(gen, _merged.size())].decorated_key().token();
            _split_tokens.push_back(kind == 1 ? dht::token(t.raw() - 1) : t);
        }
        std::ranges::sort(_split_tokens);
        _split_tokens.erase(std::ranges::unique(_split_tokens).begin(), _split_tokens.end());
        _merge_ranges = pick(gen, 2);
        _local_replica.reset();
        if (const auto r = pick(gen, _replicas.size() + 1); r < _replicas.size()) {
            _local_replica = r;
        }
    }

    // Shuffles `v`, or keeps its order without a schedule.
    template <typename T>
    void shuffle(std::vector<T>& v) {
        if (_schedule) {
            std::ranges::shuffle(v, *_schedule);
        }
    }

    // Records a violated property, see run_log::violation().
    void violation(std::string what) {
        _log.violation(std::move(what));
    }

    frontier_oracle oracle(size_t replica) {
        return frontier_oracle(*_schema, *_contents[replica], replica, false, _semaphore, _log);
    }

    // Checks that `result`, which the coordinator returns for a read of one
    // range with `cmd`, stays within the limits of `cmd`. A reconciliation
    // round may retry with larger limits, but the result must still respect
    // the limits of `cmd`.
    void check_limits(const query::read_command& cmd, query::result& result) {
        result.ensure_counts();
        if (*result.row_count() > cmd.get_row_limit()) {
            violation("A result has more rows than the row limit of its command");
        }
        if (*result.partition_count() > cmd.partition_limit) {
            violation("A result has more partitions than the partition limit of its command");
        }
    }

    // Checks that a reply of `replica` to `cmd`, whose partition with the
    // most live rows has `max_rows` of them, stays within
    // partition_row_limit_of().
    void check_partition_row_limit(size_t replica, const query::read_command& cmd, uint64_t max_rows) {
        if (max_rows > partition_row_limit_of(cmd)) {
            trace("  replica {} returns {} rows of a partition, for a per-partition limit of {}", replica, max_rows, partition_row_limit_of(cmd));
            violation("A reply has more rows of a partition than its command allows");
        }
    }

    size_t replica_of(locator::host_id host) const {
        for (size_t i = 0; i < _replicas.size(); ++i) {
            if (replica_id(i) == host) {
                return i;
            }
        }
        throw std::runtime_error(fmt::format("Unknown replica {}", host));
    }

    // `m` with its expired values turned into tombstones and its shadowed
    // data dropped, without tombstone GC. Mutations whose contents are the
    // same at the query time are equal after this.
    mutation normalized(mutation m) const {
        m.partition().compact_for_compaction(*m.schema(), never_gc, m.decorated_key(), _query_time, tombstone_gc_state::no_gc());
        return m;
    }

    // Checks the repair mutation `diff` of `replica`: the merged contents of
    // the replicas must already contain it. With apply_repairs, applies it to
    // the replica.
    void repair(size_t replica, const mutation& diff) {
        auto same_partition = [&] (const mutation& m) { return m.decorated_key().equal(*_schema, diff.decorated_key()); };
        auto merged = std::ranges::find_if(_merged, same_partition);
        if (merged == _merged.end()) {
            trace("  the repair mutation of replica {} is for a partition which no replica has: {}", replica, diff);
            violation("A repair mutation adds data which no replica has");
        } else {
            auto with_diff = *merged;
            with_diff.apply(diff);
            if (normalized(std::move(with_diff)) != normalized(*merged)) {
                trace("  the repair mutation of replica {} adds data which no replica has: {}", replica, diff);
                violation("A repair mutation adds data which no replica has");
            }
        }
        if (_opts.apply_repairs) {
            auto& contents = *_contents[replica];
            if (auto it = std::ranges::find_if(contents, same_partition); it != contents.end()) {
                it->apply(diff);
            } else {
                contents.push_back(diff);
                std::sort(contents.begin(), contents.end(), mutation_decorated_key_less_comparator());
            }
        }
    }

    // The digest algorithm which the replicas use, like storage_proxy's
    // digest_algorithm().
    query::digest_algorithm digest_algorithm() const {
        return _opts.read_frontiers ? query::digest_algorithm::xxHash_v2 : query::digest_algorithm::xxHash;
    }

    // Whether a read of `cmd` from `replica` uses the legacy reversed format.
    bool legacy_format(size_t replica, const query::read_command& cmd) const {
        return cmd.slice.is_reversed() && !_opts.native_reverse_queries && _local_replica != replica;
    }

    // The command which `replica` executes for `cmd`. Without
    // native_reverse_queries, a replica other than the coordinator's own
    // receives a reversed command in the legacy format, like from
    // abstract_read_executor::make_data_request(). It converts the command
    // back, like storage_proxy::handle_read().
    lw_shared_ptr<const query::read_command> command_on_replica(size_t replica, const query::read_command& cmd) {
        if (!legacy_format(replica, cmd)) {
            return make_lw_shared<query::read_command>(cmd);
        }
        trace("  replica {} receives the legacy reversed format", replica);
        auto legacy = reversed(make_lw_shared<query::read_command>(cmd));
        // handle_read() recognizes the legacy format by the table's schema
        // version.
        if (legacy->schema_version != _schema->version()) {
            throw std::runtime_error("A command in the legacy reversed format must have the schema version of the table");
        }
        return reversed(std::move(legacy));
    }

    // `reply`, which `replica` returned for `cmd`, as the coordinator
    // receives it. The reply of a replica other than the coordinator's own
    // goes through the IDL, see through_the_wire().
    template <typename Reply>
    Reply received(size_t replica, const query::read_command& cmd, Reply reply) const {
        if (_local_replica == replica) {
            return reply;
        }
        return through_the_wire(cmd, reply);
    }

    lw_shared_ptr<query::result> received(size_t replica, const query::read_command& cmd, lw_shared_ptr<query::result> reply) const {
        if (_local_replica == replica) {
            return reply;
        }
        return make_lw_shared<query::result>(through_the_wire(cmd, *reply));
    }

    // The querier cache which a read of `cmd` from `replica` uses, if any.
    // Like replica::database, only a paged query saves its queriers.
    replica::querier_cache* querier_cache_of(size_t replica, const query::read_command& cmd) {
        return _caches.empty() || !cmd.query_uuid ? nullptr : _caches[replica].get();
    }

    void trace_lookup(size_t replica, const std::optional<replica::querier>& saved) {
        ++_querier_lookups;
        _reused_queriers += bool(saved);
        trace("  replica {} {}", replica, saved ? "reuses its cached querier" : "has no usable cached querier");
    }

    // Runs `read`, and then closes the querier in `saved`, like
    // replica::database::query().
    template <typename Func>
    static std::invoke_result_t<Func> with_saved_querier(std::optional<replica::querier>& saved, Func read) {
        std::exception_ptr ex;
        std::optional<std::invoke_result_t<Func>> result;
        try {
            result.emplace(read());
        } catch (...) {
            ex = std::current_exception();
        }
        if (saved) {
            saved->close().get();
        }
        if (ex) {
            std::rethrow_exception(std::move(ex));
        }
        return std::move(*result);
    }

    // Reads a data or digest page of `range` from `replica`, like
    // replica::database::query() and replica::table::query(). With a querier
    // cache, the read continues with the querier which the replica saved on
    // an earlier page, if the cache still has it. It then saves its querier
    // for the next page.
    lw_shared_ptr<query::result> read_data(size_t replica, schema_ptr query_schema, const query::read_command& coordinator_cmd, query::result_options opts,
            const dht::partition_range& range) {
        const auto replica_cmd = command_on_replica(replica, coordinator_cmd);
        const auto& cmd = *replica_cmd;
        const auto max_size = cmd.max_result_size.value();
        const auto short_read_allowed = query::short_read(cmd.slice.options.contains<query::partition_slice::option::allow_short_read>());
        auto accounter = (opts.request == query::result_request::only_digest
                ? _limiter.new_digest_read(max_size, short_read_allowed)
                : _limiter.new_data_read(max_size, short_read_allowed)).get();
        auto* cache = querier_cache_of(replica, cmd);
        std::optional<replica::querier> saved;
        if (cache && !cmd.is_first_page) {
            saved = cache->lookup_data_querier(cmd.query_uuid, *query_schema, range, cmd.slice, _semaphore.semaphore(), {}, db::no_timeout);
            trace_lookup(replica, saved);
        }
        const bool reused = bool(saved);
        auto result = with_saved_querier(saved, [&] {
            auto permit = saved ? saved->permit() : _semaphore.make_permit();
            permit.set_max_result_size(max_size);
            auto result = tests::read_data_page(_replicas[replica], query_schema, std::move(permit), cmd, opts, {range}, {}, std::move(accounter),
                    tombstone_gc_state::no_gc(), {}, cache ? &saved : nullptr).get();
            if (cache && saved) {
                cache->insert_data_querier(cmd.query_uuid, std::move(*saved), {});
            }
            return result;
        });
        if (reused) {
            // A cached querier must not change what a page returns.
            auto fresh_accounter = (opts.request == query::result_request::only_digest
                    ? _limiter.new_digest_read(max_size, short_read_allowed)
                    : _limiter.new_data_read(max_size, short_read_allowed)).get();
            auto permit = _semaphore.make_permit();
            permit.set_max_result_size(max_size);
            auto fresh = tests::read_data_page(_replicas[replica], query_schema, std::move(permit), cmd, opts, {range}, {}, std::move(fresh_accounter),
                    tombstone_gc_state::no_gc(), {}, nullptr).get();
            const auto& pos = result->wire_position();
            const auto& fresh_pos = fresh->wire_position();
            const bool same_position = bool(result->frontier()) == bool(fresh->frontier())
                    && bool(pos) == bool(fresh_pos) && (!pos || full_position::cmp(*query_schema, *pos, *fresh_pos) == 0);
            if (!(result->buf() == fresh->buf()) || !same_position || result->is_short_read() != fresh->is_short_read()
                    || result->digest() != fresh->digest()) {
                trace("  replica {} returns with its cached querier: {}, {}, {}", replica, result->pretty_printer(query_schema, cmd.slice),
                        describe(result->is_short_read()), describe_position(*query_schema, *result));
                trace("  replica {} returns with a new querier: {}, {}, {}", replica, fresh->pretty_printer(query_schema, cmd.slice),
                        describe(fresh->is_short_read()), describe_position(*query_schema, *fresh));
                violation("A page read with a cached querier differs from the page read with a new querier");
            }
        }
        oracle(replica).check_data(query_schema, cmd, opts, range, *result);
        if (opts.request != query::result_request::only_digest) {
            partition_rows_visitor visitor;
            query::result_view::consume(*result, cmd.slice, visitor);
            check_partition_row_limit(replica, cmd, visitor.max_rows);
        }
        return result;
    }

    // Reads a mutation page of `range` from `replica`, like
    // replica::database::query_mutations() and replica::table::mutation_query().
    // See read_data() for the querier cache.
    reconcilable_result read_mutations(size_t replica, schema_ptr query_schema, const query::read_command& coordinator_cmd, const dht::partition_range& range) {
        const auto replica_cmd = command_on_replica(replica, coordinator_cmd);
        const auto& cmd = *replica_cmd;
        const auto max_size = cmd.max_result_size.value();
        const auto short_read_allowed = query::short_read(cmd.slice.options.contains<query::partition_slice::option::allow_short_read>());
        auto accounter = _limiter.new_mutation_read(max_size, short_read_allowed).get();
        auto* cache = querier_cache_of(replica, cmd);
        std::optional<replica::querier> saved;
        if (cache && !cmd.is_first_page) {
            saved = cache->lookup_mutation_querier(cmd.query_uuid, *query_schema, range, cmd.slice, _semaphore.semaphore(), {}, db::no_timeout);
            trace_lookup(replica, saved);
        }
        const bool reused = bool(saved);
        auto reply = with_saved_querier(saved, [&] {
            auto permit = saved ? saved->permit() : _semaphore.make_permit();
            permit.set_max_result_size(max_size);
            auto result = tests::read_mutation_page(_replicas[replica], query_schema, std::move(permit), cmd, range, {}, std::move(accounter),
                    tombstone_gc_state::no_gc(), {}, cache ? &saved : nullptr).get();
            if (cache && saved) {
                cache->insert_mutation_querier(cmd.query_uuid, std::move(*saved), {});
            }
            return result;
        });
        if (reused) {
            // A cached querier must not change what a page returns.
            auto permit = _semaphore.make_permit();
            permit.set_max_result_size(max_size);
            auto fresh = tests::read_mutation_page(_replicas[replica], query_schema, std::move(permit), cmd, range, {},
                    _limiter.new_mutation_read(max_size, short_read_allowed).get(), tombstone_gc_state::no_gc(), {}, nullptr).get();
            const auto frontier = reply.frontier();
            const auto fresh_frontier = fresh.frontier();
            const bool same_frontier = bool(frontier) == bool(fresh_frontier) && (!frontier || frontier->equal(*query_schema, *fresh_frontier));
            const auto skips = skips_of(reply);
            const auto fresh_skips = skips_of(fresh);
            const bool same_skips = std::ranges::equal(skips, fresh_skips, [&] (const full_position& a, const full_position& b) {
                return full_position::cmp(*query_schema, a, b) == 0;
            });
            if (!(reply == fresh) || reply.row_count() != fresh.row_count() || reply.is_short_read() != fresh.is_short_read()
                    || !same_frontier || !same_skips) {
                trace("  replica {} returns with its cached querier: {}", replica, reply.pretty_printer(query_schema));
                trace("  replica {} returns with a new querier: {}", replica, fresh.pretty_printer(query_schema));
                violation("A page read with a cached querier differs from the page read with a new querier");
            }
        }
        oracle(replica).check_mutations(query_schema, cmd, range, reply);
        uint64_t max_rows = 0;
        for (const auto& p : reply.partitions()) {
            max_rows = std::max<uint64_t>(max_rows, p.row_count());
        }
        check_partition_row_limit(replica, cmd, max_rows);
        if (legacy_format(replica, coordinator_cmd)) {
            // Like handle_read(), the replica returns the mutations in the
            // legacy format, and the coordinator converts them back, like
            // make_mutation_data_request().
            auto legacy = reversed(make_foreign(make_lw_shared<reconcilable_result>(std::move(reply)))).get();
            auto received_legacy = received(replica, coordinator_cmd, std::move(*legacy));
            return std::move(*reversed(make_foreign(make_lw_shared<reconcilable_result>(std::move(received_legacy)))).get());
        }
        return received(replica, coordinator_cmd, std::move(reply));
    }

    // The limits of a reconciliation round, which decide its replies. Each
    // limit is clamped to one above the history's bound: higher limits read
    // the same rows, and one above the bound shows that the read reached the
    // end.
    struct round_limits {
        uint64_t rows;
        uint64_t partition_rows;
        uint64_t partitions;
        bool short_reads;
        auto operator<=>(const round_limits&) const = default;
    };

    round_limits limits_of(const query::read_command& cmd) const {
        return {
            std::min<uint64_t>(cmd.get_row_limit(), _bounds.rows + 1),
            std::min<uint64_t>(cmd.slice.partition_row_limit(), _bounds.partition_rows + 1),
            std::min<uint64_t>(cmd.partition_limit, _bounds.partitions + 1),
            cmd.slice.options.contains<query::partition_slice::option::allow_short_read>(),
        };
    }

    // Checks and counts the repair mutations of an accepted reconciled page,
    // and returns the number of them.
    size_t repair(const service::mutations_per_partition_key_map& repair_diffs) {
        size_t repairs = 0;
        for (const auto& [pk, diffs] : repair_diffs) {
            for (const auto& [host, diff] : diffs) {
                if (diff) {
                    ++repairs;
                    repair(replica_of(host), *diff);
                }
            }
        }
        _repair_mutations += repairs;
        return repairs;
    }

    // Reconciles the mutation pages of `range` from the replicas `targets`,
    // like abstract_read_executor::reconcile_by_frontiers().
    foreign_ptr<lw_shared_ptr<query::result>> reconcile_by_frontiers(schema_ptr query_schema, lw_shared_ptr<query::read_command> cmd,
            const dht::partition_range& range, const std::vector<size_t>& targets) {
        const auto& s = *query_schema;
        trace("  reconciling replicas {} by their frontiers, limit exponents {}/{}, row limit cap {}", fmt::join(targets, ", "),
                _limit_exponents.partition_row_limit, _limit_exponents.row_limit, _row_limit_cap);
        service::frontier_reconciliation reconciliation(query_schema, cmd, range, _limit_exponents, _row_limit_cap);
        // The replicas' contents do not change during a reconciliation,
        // because repairs apply only to an accepted page. A round's range,
        // slice and limits decide its replies. So a round which repeats them
        // gets the same replies as an earlier round, and the reconciliation
        // makes no progress.
        std::set<std::pair<std::string, round_limits>> seen;
        for (size_t round = 1;; ++round) {
            const auto& round_cmd = *reconciliation.round_command();
            const auto& round_range = reconciliation.round_range();
            if (!seen.emplace(fmt::format("{}, {}", describe(s, round_range), round_cmd.slice), limits_of(round_cmd)).second) {
                throw std::runtime_error(fmt::format("Reconciliation round {} repeats the range, slice and limits of an earlier round", round));
            }
            if (round > 1) {
                trace("  round {}: range {}, row limit {}, slice {}", round, describe(s, round_range), round_cmd.get_row_limit(), round_cmd.slice);
            }
            // A round may read more rows than the page needs, but not more
            // than the page may return.
            if (_page_rows_left && round_cmd.get_row_limit() > std::max(cmd->get_row_limit(), *_page_rows_left)) {
                violation("A reconciliation round's row limit exceeds the rows which the page may return");
            }
            std::vector<service::mutation_page_reply> replies;
            const auto failure = choose_page_failure(targets.size());
            for (auto i : targets) {
                if (failure == replies.size()) {
                    fail_page(fmt::format("round {} of the reconciliation", round));
                }
                auto reply = read_mutations(i, query_schema, round_cmd, round_range);
                trace("  round {}: replica {} mutations: {} partitions, {} rows, {}, frontier {}", round, i, reply.partitions().size(), reply.row_count(),
                        describe(reply.is_short_read()), describe(s, reply));
                replies.push_back({replica_id(i), make_foreign(make_lw_shared<reconcilable_result>(std::move(reply)))});
            }
            if (failure) {
                fail_page(fmt::format("round {} of the reconciliation", round));
            }
            // The reconciliation gets the replies in the order of their
            // arrival.
            shuffle(replies);
            auto page = reconciliation.add_round(std::move(replies)).get();
            if (page) {
                const auto repairs = repair(page->repair_diffs);
                const auto suggested = reconciliation.suggested_limit_exponents();
                const auto describe_suggestion = [] (std::optional<uint8_t> e) { return e ? fmt::format("{}", *e) : std::string("none"); };
                trace("  round {}: accepted {} rows, {}, cursor {}, {} repair mutations, suggested limit exponents {}/{}", round,
                        page->result.row_count().value_or(0), describe(page->result.is_short_read()), describe(s, page->result.last_position()), repairs,
                        describe_suggestion(suggested.partition_row_limit), describe_suggestion(suggested.row_limit));
                _suggested_limit_exponents.merge(suggested);
                return make_foreign(make_lw_shared<query::result>(std::move(page->result)));
            }
        }
    }

    // Reconciles the mutation pages of `range` from the replicas `targets`,
    // like abstract_read_executor::reconcile().
    foreign_ptr<lw_shared_ptr<query::result>> reconcile(schema_ptr query_schema, lw_shared_ptr<query::read_command> cmd, const dht::partition_range& range,
            const std::vector<size_t>& targets) {
        if (_opts.read_frontiers) {
            return reconcile_by_frontiers(std::move(query_schema), std::move(cmd), range, targets);
        }
        const auto& s = *query_schema;
        trace("  reconciling replicas {}", fmt::join(targets, ", "));
        // The first round sends the client's command.
        auto round_cmd = cmd;
        // The replicas' contents do not change during a reconciliation,
        // because repairs apply only to an accepted page. So a round whose
        // limits repeat an earlier round's gets the same replies, and the
        // reconciliation makes no progress.
        std::set<round_limits> seen;
        for (size_t round = 1;; ++round) {
            if (!seen.insert(limits_of(*round_cmd)).second) {
                throw std::runtime_error(fmt::format("Reconciliation round {} repeats the limits of an earlier round", round));
            }
            service::prepare_mutation_read(*round_cmd, _opts.empty_replica_mutation_pages);
            std::vector<service::mutation_page_reply> replies;
            const auto failure = choose_page_failure(targets.size());
            for (auto i : targets) {
                if (failure == replies.size()) {
                    fail_page(fmt::format("round {} of the reconciliation", round));
                }
                auto reply = read_mutations(i, query_schema, *round_cmd, range);
                trace("  round {}: replica {} mutations: {} partitions, {} rows, {}, frontier {}", round, i, reply.partitions().size(), reply.row_count(),
                        describe(reply.is_short_read()), describe(s, reply));
                replies.push_back({replica_id(i), make_foreign(make_lw_shared<reconcilable_result>(std::move(reply)))});
            }
            if (failure) {
                fail_page(fmt::format("round {} of the reconciliation", round));
            }
            // The resolution gets the replies in the order of their arrival.
            shuffle(replies);
            auto resolution = service::resolve_mutation_page(query_schema, *cmd, *round_cmd, std::move(replies)).get();
            if (auto* page = std::get_if<service::accepted_mutation_page>(&resolution)) {
                const auto repairs = repair(page->repair_diffs);
                trace("  round {}: accepted {} rows, {}, cursor {}, {} repair mutations", round, page->result.row_count().value_or(0),
                        describe(page->result.is_short_read()), describe(s, page->result.last_position()), repairs);
                return make_foreign(make_lw_shared<query::result>(std::move(page->result)));
            }
            round_cmd = std::get<service::mutation_page_retry>(resolution).cmd;
            trace("  round {}: retry with row limit {}, per-partition limit {}, partition limit {}", round, round_cmd->get_row_limit(),
                    round_cmd->slice.partition_row_limit(), round_cmd->partition_limit);
        }
    }

    // The replicas of one read: the ones which count toward the consistency
    // level, and the ones which the coordinator contacts. Both are sorted.
    struct read_replicas {
        std::vector<size_t> cl;
        std::vector<size_t> contacted;

        bool counts_for_cl(size_t replica) const {
            return std::ranges::binary_search(cl, replica);
        }
    };

    // Chooses the replicas of a read. See read_options::rotating_replicas
    // and read_options::partial_contact. Without them, the first replicas
    // count toward the consistency level, and the read contacts all replicas.
    read_replicas choose_replicas() {
        const size_t block_for = _replicas.size() - _opts.extra_replicas;
        read_replicas r;
        auto all = std::views::iota(size_t(0), _replicas.size()) | std::ranges::to<std::vector>();
        r.cl.assign(all.begin(), all.begin() + block_for);
        r.contacted = all;
        if (!_replica_schedule) {
            return r;
        }
        if (_opts.rotating_replicas) {
            std::ranges::shuffle(all, *_replica_schedule);
            r.cl.assign(all.begin(), all.begin() + block_for);
            std::ranges::sort(r.cl);
        }
        if (_opts.partial_contact) {
            std::erase_if(r.contacted, [&] (size_t replica) { return !r.counts_for_cl(replica) && pick(*_replica_schedule, 3) == 0; });
        }
        if (_opts.rotating_replicas || _opts.partial_contact) {
            auto left_out = std::views::iota(size_t(0), _replicas.size())
                    | std::views::filter([&] (size_t replica) { return !std::ranges::binary_search(r.contacted, replica); })
                    | std::ranges::to<std::vector>();
            trace("  replicas {} count toward the consistency level; not contacted: {}", fmt::join(r.cl, ", "),
                    left_out.empty() ? std::string("none") : fmt::format("{}", fmt::join(left_out, ", ")));
        }
        return r;
    }

    // Reads `range` from the replicas, like abstract_read_executor::execute().
    //
    // Without rotating_replicas, the replicas which count toward the
    // consistency level are the first ones, and the extra replicas are the
    // last ones. All contacted replicas read their pages first. Their replies
    // then arrive in the order of the schedule. Some replies may arrive after
    // the consistency level is reached but before the decision runs.
    foreign_ptr<lw_shared_ptr<query::result>> read_range(schema_ptr query_schema, lw_shared_ptr<query::read_command> cmd, const dht::partition_range& range) {
        const auto& s = *query_schema;
        trace("range {}", describe(s, range));
        const auto replicas = choose_replicas();
        const size_t targets = replicas.contacted.size();
        const size_t block_for = replicas.cl.size();

        // A replica which counts toward the consistency level gets a data
        // request. Another replica may get one too, like with
        // always_speculating_read_executor.
        std::vector<bool> wants_data(_replicas.size());
        wants_data[replicas.cl[choose(block_for, 0)]] = true;
        if (targets > 1 && choose(2, 0)) {
            auto others = replicas.contacted
                    | std::views::filter([&] (size_t i) { return !wants_data[i]; })
                    | std::ranges::to<std::vector>();
            wants_data[others[choose(others.size(), 0)]] = true;
        }

        // The data requests also ask for a digest when there is more than one
        // replica, like abstract_read_executor::make_requests().
        const auto data_opts = targets > 1
                ? query::result_options{query::result_request::result_and_digest, digest_algorithm()}
                : query::result_options{query::result_request::only_result, query::digest_algorithm::none};
        struct first_round_reply {
            size_t replica;
            bool data;
            lw_shared_ptr<query::result> result;
        };
        std::vector<first_round_reply> first_round;
        // The request may fail before the consistency level is reached. The
        // replicas which read their pages before that keep their queriers.
        if (const auto failure = choose_page_failure(targets)) {
            auto readers = replicas.contacted;
            std::ranges::shuffle(readers, *_page_failure_schedule);
            readers.resize(*failure);
            for (auto i : readers) {
                trace("  replica {} reads its page", i);
                read_data(i, query_schema, *cmd, wants_data[i] ? data_opts : query::result_options::only_digest(digest_algorithm()), range);
            }
            fail_page("the request, before the consistency level is reached,");
        }
        for (auto i : replicas.contacted) {
            if (wants_data[i]) {
                auto data = received(i, *cmd, read_data(i, query_schema, *cmd, data_opts, range));
                trace("  replica {} data: {} rows, {}, {}", i, data->row_count().value_or(0), describe(data->is_short_read()),
                        describe_position(s, *data));
                first_round.push_back({i, true, std::move(data)});
            } else {
                auto digest = read_data(i, query_schema, *cmd, query::result_options::only_digest(digest_algorithm()), range);
                // Like storage_proxy::query_result_local_digest(), the reply
                // omits the short-read flag. Only the trace shows it. A
                // digest result does not count its rows.
                trace("  replica {} digest: {}, {}", i, describe(digest->is_short_read()), describe_position(s, *digest));
                first_round.push_back({i, false, std::move(digest)});
            }
        }
        shuffle(first_round);

        // The replies reach the consistency level when all replicas which
        // count toward it and a replica with a data request have replied.
        // The collector counts every reply, like storage_proxy, so it waits
        // for as many replies as that takes.
        size_t at_cl = 0;
        size_t cl_replies = 0;
        bool has_data = false;
        while (cl_replies < block_for || !has_data) {
            const auto& r = first_round[at_cl++];
            cl_replies += replicas.counts_for_cl(r.replica);
            has_data |= r.data;
        }
        service::foreground_reply_collector replies(query_schema, at_cl);
        replies.add_wait_targets(targets);
        auto decision = replies.has_cl().then([&] (exceptions::coordinator_result<service::digest_read_result> cl_result) {
            return service::decide_digest_page(s, *cmd, std::move(cl_result).value(), replies, _opts.empty_replica_pages, _opts.read_frontiers);
        });
        auto deliver = [&] (first_round_reply& r) {
            if (r.data) {
                replies.add_data(make_foreign(std::move(r.result)));
            } else {
                // Like storage_proxy::query_result_local_digest() and
                // abstract_read_executor::make_digest_requests(), the reply
                // carries the position of the wire, which the command tells
                // the meaning of.
                auto pos = r.result->wire_position();
                if (cmd->slice.options.contains<query::partition_slice::option::send_read_frontier>()) {
                    replies.add_digest(*r.result->digest(), r.result->last_modified(), std::nullopt, query::read_frontier{std::move(pos)});
                } else {
                    replies.add_digest(*r.result->digest(), r.result->last_modified(), std::move(pos), std::nullopt);
                }
            }
        };
        size_t delivered = 0;
        for (; delivered < at_cl; ++delivered) {
            deliver(first_round[delivered]);
        }
        // More replies may arrive before the continuation which decides the
        // page runs. The collector ignores them, like digest_read_resolver,
        // which stops at the consistency level. They only choose the
        // targets of one kind of reconciliation, see below. The decision
        // does not wait for the others.
        const size_t before_decision = at_cl + choose(targets - at_cl + 1, targets - at_cl);
        for (; delivered < before_decision; ++delivered) {
            deliver(first_round[delivered]);
        }
        trace("  replies from replicas {}; consistency level after {}, decision after {}",
                fmt::join(first_round | std::views::transform(&first_round_reply::replica), ", "), at_cl, delivered);

        auto page = decision.get();
        if (auto* accepted = std::get_if<service::accepted_digest_page>(&page)) {
            trace("  digests match, cursor {}", describe(s, accepted->result->last_position()));
            check_limits(*cmd, *accepted->result);
            return std::move(accepted->result);
        }
        trace("  digests differ, or the data reply is not enough");
        // The schedule chooses the targets of the reconciliation:
        // 0. All contacted replicas, like abstract_read_executor::reconcile().
        // 1. The replicas which replied before the decision, like a
        //    speculating executor, which reconciles its used_targets().
        // 2. The replicas which count toward the consistency level, like a
        //    LOCAL consistency level, which may leave out the replicas of
        //    other datacenters.
        std::vector<size_t> reconciliation_targets;
        switch (choose(3, 0)) {
        case 0:
            reconciliation_targets = replicas.contacted;
            break;
        case 1:
            reconciliation_targets = first_round | std::views::take(delivered) | std::views::transform(&first_round_reply::replica)
                    | std::ranges::to<std::vector>();
            std::ranges::sort(reconciliation_targets);
            break;
        default:
            reconciliation_targets = replicas.cl;
        }
        auto result = reconcile(query_schema, cmd, range, reconciliation_targets);
        check_limits(*cmd, *result);
        return result;
    }

    service::storage_proxy_coordinator_query_result finish(const schema& s, const query::read_command& cmd, foreign_ptr<lw_shared_ptr<query::result>> result) {
        result->ensure_counts();
        trace("result: {} partitions, {} rows, {}, cursor {}", *result->partition_count(), *result->row_count(), describe(result->is_short_read()),
                describe(s, result->last_position()));
        return service::make_non_serial_read_result(std::move(result), cmd, _suggested_limit_exponents);
    }

    // The PREPARE phase of a paxos round of a serial read of `range`, like
    // paxos_response_handler::prepare_ballot() and
    // paxos::paxos_state::prepare(), which replies with
    // paxos::make_prepare_read_reply(). A reply from a replica other than
    // the coordinator's own goes through the IDL. Returns the data which
    // the participants agree on, or null if they do not.
    foreign_ptr<lw_shared_ptr<query::result>> prepare(schema_ptr query_schema, const query::read_command& cmd, const dht::partition_range& range) {
        // The replicas which count toward the consistency level take part.
        const auto participants = choose_replicas().cl;
        // The closest participant returns data, and the others digests.
        const size_t data_replica = _local_replica && std::ranges::binary_search(participants, *_local_replica)
                ? *_local_replica : participants[choose(participants.size(), 0)];
        auto order = participants;
        shuffle(order);
        // The PREPARE phase may fail, like on a timeout. The participants
        // which read before that keep their queriers.
        const auto failure = choose_page_failure(participants.size());
        size_t reads = 0;
        service::prepare_reply_collector replies;
        for (auto i : order) {
            if (failure == reads++) {
                fail_page("the PREPARE phase");
            }
            // paxos_state::prepare() ignores a failed read, and its reply then
            // has neither data nor a digest.
            if (choose(2, 1) == 0) {
                trace("  PREPARE: replica {} fails its read", i);
                replies.add(*query_schema, std::nullopt, std::nullopt);
                continue;
            }
            const bool only_digest = i != data_replica;
            auto result = read_data(i, query_schema, cmd,
                    query::result_options{only_digest ? query::result_request::only_digest : query::result_request::result_and_digest, digest_algorithm()},
                    range);
            const auto is_short = result->is_short_read();
            auto reply = service::paxos::make_prepare_read_reply(std::move(result), only_digest);
            service::paxos::promise promise(std::nullopt, std::nullopt, std::move(reply.data_or_digest), std::move(reply.frontier));
            if (_local_replica != i) {
                promise = ser::deserialize_from_buffer(ser::serialize_to_buffer<bytes>(promise), std::type_identity<service::paxos::promise>());
            }
            if (auto* r = std::get_if<foreign_ptr<lw_shared_ptr<query::result>>>(&*promise.data_or_digest)) {
                trace("  PREPARE: replica {} data: {} rows, {}, {}", i, (*r)->row_count().value_or(0), describe((*r)->is_short_read()),
                        describe_position(*query_schema, **r));
            } else {
                trace("  PREPARE: replica {} digest: {}, {}", i, describe(is_short), describe(*query_schema, promise.frontier));
            }
            replies.add(*query_schema, std::move(promise.data_or_digest), std::move(promise.frontier));
        }
        if (failure) {
            fail_page("the PREPARE phase");
        }
        auto data = replies.take_values(*query_schema, cmd);
        if (!data) {
            trace("  PREPARE: no agreed data");
            return {};
        }
        trace("  PREPARE: the participants agree on the data: {} rows, {}, cursor {}", data->row_count().value_or(0), describe(data->is_short_read()),
                describe(*query_schema, data->last_position()));
        return data;
    }

    // A serial read, like storage_proxy::do_query_with_paxos() and
    // storage_proxy::cas(). Each paxos round reads the current values, and
    // proposes no change. A round whose proposal loses to a contending
    // round starts over, up to three rounds.
    service::storage_proxy_coordinator_query_result query_with_paxos(schema_ptr query_schema, lw_shared_ptr<query::read_command> cmd,
            dht::partition_range_vector ranges) {
        if (ranges.size() != 1 || !query::is_single_partition(ranges.front())) {
            throw std::runtime_error("A serial read must read one partition");
        }
        const auto& range = ranges.front();
        service::prepare_serial_read(*cmd, _opts.read_frontiers);
        service::serial_read_request request;
        service::storage_proxy_cas_result cas_result;
        cdc::per_request_options cdc_opts;
        for (size_t round = 1;; ++round) {
            trace("paxos round {}: command: row limit {}, slice {}", round, cmd->get_row_limit(), cmd->slice);
            auto prefetched = prepare(query_schema, *cmd, range);
            auto values = service::read_cas_values(std::move(prefetched), *cmd, [&] (lw_shared_ptr<query::read_command> read_cmd) {
                return seastar::async([&, read_cmd = std::move(read_cmd)] () mutable {
                    trace("paxos round {}: reading the current values", round);
                    return query_non_serial(query_schema, std::move(read_cmd), {range});
                });
            }, cas_result).get();
            request.apply(std::move(values), cmd->slice, api::new_timestamp(), cdc_opts);
            if (round < 3 && choose(2, 0) == 1) {
                trace("paxos round {}: the proposal loses to a contending round", round);
                continue;
            }
            return request.take_result(cas_result);
        }
    }

    // Like storage_proxy::do_query(), query_singular() and
    // query_partition_key_range(), for a read which is not serial. A scan
    // splits only at the vnode boundaries of the schedule.
    service::storage_proxy_coordinator_query_result query_non_serial(schema_ptr query_schema, lw_shared_ptr<query::read_command> cmd,
            dht::partition_range_vector ranges) {
        _limit_exponents = _query_limit_exponents;
        _row_limit_cap = _query_row_limit_cap;
        _suggested_limit_exponents = {};
        service::prepare_non_serial_read(*cmd, _opts.read_frontiers);
        const auto& slice = cmd->slice;
        trace("command: row limit {}, partition limit {}, {}, slice {}", cmd->get_row_limit(), cmd->partition_limit,
                slice.options.contains<query::partition_slice::option::allow_short_read>() ? "short reads allowed" : "no short reads", slice);

        if (query::is_single_partition(ranges.front())) {
            if (!std::ranges::all_of(ranges, &dht::partition_range::is_singular)) {
                throw std::runtime_error("mixed singular and non singular range are not supported");
            }
            query::result_merger merger(cmd->get_row_limit(), cmd->partition_limit);
            for (const auto& range : ranges) {
                merger(read_range(query_schema, cmd, range));
            }
            return finish(*query_schema, *cmd, merger.get());
        }

        // query_partition_key_range() splits the ranges at vnode boundaries.
        // query_partition_key_range_concurrent() reads them in rounds of
        // growing concurrency, with the remaining limits.
        if (!_split_tokens.empty()) {
            trace("scan split at tokens {}, {}", fmt::join(_split_tokens | std::views::transform(&dht::token::raw), ", "),
                    _merge_ranges ? "merging contiguous ranges" : "without merging ranges");
        }
        const auto row_limit = cmd->get_row_limit();
        const auto partition_limit = cmd->partition_limit;
        auto remaining_rows = row_limit;
        auto remaining_partitions = partition_limit;
        query_ranges_to_vnodes_generator ranges_to_vnodes(std::make_unique<fixed_token_splitter>(_split_tokens), query_schema, std::move(ranges),
                _split_tokens.empty());
        std::vector<foreign_ptr<lw_shared_ptr<query::result>>> results;
        size_t concurrency = 1;
        for (;;) {
            auto round = ranges_to_vnodes(concurrency);
            concurrency = std::max(size_t(1), round.size());
            if (_merge_ranges) {
                round = merge_contiguous(*query_schema, std::move(round));
            }
            query::result_merger round_merger(cmd->get_row_limit(), cmd->partition_limit);
            for (const auto& range : round) {
                round_merger(read_range(query_schema, cmd, range));
            }
            auto result = round_merger.get();
            result->ensure_counts();
            remaining_rows -= result->row_count().value();
            _row_limit_cap -= std::min(_row_limit_cap, result->row_count().value());
            if (_page_rows_left) {
                *_page_rows_left -= std::min(*_page_rows_left, result->row_count().value());
            }
            remaining_partitions -= result->partition_count().value();
            // Like storage_proxy, stop after a short round: the merger drops
            // the results after a short one.
            const bool short_read = bool(result->is_short_read());
            results.push_back(std::move(result));
            if (ranges_to_vnodes.empty() || !remaining_rows || !remaining_partitions || short_read) {
                break;
            }
            cmd->set_row_limit(remaining_rows);
            cmd->partition_limit = remaining_partitions;
            concurrency *= 2;
        }
        query::result_merger merger(row_limit, partition_limit);
        for (auto& r : results) {
            merger(std::move(r));
        }
        return finish(*query_schema, *cmd, merger.get());
    }

    // Like storage_proxy::do_query().
    query_result do_query(schema_ptr query_schema, lw_shared_ptr<query::read_command> cmd, dht::partition_range_vector ranges) {
        // A replica may evict one or all of its cached queriers between
        // pages, as when it needs their memory.
        for (size_t i = 0; i < _caches.size(); ++i) {
            size_t evicted = 0;
            switch (choose(3, 0)) {
            case 1:
                evicted += _caches[i]->evict_one().get();
                break;
            case 2:
                while (_caches[i]->evict_one().get()) {
                    ++evicted;
                }
                break;
            }
            if (evicted) {
                trace("replica {} evicted {} cached queriers", i, evicted);
            }
        }
        const auto& slice = cmd->slice;
        if (ranges.empty() || (slice.default_row_ranges().empty() && !slice.get_specific_ranges())) {
            trace("nothing to read");
            return service::storage_proxy_coordinator_query_result(make_foreign(make_lw_shared<query::result>()));
        }
        if (_opts.page_size_in_bytes) {
            const auto configured = cmd->max_result_size.value();
            cmd->max_result_size = query::max_result_size(configured.soft_limit, configured.hard_limit, *_opts.page_size_in_bytes);
        }
        // Like storage_proxy::get_tombstone_limit(), which gives the statement
        // the configured limit only when empty_replica_pages is enabled.
        if (!_opts.empty_replica_pages) {
            cmd->tombstone_limit = static_cast<uint64_t>(query::tombstone_limit::max);
        } else if (_opts.tombstone_limit) {
            cmd->tombstone_limit = *_opts.tombstone_limit;
        }
        if (_opts.serial) {
            return query_with_paxos(std::move(query_schema), std::move(cmd), std::move(ranges));
        }
        return query_non_serial(std::move(query_schema), std::move(cmd), std::move(ranges));
    }

public:
    coordinator(schema_ptr s, std::vector<lw_shared_ptr<utils::chunked_vector<mutation>>> contents, utils::chunked_vector<mutation> merged,
            gc_clock::time_point query_time, const read_options& opts, history_bounds bounds, bool filtering)
        : _schema(std::move(s))
        , _contents(std::move(contents))
        , _replicas(_contents
                | std::views::transform([] (const lw_shared_ptr<utils::chunked_vector<mutation>>& c) { return make_source(c); })
                | std::ranges::to<std::vector>())
        , _merged(std::move(merged))
        , _query_time(query_time)
        , _opts(opts)
        , _bounds(bounds)
        , _filtering(filtering)
    {
        if (_opts.schedule_seed) {
            _schedule.emplace(*_opts.schedule_seed);
            _page_failure_schedule.emplace(*_opts.schedule_seed ^ 0x7f4a7c15);
            _replica_schedule.emplace(*_opts.schedule_seed ^ 0x85ebca6b);
            _coordinator_schedule.emplace(*_opts.schedule_seed ^ 0xc2b2ae35);
            draw_coordinator(*_schedule);
        } else {
            // Without a schedule, scans do not split, as in a keyspace whose
            // replicas do not depend on the token, and the coordinator runs
            // on replica 0.
            _local_replica = 0;
        }
        if (_opts.querier_cache) {
            for (size_t i = 0; i < _replicas.size(); ++i) {
                // Entries do not expire during a run.
                _caches.push_back(std::make_unique<replica::querier_cache>([] (const reader_concurrency_semaphore&) { return true; },
                        std::chrono::hours(24)));
            }
        }
    }

    // Closes the cached queriers. Must be called before the coordinator is
    // destroyed. Stops every cache, and then throws the first failure, if
    // any.
    void stop() {
        std::exception_ptr ex;
        for (auto& cache : _caches) {
            try {
                cache->stop().get();
            } catch (...) {
                if (!ex) {
                    ex = std::current_exception();
                }
            }
        }
        if (ex) {
            std::rethrow_exception(std::move(ex));
        }
    }

    // `limit_exponents` and `row_limit_cap` are the exponents of the limits
    // of the reconciliations and the largest row limit of their rounds, from
    // storage_proxy_coordinator_query_options.
    future<query_result> query(schema_ptr query_schema, lw_shared_ptr<query::read_command> cmd, dht::partition_range_vector ranges,
            service::reconciliation_limit_exponents limit_exponents, uint64_t row_limit_cap) {
        return seastar::async([this, query_schema = std::move(query_schema), cmd = std::move(cmd), ranges = std::move(ranges), limit_exponents,
                row_limit_cap] () mutable {
            _query_limit_exponents = limit_exponents;
            _query_row_limit_cap = row_limit_cap;
            if (_opts.changing_coordinator && _coordinator_schedule) {
                draw_coordinator(*_coordinator_schedule);
                trace("another coordinator serves the read, on {}", _local_replica ? fmt::format("replica {}", *_local_replica) : std::string("no replica"));
            }
            // The filtering pager of an old coordinator sets the
            // per-partition limit to the page size, which is the row limit of
            // its commands, also for DISTINCT.
            if (_opts.old_coordinator && _filtering && cmd->slice.options.contains<query::partition_slice::option::distinct>()) {
                cmd->slice.set_partition_row_limit(cmd->get_row_limit());
            }
            // The pager allows short reads, and an unpaged read does not.
            const bool paged = _opts.page_size > 0 && cmd->slice.options.contains<query::partition_slice::option::allow_short_read>();
            _page_rows_left = paged ? std::optional<uint64_t>(_opts.page_size) : std::nullopt;
            return do_query(std::move(query_schema), std::move(cmd), std::move(ranges));
        });
    }

    std::vector<std::string> take_trace() {
        return _log.take_trace();
    }

    // Sets whether the reads of the next attempt of a page may fail it. See
    // read_options::client_retries.
    void allow_page_failures(bool allowed) {
        _page_failures_allowed = allowed;
    }

    // Whether a read failed the last attempt of a page. Resets the answer.
    bool take_page_failure() {
        return std::exchange(_page_failed, false);
    }

    // Enables every cluster feature, and makes the coordinator current. See
    // read_options::upgrade_at_page.
    void upgrade() {
        if (!_opts.read_frontiers) {
            trace("the cluster enables every feature");
        }
        _opts.empty_replica_pages = true;
        _opts.empty_replica_mutation_pages = true;
        _opts.native_reverse_queries = true;
        _opts.read_frontiers = true;
        _opts.old_coordinator = false;
    }

    bool read_frontiers() const {
        return _opts.read_frontiers;
    }

    size_t repair_mutations() const {
        return _repair_mutations;
    }

    size_t querier_lookups() const {
        return _querier_lookups;
    }

    size_t reused_queriers() const {
        return _reused_queriers;
    }

    std::vector<std::string> take_violations() {
        return _log.take_violations();
    }
};

// The CQL statement which the harness prepares for `q`. CQL cannot ask for
// static content, so harness::run() sets that option on the read command.
std::string statement_of(read_model::select_query q, std::string_view ks, std::string_view cf) {
    q.static_content = false;
    return read_model::to_cql(q, ks, cf);
}

// A bound on the number of pages of a query of `h`. Each page returns a row
// or moves past a fragment of the replicas' mutations, so the number of
// fragments bounds the number of pages. The bound is a generous upper bound
// on the number of fragments: each write adds at most two, and each
// partition at most three.
size_t max_pages_of(const read_model::history& h) {
    std::set<int32_t> pks;
    for (const auto& op : h) {
        pks.insert(pk_of(op));
    }
    return 2 * (2 * h.size() + 3 * pks.size()) + 10;
}

// `inner` with the option always_return_static_content set on its read
// command. CQL cannot ask for static content, so the option is set on the
// read command, as by a caller of storage_proxy which asks for it.
service::pager::query_function asking_for_static_content(service::pager::query_function inner) {
    return [inner = std::move(inner)] (service::storage_proxy& proxy, schema_ptr query_schema, lw_shared_ptr<query::read_command> cmd, auto&&... args) {
        cmd->slice.options.set<query::partition_slice::option::always_return_static_content>();
        return inner(proxy, std::move(query_schema), std::move(cmd), std::forward<decltype(args)>(args)...);
    };
}

// A prepared statement of a query, and the names of its bound values.
struct prepared_select {
    ::shared_ptr<cql3::statements::select_statement> statement;
    std::vector<lw_shared_ptr<cql3::column_specification>> bound_names;
};

// Prepares the statement of statement_of() for `q`.
prepared_select prepare_select(cql_test_env& env, const read_model::select_query& q, std::string_view ks, std::string_view cf) {
    auto id = env.prepare(statement_of(q, ks, cf)).get();
    auto prepared = env.local_qp().get_prepared(id);
    if (!prepared) {
        throw std::runtime_error(fmt::format("The statement of {} is not prepared", q));
    }
    return {dynamic_pointer_cast<cql3::statements::select_statement>(prepared->statement), prepared->bound_names};
}

// The message of `ex`, a failure of page `page`, and whether it is an
// internal error. An internal error carries a backtrace, whose addresses
// depend on the build. The kind of a failure must not, so the message omits
// the backtrace.
std::pair<std::string, bool> describe_page_failure(std::exception_ptr ex, size_t page) {
    auto what = fmt::format("{}", ex);
    const auto backtrace = what.find(" Backtrace:");
    if (backtrace != std::string::npos) {
        what.replace(backtrace, std::string::npos, ")");
    }
    return {fmt::format("Page {} failed: {}", page, what), backtrace != std::string::npos};
}

// The pages of `o`, with their traces, for a report.
std::string describe_pages(const outcome& o) {
    std::string out;
    for (size_t i = 0; i < o.pages.size(); ++i) {
        out += fmt::format("Page {}: {}\n", i, o.pages[i].rows);
        for (const auto& line : o.pages[i].trace) {
            out += fmt::format("  {}\n", line);
        }
    }
    return out;
}

// The querier lookups of all shards' querier caches so far, and the ones
// which reused a querier.
std::pair<uint64_t, uint64_t> querier_lookups_of(sharded<replica::database>& db) {
    return map_reduce(std::views::iota(0u, smp::count), [&db] (unsigned shard) {
        return db.invoke_on(shard, [] (replica::database& local_db) {
            const auto& stats = local_db.get_querier_cache_stats();
            return std::pair<uint64_t, uint64_t>(stats.lookups, stats.lookups - stats.misses - stats.drops);
        });
    }, std::pair<uint64_t, uint64_t>(), [] (std::pair<uint64_t, uint64_t> a, std::pair<uint64_t, uint64_t> b) {
        return std::pair(a.first + b.first, a.second + b.second);
    }).get();
}

// The shard of the node of `env` which owns `token` of table `s`, with vnodes
// or with tablets.
unsigned shard_of_token(cql_test_env& env, const schema& s, dht::token token) {
    return env.local_db().find_column_family(s.id()).get_effective_replication_map()->get_sharder(s).shard_for_reads(token);
}

// The coordinator of the reads of a database_table. Its only replica is the
// node of the cql_test_env, which it reads from like
// storage_proxy::query_result_local() and
// storage_proxy::query_mutations_locally(). Its query() replaces
// storage_proxy::query_result().
class database_coordinator {
    cql_test_env& _env;
    schema_ptr _schema;
    const utils::chunked_vector<mutation>& _contents;
    const database_read_options& _opts;
    tests::reader_concurrency_semaphore_wrapper _semaphore;
    run_log _log;
    // The exponents of the limits of the reconciliations of the current read,
    // the largest row limit of their rounds, and the largest exponents which
    // they suggest, like storage_proxy::query_singular().
    service::reconciliation_limit_exponents _limit_exponents;
    uint64_t _row_limit_cap = query::max_rows;
    service::suggested_reconciliation_limit_exponents _suggested_limit_exponents;

    // More rounds than a reconciliation of one replica needs.
    static constexpr size_t max_reconciliation_rounds = 100;

    frontier_oracle oracle() {
        return frontier_oracle(*_schema, _contents, 0, true, _semaphore, _log);
    }

    // The shard which owns all of `range`, if one does. Like
    // storage_proxy::query_result_local() and query_mutations_locally(),
    // the replica reads such a range on that shard, and other ranges on all
    // shards. With tablets, every range which a scan reads lies in one
    // tablet, so one shard owns it.
    std::optional<shard_id> single_shard_of(const schema& s, const dht::partition_range& range) const {
        const auto erm = _env.local_db().find_column_family(s.id()).get_effective_replication_map();
        return dht::is_single_shard(erm->get_sharder(s), s, range);
    }

    // `cmd` as the replica executes it for a read with `opts`, like
    // storage_proxy::query_result_local().
    static query::read_command with_options(const query::read_command& cmd, query::result_options opts) {
        auto with_opts = cmd;
        with_opts.slice.options.set_if<query::partition_slice::option::with_digest>(opts.request != query::result_request::only_result);
        return with_opts;
    }

    // Reads a mutation page of `range`, and checks it.
    foreign_ptr<lw_shared_ptr<reconcilable_result>> read_mutations(const schema_ptr& query_schema, const query::read_command& cmd,
            const dht::partition_range& range) {
        const auto reused_before = querier_lookups_of(_env.db()).second;
        const auto shard = single_shard_of(*query_schema, range);
        foreign_ptr<lw_shared_ptr<reconcilable_result>> reply;
        if (shard) {
            reply = _env.db().invoke_on(*shard, [gs = global_schema_ptr(query_schema), &cmd, &range] (replica::database& db)
                    -> future<foreign_ptr<lw_shared_ptr<reconcilable_result>>> {
                auto [result, hit_rate] = co_await db.query_mutations(co_await gs.get(db::no_timeout), cmd, range, nullptr, db::no_timeout);
                co_return make_foreign(make_lw_shared<reconcilable_result>(std::move(result)));
            }).get();
        } else {
            reply = std::get<0>(replica::query_mutations_on_all_shards(_env.db(), query_schema, cmd, {range}, nullptr, db::no_timeout).get());
        }
        _log.trace("  mutations: {} partitions, {} rows, {}, frontier {}", reply->partitions().size(), reply->row_count(), describe(reply->is_short_read()),
                describe(*query_schema, *reply));
        oracle().check_mutations(query_schema, cmd, range, *reply, querier_lookups_of(_env.db()).second > reused_before, !shard);
        return reply;
    }

    // Reads a data or digest page of `range` with `opts`, and checks it.
    foreign_ptr<lw_shared_ptr<query::result>> read_data(const schema_ptr& query_schema, const query::read_command& coordinator_cmd,
            query::result_options opts, const dht::partition_range& range) {
        const auto cmd = with_options(coordinator_cmd, opts);
        const auto reused_before = querier_lookups_of(_env.db()).second;
        const auto shard = single_shard_of(*query_schema, range);
        foreign_ptr<lw_shared_ptr<query::result>> reply;
        if (shard) {
            reply = _env.db().invoke_on(*shard, [gs = global_schema_ptr(query_schema), &cmd, &range, opts] (replica::database& db)
                    -> future<foreign_ptr<lw_shared_ptr<query::result>>> {
                auto [result, hit_rate] = co_await db.query(co_await gs.get(db::no_timeout), cmd, opts, {range}, nullptr, db::no_timeout);
                co_return make_foreign(std::move(result));
            }).get();
        } else if (!_opts.scan_mutations) {
            reply = std::get<0>(replica::query_data_on_all_shards(_env.db(), query_schema, cmd, {range}, opts, nullptr, db::no_timeout).get());
        } else {
            // Like storage_proxy::query_nonsingular_data_locally().
            auto mutations = read_mutations(query_schema, cmd, range);
            auto data = to_data_query_result(*mutations, query_schema, cmd.slice, cmd.get_row_limit(), cmd.partition_limit, opts).get();
            if (auto frontier = mutations->frontier()) {
                data.set_frontier(std::move(frontier));
            }
            reply = make_foreign(make_lw_shared<query::result>(std::move(data)));
        }
        if (opts.request == query::result_request::only_digest) {
            _log.trace("  digest: {}, {}", describe(reply->is_short_read()), describe_position(*query_schema, *reply));
        } else {
            _log.trace("  data: {} rows, {}, {}", reply->row_count().value_or(0), describe(reply->is_short_read()),
                    describe_position(*query_schema, *reply));
        }
        oracle().check_data(query_schema, cmd, opts, range, *reply, querier_lookups_of(_env.db()).second > reused_before, !shard);
        return reply;
    }

    // Reconciles the mutation pages of `range` from the replica, like
    // abstract_read_executor::reconcile_by_frontiers(). A reconciliation of
    // one replica ends after its first round, unless the replica's reply
    // leaves the page undecided.
    foreign_ptr<lw_shared_ptr<query::result>> reconcile(const schema_ptr& query_schema, lw_shared_ptr<query::read_command> cmd,
            const dht::partition_range& range) {
        const auto& s = *query_schema;
        _log.trace("  reconciling, limit exponents {}/{}, row limit cap {}", _limit_exponents.partition_row_limit, _limit_exponents.row_limit,
                _row_limit_cap);
        service::frontier_reconciliation reconciliation(query_schema, cmd, range, _limit_exponents, _row_limit_cap);
        for (size_t round = 1; round <= max_reconciliation_rounds; ++round) {
            const auto& round_cmd = *reconciliation.round_command();
            const auto& round_range = reconciliation.round_range();
            _log.trace("  round {}: range {}, row limit {}, slice {}", round, describe(s, round_range), round_cmd.get_row_limit(), round_cmd.slice);
            auto reply = read_mutations(query_schema, round_cmd, round_range);
            std::vector<service::mutation_page_reply> replies;
            replies.push_back({replica_id(0), make_foreign(make_lw_shared<reconcilable_result>(through_the_wire(round_cmd, *reply)))});
            auto page = reconciliation.add_round(std::move(replies)).get();
            if (page) {
                if (std::ranges::any_of(page->repair_diffs | std::views::values, [] (const auto& diffs) {
                    return std::ranges::any_of(diffs | std::views::values, [] (const auto& diff) { return bool(diff); });
                })) {
                    _log.violation("A reconciliation of one replica repairs it");
                }
                _log.trace("  round {}: accepted {} rows, {}, cursor {}", round, page->result.row_count().value_or(0),
                        describe(page->result.is_short_read()), describe(s, page->result.last_position()));
                _suggested_limit_exponents.merge(reconciliation.suggested_limit_exponents());
                return make_foreign(make_lw_shared<query::result>(std::move(page->result)));
            }
        }
        throw std::runtime_error(fmt::format("The reconciliation did not end after {} rounds", max_reconciliation_rounds));
    }

    // Reads `range` from the replica, like abstract_read_executor::execute()
    // with one replica.
    foreign_ptr<lw_shared_ptr<query::result>> read_range(const schema_ptr& query_schema, lw_shared_ptr<query::read_command> cmd,
            const dht::partition_range& range) {
        const auto& s = *query_schema;
        _log.trace("range {}", describe(s, range));
        const auto opts = _opts.with_digest
                ? query::result_options{query::result_request::result_and_digest, query::digest_algorithm::xxHash_v2}
                : query::result_options::only_result();
        auto reply = read_data(query_schema, *cmd, opts, range);
        if (_opts.extra_reads) {
            auto stateless = *cmd;
            stateless.query_uuid = query_id::create_null_id();
            read_data(query_schema, stateless, query::result_options::only_digest(query::digest_algorithm::xxHash_v2), range);
            read_mutations(query_schema, stateless, range);
        }
        service::foreground_reply_collector replies(query_schema, 1);
        replies.add_wait_targets(1);
        auto decision = replies.has_cl().then([&] (exceptions::coordinator_result<service::digest_read_result> cl_result) {
            return service::decide_digest_page(s, *cmd, std::move(cl_result).value(), replies, true, true);
        });
        // The coordinator receives the reply from another node.
        replies.add_data(make_foreign(make_lw_shared<query::result>(through_the_wire(*cmd, *reply))));
        auto page = decision.get();
        if (auto* accepted = std::get_if<service::accepted_digest_page>(&page)) {
            _log.trace("  accepted, cursor {}", describe(s, accepted->result->last_position()));
            return std::move(accepted->result);
        }
        _log.trace("  the data reply is not enough");
        return reconcile(query_schema, std::move(cmd), range);
    }

    service::storage_proxy_coordinator_query_result finish(const schema& s, const query::read_command& cmd, foreign_ptr<lw_shared_ptr<query::result>> result) {
        result->ensure_counts();
        _log.trace("result: {} partitions, {} rows, {}, cursor {}", *result->partition_count(), *result->row_count(), describe(result->is_short_read()),
                describe(s, result->last_position()));
        return service::make_non_serial_read_result(std::move(result), cmd, _suggested_limit_exponents);
    }

    // Like storage_proxy::do_query(), query_singular() and
    // query_partition_key_range() with one replica.
    query_result do_query(schema_ptr query_schema, lw_shared_ptr<query::read_command> cmd, dht::partition_range_vector ranges) {
        const auto& slice = cmd->slice;
        if (ranges.empty() || (slice.default_row_ranges().empty() && !slice.get_specific_ranges())) {
            _log.trace("nothing to read");
            return service::storage_proxy_coordinator_query_result(make_foreign(make_lw_shared<query::result>()));
        }
        if (_opts.page_size_in_bytes) {
            const auto configured = cmd->max_result_size.value();
            cmd->max_result_size = query::max_result_size(configured.soft_limit, configured.hard_limit, *_opts.page_size_in_bytes);
        }
        if (_opts.tombstone_limit) {
            cmd->tombstone_limit = *_opts.tombstone_limit;
        }
        service::prepare_non_serial_read(*cmd, true);
        _log.trace("command: row limit {}, partition limit {}, {}, slice {}", cmd->get_row_limit(), cmd->partition_limit,
                slice.options.contains<query::partition_slice::option::allow_short_read>() ? "short reads allowed" : "no short reads", slice);
        if (query::is_single_partition(ranges.front())) {
            query::result_merger merger(cmd->get_row_limit(), cmd->partition_limit);
            for (const auto& range : ranges) {
                merger(read_range(query_schema, cmd, range));
            }
            return finish(*query_schema, *cmd, merger.get());
        }
        // Like query_partition_key_range(), split the ranges at the
        // boundaries of the vnodes or tablets, and read them in rounds of
        // growing concurrency, with the remaining limits, like
        // query_partition_key_range_concurrent(). With vnodes, a round
        // merges its contiguous ranges, because the node owns all of them.
        const auto erm = _env.local_db().find_column_family(_schema->id()).get_effective_replication_map();
        const auto& strategy = erm->get_replication_strategy();
        query_ranges_to_vnodes_generator ranges_to_vnodes(erm->make_splitter(), query_schema, std::move(ranges),
                !strategy.natural_endpoints_depend_on_token());
        const auto row_limit = cmd->get_row_limit();
        const auto partition_limit = cmd->partition_limit;
        auto remaining_rows = row_limit;
        auto remaining_partitions = partition_limit;
        std::vector<foreign_ptr<lw_shared_ptr<query::result>>> results;
        size_t concurrency = 1;
        for (;;) {
            auto round = ranges_to_vnodes(concurrency);
            concurrency = std::max(size_t(1), round.size());
            if (!strategy.uses_tablets()) {
                round = merge_contiguous(*query_schema, std::move(round));
            }
            query::result_merger round_merger(cmd->get_row_limit(), cmd->partition_limit);
            for (const auto& range : round) {
                round_merger(read_range(query_schema, cmd, range));
            }
            auto result = round_merger.get();
            result->ensure_counts();
            remaining_rows -= result->row_count().value();
            _row_limit_cap -= std::min(_row_limit_cap, result->row_count().value());
            remaining_partitions -= result->partition_count().value();
            // Like storage_proxy, stop after a short round: the merger drops
            // the results after a short one.
            const bool short_read = bool(result->is_short_read());
            results.push_back(std::move(result));
            if (ranges_to_vnodes.empty() || !remaining_rows || !remaining_partitions || short_read) {
                break;
            }
            cmd->set_row_limit(remaining_rows);
            cmd->partition_limit = remaining_partitions;
            concurrency *= 2;
        }
        query::result_merger merger(row_limit, partition_limit);
        for (auto& r : results) {
            merger(std::move(r));
        }
        return finish(*query_schema, *cmd, merger.get());
    }

public:
    database_coordinator(cql_test_env& env, schema_ptr s, const utils::chunked_vector<mutation>& contents, const database_read_options& opts)
        : _env(env)
        , _schema(std::move(s))
        , _contents(contents)
        , _opts(opts)
    { }

    // `limit_exponents` and `row_limit_cap` are the exponents of the limits
    // of the reconciliations and the largest row limit of their rounds, from
    // storage_proxy_coordinator_query_options.
    future<query_result> query(schema_ptr query_schema, lw_shared_ptr<query::read_command> cmd, dht::partition_range_vector ranges,
            service::reconciliation_limit_exponents limit_exponents, uint64_t row_limit_cap) {
        return seastar::async([this, query_schema = std::move(query_schema), cmd = std::move(cmd), ranges = std::move(ranges), limit_exponents,
                row_limit_cap] () mutable {
            _limit_exponents = limit_exponents;
            _row_limit_cap = row_limit_cap;
            _suggested_limit_exponents = {};
            return do_query(std::move(query_schema), std::move(cmd), std::move(ranges));
        });
    }

    std::vector<std::string> take_trace() {
        return _log.take_trace();
    }

    std::vector<std::string> take_violations() {
        return _log.take_violations();
    }
};

} // anonymous namespace

read_model::history complete_history(const placed_history& h) {
    return h | std::views::transform(&placed_operation::op) | std::ranges::to<read_model::history>();
}

placed_history on_replicas(const read_model::history& h, replica_set replicas) {
    return h | std::views::transform([replicas] (const read_model::operation& op) {
        return placed_operation{op, replicas};
    }) | std::ranges::to<placed_history>();
}

std::string describe(const placed_history& h) {
    auto ops = h | std::views::transform([] (const placed_operation& w) {
        return fmt::format("{{{}, {:#b}}}", read_model::describe(w.op), w.replicas.to_ulong());
    });
    return fmt::format("placed_history{{\n    {},\n}}", fmt::join(ops, ",\n    "));
}

contract contract_of(const read_options& opts) {
    if (opts.read_frontiers) {
        return contract::full;
    }
    return opts.upgrade_at_page ? contract::upgrade : contract::no_internal_error;
}

std::vector<answer_row> resumed_answer(const schema& s, const read_model::history& h, read_model::select_query q,
        const service::pager::paging_state* state) {
    if (!state) {
        return read_model::evaluate(s, h, q);
    }
    const auto per_partition_limit = q.per_partition_limit;
    q.limit.reset();
    q.per_partition_limit.reset();
    const auto rows = read_model::evaluate(s, h, q);
    const auto cursor_components = state->get_partition_key().explode(s);
    if (cursor_components.empty()) {
        throw std::invalid_argument("A paging state without a partition cannot be resumed");
    }
    const auto make_pk = [&] (int32_t pk) {
        return partition_key::from_single_value(s, int32_type->decompose(pk));
    };
    const int32_t cursor_pk = int_value(cursor_components.front());
    const auto cursor_dk = dht::decorate_key(s, make_pk(cursor_pk));
    const auto cursor_pos = state->get_position_in_partition();
    const bool pending = state->get_partition_row_pending();
    // See query_pager::continues_cursor_partition(). The rows of a DISTINCT
    // query have no clustering keys.
    const bool continues = cursor_pos.region() == partition_region::clustered && (!q.distinct || pending);
    // The cursor's position is in the order of the query, which is reversed
    // for a reversed query.
    const auto query_schema = q.reversed ? s.make_reversed() : s.shared_from_this();
    const position_in_partition::tri_compare pos_cmp(*query_schema);
    // The pager drops the ranges before the cursor's partition, in the order
    // of the query's partitions, see read_model::evaluate().
    const auto partition_cmp = [&] (int32_t pk) {
        return q.partitions ? pk <=> cursor_pk : dht::decorate_key(s, make_pk(pk)).tri_compare(s, cursor_dk);
    };
    std::vector<answer_row> resumed;
    std::optional<int32_t> partition;
    uint64_t partition_rows = 0;
    for (const auto& r : rows) {
        if (resumed.size() == state->get_remaining()) {
            break;
        }
        const auto order = partition_cmp(r.pk);
        if (order < 0 || (order == 0 && !continues)) {
            continue;
        }
        if (order == 0) {
            const bool after_cursor = r.ck
                    ? pos_cmp(position_in_partition::for_key(clustering_key::from_single_value(s, int32_type->decompose(*r.ck))), cursor_pos) > 0
                    : pending;
            if (!after_cursor) {
                continue;
            }
        }
        if (partition != r.pk) {
            partition = r.pk;
            partition_rows = order == 0 ? state->get_rows_fetched_for_last_partition() : 0;
        }
        if (per_partition_limit && partition_rows >= *per_partition_limit) {
            continue;
        }
        ++partition_rows;
        resumed.push_back(r);
    }
    return resumed;
}

std::vector<answer_row> expected_answer(const schema& s, const read_case& c, const outcome& o) {
    const auto h = complete_history(c.history);
    if (contract_of(c.options) == contract::upgrade) {
        return resumed_answer(s, h, c.query, o.upgrade_state.get());
    }
    return read_model::evaluate(s, h, c.query);
}

std::vector<std::string> check(const outcome& o, const std::vector<answer_row>& expected, contract ct) {
    std::vector<std::string> violations = o.coordinator_violations;
    if (ct == contract::no_internal_error || (ct == contract::upgrade && !o.upgraded_page)) {
        if (o.error && o.internal_error) {
            violations.push_back(*o.error);
        }
        return violations;
    }
    // The pages which the full contract checks, and the answer which they
    // must give.
    const size_t first_page = ct == contract::upgrade ? *o.upgraded_page : 0;
    const std::string_view answer = ct == contract::upgrade ? "the answer resumed at the upgrade" : "the complete answer";
    std::vector<answer_row> rows;
    for (size_t i = first_page; i < o.pages.size(); ++i) {
        rows.insert(rows.end(), o.pages[i].rows.begin(), o.pages[i].rows.end());
        if (rows.size() > expected.size() || !std::equal(rows.begin(), rows.end(), expected.begin())) {
            violations.push_back(fmt::format("After page {}, the rows are not a prefix of {}", i, answer));
            break;
        }
    }
    if (o.error) {
        violations.push_back(*o.error);
    } else if (!o.allowed_error && rows != expected) {
        violations.push_back(fmt::format("The rows of all pages differ from {}", answer));
    }
    return violations;
}

std::string describe(const read_case& c) {
    return fmt::format("read_case{{\n{},\n{},\n{},\n}}", describe(c.history), c.query, c.options);
}

std::string violation_kind(const std::vector<std::string>& violations) {
    return fmt::format("{}", fmt::join(violations, "; ")) | std::views::filter([] (char ch) {
        return !std::isdigit(static_cast<unsigned char>(ch));
    }) | std::ranges::to<std::string>();
}

std::string report(const read_case& c, const outcome& o, const std::vector<answer_row>& expected, const std::vector<std::string>& violations) {
    auto out = fmt::format("{}\n{}\n{}\nExpected: {}\nActual:   {}\n", fmt::join(violations, "\n"), describe(c),
            statement_of(c.query, "ks", "cf"), expected, o.rows);
    if (o.upgraded_page) {
        out += fmt::format("The cluster upgraded at page {}, which got the paging state: {}\n", *o.upgraded_page,
                o.upgrade_state ? describe(*read_model::make_schema(), *o.upgrade_state) : "none");
    }
    out += describe_pages(o);
    out += fmt::format("Repair mutations: {}", o.repair_mutations);
    return out;
}

harness::harness(cql_test_env& env, std::string_view ks, std::string_view cf)
    : _env(env)
    , _ks(ks)
    , _cf(cf)
{
    _env.execute_cql(read_model::create_table_statement(ks, cf)).get();
}

schema_ptr harness::schema() const {
    return _env.local_db().find_schema(sstring(_ks), sstring(_cf));
}

outcome harness::run(const read_case& c) {
    const auto& h = c.history;
    const auto& q = c.query;
    const auto& opts = c.options;
    if (opts.replica_count == 0 || opts.replica_count > max_replicas) {
        throw std::invalid_argument(fmt::format("Unsupported number of replicas: {}", opts.replica_count));
    }
    if (opts.empty_replica_mutation_pages && !opts.empty_replica_pages) {
        throw std::invalid_argument("A cluster which enables empty_replica_mutation_pages also enables empty_replica_pages");
    }
    if (opts.native_reverse_queries && !opts.empty_replica_mutation_pages) {
        throw std::invalid_argument("A cluster which enables native_reverse_queries also enables empty_replica_mutation_pages");
    }
    if (opts.read_frontiers && !opts.native_reverse_queries) {
        throw std::invalid_argument("A cluster which enables read_frontiers also enables native_reverse_queries");
    }
    if (opts.old_coordinator && opts.read_frontiers) {
        throw std::invalid_argument("A coordinator older than read_frontiers runs in a cluster which does not enable read_frontiers");
    }
    if (opts.serial && !(q.partitions && q.partitions->size() == 1)) {
        throw std::invalid_argument("A serial read must read one partition");
    }
    if (opts.apply_repairs && opts.querier_cache) {
        throw std::invalid_argument("A case which applies repairs cannot keep queriers, because a cached querier reads the contents from before a repair");
    }
    if (opts.extra_replicas >= opts.replica_count) {
        throw std::invalid_argument(fmt::format("Some of the {} replicas must count toward the consistency level", opts.replica_count));
    }
    if (opts.upgrade_at_page && opts.read_frontiers) {
        throw std::invalid_argument("Only a cluster which does not enable read_frontiers can enable features during the query");
    }
    const auto all_replicas = first_replicas(opts.replica_count);
    const auto cl_replicas = first_replicas(opts.replica_count - opts.extra_replicas);
    for (const auto& w : h) {
        if (w.replicas.none() || (w.replicas & ~all_replicas).any()) {
            throw std::invalid_argument(fmt::format("A write must be on some of the {} replicas: {}", opts.replica_count, read_model::describe(w.op)));
        }
        if ((w.replicas & cl_replicas).none()) {
            throw std::invalid_argument(fmt::format("A write on an extra replica must also be on a replica which counts toward the consistency level: {}",
                    read_model::describe(w.op)));
        }
        if (opts.rotating_replicas && w.replicas.count() <= opts.extra_replicas) {
            throw std::invalid_argument(fmt::format("With rotating_replicas, a write must be on more replicas than the {} extra ones: {}",
                    opts.extra_replicas, read_model::describe(w.op)));
        }
    }
    read_model::validate(complete_history(h));
    if (q.static_content && opts.page_size != 0) {
        throw std::invalid_argument("A read which asks for static content must be unpaged");
    }

    auto s = schema();
    // Values with a TTL expire relative to this time. The statement reads a
    // little later.
    const auto query_time = gc_clock::now();
    std::vector<lw_shared_ptr<utils::chunked_vector<mutation>>> contents;
    for (size_t i = 0; i < opts.replica_count; ++i) {
        read_model::history part;
        for (const auto& w : h) {
            if (w.replicas.test(i)) {
                part.push_back(w.op);
            }
        }
        contents.push_back(make_lw_shared(read_model::to_mutations(s, part, query_time)));
    }
    const size_t max_pages = max_pages_of(complete_history(h));

    coordinator coord(s, std::move(contents), read_model::to_mutations(s, complete_history(h), query_time), query_time, opts,
            bounds_of(h), !q.filter.empty());
    // Runs only if the run fails. A failure to stop then ends the process,
    // because a deferred action cannot throw. A run which succeeds stops the
    // coordinator itself, so that the failure reaches the test.
    auto stop_coordinator = defer([&coord] () noexcept { coord.stop(); });
    // The number of reads for the current page. For an unpaged query with a
    // filter, the statement pages internally until the pager is exhausted.
    // One page of the client can then make many reads. max_pages bounds
    // them too.
    size_t reads = 0;
    service::pager::query_function query_function = [&coord, &reads, max_pages] (service::storage_proxy&, schema_ptr query_schema,
            lw_shared_ptr<query::read_command> cmd, dht::partition_range_vector&& ranges, db::consistency_level,
            service::storage_proxy_coordinator_query_options query_options, std::optional<service::cas_shard>) {
        if (++reads > max_pages) {
            return make_exception_future<query_result>(std::runtime_error(fmt::format("The statement read more than {} pages internally", max_pages)));
        }
        return coord.query(std::move(query_schema), std::move(cmd), std::move(ranges), query_options.reconciliation_exponents,
                query_options.reconciliation_row_limit_cap);
    };
    if (q.static_content) {
        query_function = asking_for_static_content(std::move(query_function));
    }
    auto [stmt, bound_names] = prepare_select(_env, q, _ks, _cf);

    // An internal error of the production code fails the page, like in a
    // node which does not abort on internal errors. cql_test_env aborts on
    // them otherwise.
    const bool abort_on_internal_error = set_abort_on_internal_error(false);
    auto restore_abort_on_internal_error = defer([abort_on_internal_error] () noexcept {
        set_abort_on_internal_error(abort_on_internal_error);
    });

    outcome o;
    // The serialized paging states of the pages so far. A client which gets
    // the same state twice would loop forever. The harness compares whole
    // serialized states, not summaries, so that the comparison covers every
    // field which decides the next page. The query id is the same on every
    // page, so it does not hide a repetition.
    std::set<bytes> seen_states;
    lw_shared_ptr<const service::pager::paging_state> state;
    // The failed attempts of the current page, and their trace.
    size_t failed_attempts = 0;
    std::vector<std::string> failed_trace;
    const auto take_trace = [&] {
        auto trace = std::exchange(failed_trace, {});
        std::ranges::move(coord.take_trace(), std::back_inserter(trace));
        return trace;
    };
    for (;;) {
        if (o.pages.size() == max_pages) {
            o.error = fmt::format("The client stopped after {} pages", max_pages);
            break;
        }
        if (state && o.pages.size() == 1 && opts.forged_limit_exponents) {
            state = forge_limit_exponents(*state, *opts.forged_limit_exponents);
        }
        auto options = std::make_unique<cql3::query_options>(db::consistency_level::ALL, cql3::raw_value_vector_with_unset(),
                cql3::query_options::specific_options{opts.page_size, state, db::consistency_level::SERIAL, api::new_timestamp(),
                        service::node_local_only::no});
        options->prepare(bound_names);
        service::query_state query_state(_env.local_client_state(), empty_service_permit());
        if (opts.upgrade_at_page && o.pages.size() >= *opts.upgrade_at_page) {
            if (!o.upgraded_page) {
                o.upgraded_page = o.pages.size();
                o.upgrade_state = state;
            }
            coord.upgrade();
        }
        // The contract of the code which decides this page.
        const bool read_frontiers = coord.read_frontiers();
        // At most two attempts of a page fail, so that the query ends.
        coord.allow_page_failures(failed_attempts < 2);
        page p;
        reads = 0;
        try {
            auto msg = stmt->execute_with_query_function(_env.local_qp(), query_state, *options, &query_function).get();
            msg = cql_transport::messages::propagate_exception_as_future(std::move(msg)).get();
            p.rows = rows_of(msg);
            if (auto next = paging_state_of(msg)) {
                // A client receives the paging state serialized.
                p.state = service::pager::paging_state::deserialize(next->serialize());
            }
        } catch (...) {
            if (coord.take_page_failure()) {
                // The client retries the page with the paging state which it
                // sent.
                ++failed_attempts;
                ++o.retried_pages;
                failed_trace = take_trace();
                failed_trace.push_back("the client retries the page");
                continue;
            }
            p.trace = take_trace();
            o.pages.push_back(std::move(p));
            auto [error, internal_error] = describe_page_failure(std::current_exception(), o.pages.size() - 1);
            if (!read_frontiers && error.find(page_without_partition_or_cursor) != std::string::npos) {
                o.allowed_error = std::move(error);
            } else {
                o.error = std::move(error);
                o.internal_error = internal_error;
            }
            break;
        }
        failed_attempts = 0;
        p.trace = take_trace();
        p.trace.push_back(p.state ? fmt::format("paging state: {}", describe(*s, *p.state)) : "exhausted");
        o.rows.insert(o.rows.end(), p.rows.begin(), p.rows.end());
        state = p.state;
        o.pages.push_back(std::move(p));
        if (!state) {
            break;
        }
        if (!seen_states.insert(*state->serialize()).second) {
            o.error = fmt::format("Page {} repeats the paging state of an earlier page: {}", o.pages.size() - 1, describe(*s, *state));
            break;
        }
    }
    o.repair_mutations = coord.repair_mutations();
    o.querier_lookups = coord.querier_lookups();
    o.reused_queriers = coord.reused_queriers();
    o.coordinator_violations = coord.take_violations();
    stop_coordinator.cancel();
    coord.stop();
    return o;
}

std::vector<std::string> harness::violations(const read_case& c) {
    const auto o = run(c);
    return check(o, expected_answer(*schema(), c, o), contract_of(c.options));
}

read_case harness::shrink(read_case c) {
    const auto kind = violation_kind(violations(c));
    if (kind.empty()) {
        throw std::invalid_argument(fmt::format("Only a failing case can be shrunk: {}", describe(c)));
    }
    bool shrunk = true;
    // Replaces `c` with `candidate` if its run fails the same way.
    auto try_candidate = [&] (read_case candidate) {
        try {
            if (violation_kind(violations(candidate)) != kind) {
                return false;
            }
        } catch (const std::invalid_argument&) {
            // The harness or the model rejects the candidate.
            return false;
        }
        c = std::move(candidate);
        shrunk = true;
        return true;
    };
    while (shrunk) {
        shrunk = false;
        for (size_t i = 0; i < c.history.size();) {
            auto candidate = c;
            candidate.history.erase(candidate.history.begin() + i);
            if (!try_candidate(std::move(candidate))) {
                ++i;
            }
        }
        for (size_t i = 0; i < c.history.size(); ++i) {
            for (size_t r = 0; r < c.options.replica_count && c.history[i].replicas.count() > 1; ++r) {
                auto candidate = c;
                candidate.history[i].replicas = replica_set().set(r);
                try_candidate(std::move(candidate));
            }
        }
        for (size_t r = 0; c.options.replica_count > 1 && r < c.options.replica_count;) {
            if (!try_candidate(without_replica(c, r))) {
                ++r;
            }
        }
        if (c.options.extra_replicas) {
            auto candidate = c;
            candidate.options.extra_replicas = 0;
            try_candidate(std::move(candidate));
        }
        if (c.options.schedule_seed) {
            auto candidate = c;
            candidate.options.schedule_seed.reset();
            try_candidate(std::move(candidate));
        }
        if (c.options.querier_cache) {
            auto candidate = c;
            candidate.options.querier_cache = false;
            try_candidate(std::move(candidate));
        }
        if (c.options.apply_repairs) {
            auto candidate = c;
            candidate.options.apply_repairs = false;
            try_candidate(std::move(candidate));
        }
        if (c.options.tombstone_limit) {
            auto candidate = c;
            candidate.options.tombstone_limit.reset();
            try_candidate(std::move(candidate));
        }
        if (c.options.forged_limit_exponents) {
            auto candidate = c;
            candidate.options.forged_limit_exponents.reset();
            try_candidate(std::move(candidate));
        }
        if (c.options.page_size_in_bytes) {
            auto candidate = c;
            candidate.options.page_size_in_bytes.reset();
            try_candidate(std::move(candidate));
        }
        if (c.options.old_coordinator) {
            auto candidate = c;
            candidate.options.old_coordinator = false;
            try_candidate(std::move(candidate));
        }
        if (c.options.serial) {
            auto candidate = c;
            candidate.options.serial = false;
            try_candidate(std::move(candidate));
        }
        for (auto option : {&read_options::client_retries, &read_options::rotating_replicas, &read_options::partial_contact,
                &read_options::changing_coordinator}) {
            if (c.options.*option) {
                auto candidate = c;
                candidate.options.*option = false;
                try_candidate(std::move(candidate));
            }
        }
        if (c.options.upgrade_at_page) {
            auto candidate = c;
            candidate.options.upgrade_at_page.reset();
            try_candidate(std::move(candidate));
        }
        // Enabled features are the default, which the printed case omits.
        if (!c.options.empty_replica_pages) {
            auto candidate = c;
            candidate.options.empty_replica_pages = true;
            try_candidate(std::move(candidate));
        }
        if (!c.options.empty_replica_mutation_pages) {
            auto candidate = c;
            candidate.options.empty_replica_mutation_pages = true;
            try_candidate(std::move(candidate));
        }
        if (!c.options.native_reverse_queries) {
            auto candidate = c;
            candidate.options.native_reverse_queries = true;
            try_candidate(std::move(candidate));
        }
        if (!c.options.read_frontiers) {
            auto candidate = c;
            candidate.options.read_frontiers = true;
            candidate.options.old_coordinator = false;
            candidate.options.native_reverse_queries = true;
            candidate.options.empty_replica_mutation_pages = true;
            candidate.options.empty_replica_pages = true;
            try_candidate(std::move(candidate));
        }
        if (c.query.limit) {
            auto candidate = c;
            candidate.query.limit.reset();
            try_candidate(std::move(candidate));
        }
        if (c.query.static_content) {
            auto candidate = c;
            candidate.query.static_content = false;
            try_candidate(std::move(candidate));
        }
        if (c.query.per_partition_limit) {
            auto candidate = c;
            candidate.query.per_partition_limit.reset();
            try_candidate(std::move(candidate));
        }
        for (size_t i = 0; i < c.query.filter.size();) {
            auto candidate = c;
            candidate.query.filter.erase(candidate.query.filter.begin() + i);
            if (!try_candidate(std::move(candidate))) {
                ++i;
            }
        }
        for (size_t i = 0; c.query.partitions && c.query.partitions->size() > 1 && i < c.query.partitions->size();) {
            auto candidate = c;
            candidate.query.partitions->erase(candidate.query.partitions->begin() + i);
            if (!try_candidate(std::move(candidate))) {
                ++i;
            }
        }
        if (c.query.ck_start) {
            auto candidate = c;
            candidate.query.ck_start.reset();
            try_candidate(std::move(candidate));
        }
        if (c.query.ck_end) {
            auto candidate = c;
            candidate.query.ck_end.reset();
            try_candidate(std::move(candidate));
        }
        if (c.query.clustering_keys) {
            auto candidate = c;
            candidate.query.clustering_keys.reset();
            try_candidate(std::move(candidate));
        }
        for (size_t i = 0; c.query.clustering_keys && c.query.clustering_keys->size() > 1 && i < c.query.clustering_keys->size();) {
            auto candidate = c;
            candidate.query.clustering_keys->erase(candidate.query.clustering_keys->begin() + i);
            if (!try_candidate(std::move(candidate))) {
                ++i;
            }
        }
        if (c.query.token_start) {
            auto candidate = c;
            candidate.query.token_start.reset();
            try_candidate(std::move(candidate));
        }
        if (c.query.token_end) {
            auto candidate = c;
            candidate.query.token_end.reset();
            try_candidate(std::move(candidate));
        }
    }
    return c;
}

database_table::database_table(cql_test_env& env, std::string_view ks, std::string_view cf, read_model::history h, bool flush)
    : _env(env)
    , _ks(ks)
    , _cf(cf)
    , _history(std::move(h))
    , _flushed(flush)
{
    read_model::validate(_history);
    _env.execute_cql(read_model::create_table_statement(ks, cf)).get();
    auto s = schema();
    // Values with a TTL expire relative to this time. The queries read a
    // little later.
    const auto query_time = gc_clock::now();
    _contents = read_model::to_mutations(s, _history, query_time);
    // The table holds the expired values as dead cells. A read with a digest
    // makes the memtables and the row cache keep the hash of each cell. A
    // read which expires the cell then keeps the cell's old hash, see
    // row::compact_and_expire(). Its digest then differs from the digest of
    // a read of a new copy of the cell. This makes the digests of replicas
    // differ spuriously, and only replicas whose reads expire cells.
    auto can_gc = never_gc;
    for (auto& m : _contents) {
        m.partition().static_row().maybe_create().compact_and_expire(*s, column_kind::static_column, row_tombstone(), query_time, can_gc,
                gc_clock::time_point::min());
        for (auto& r : m.partition().clustered_rows()) {
            r.row().cells().compact_and_expire(*s, column_kind::regular_column, row_tombstone(), query_time, can_gc, gc_clock::time_point::min());
        }
    }
    for (const auto& m : _contents) {
        smp::submit_to(shard_of_token(_env, *s, m.decorated_key().token()), [&env, gs = global_schema_ptr(s), fm = freeze(m)] () -> future<> {
            co_await env.local_db().apply(co_await gs.get(db::no_timeout), fm, {}, db::commitlog_force_sync::no, db::no_timeout);
        }).get();
    }
    if (flush) {
        replica::database::flush_table_on_all_shards(_env.db(), s->id()).get();
    }
}

schema_ptr database_table::schema() const {
    return _env.local_db().find_schema(sstring(_ks), sstring(_cf));
}

outcome database_table::run(const read_model::select_query& q, const database_read_options& opts) {
    if (q.static_content && opts.page_size != 0) {
        throw std::invalid_argument("A read which asks for static content must be unpaged");
    }
    auto s = schema();
    const size_t max_pages = max_pages_of(_history);
    database_coordinator coord(_env, s, _contents, opts);
    // The number of reads for the current page, see harness::run().
    size_t reads = 0;
    service::pager::query_function query_function = [&coord, &reads, max_pages] (service::storage_proxy&, schema_ptr query_schema,
            lw_shared_ptr<query::read_command> cmd, dht::partition_range_vector&& ranges, db::consistency_level,
            service::storage_proxy_coordinator_query_options query_options, std::optional<service::cas_shard>) {
        if (++reads > max_pages) {
            return make_exception_future<query_result>(std::runtime_error(fmt::format("The statement read more than {} pages internally", max_pages)));
        }
        return coord.query(std::move(query_schema), std::move(cmd), std::move(ranges), query_options.reconciliation_exponents,
                query_options.reconciliation_row_limit_cap);
    };
    if (q.static_content) {
        query_function = asking_for_static_content(std::move(query_function));
    }
    auto [stmt, bound_names] = prepare_select(_env, q, _ks, _cf);

    // See harness::run().
    const bool abort_on_internal_error = set_abort_on_internal_error(false);
    auto restore_abort_on_internal_error = defer([abort_on_internal_error] () noexcept {
        set_abort_on_internal_error(abort_on_internal_error);
    });

    const auto lookups_before = querier_lookups_of(_env.db());
    outcome o;
    // The serialized paging states of the pages so far, see harness::run().
    std::set<bytes> seen_states;
    lw_shared_ptr<const service::pager::paging_state> state;
    for (;;) {
        if (o.pages.size() == max_pages) {
            o.error = fmt::format("The client stopped after {} pages", max_pages);
            break;
        }
        auto options = std::make_unique<cql3::query_options>(db::consistency_level::ONE, cql3::raw_value_vector_with_unset(),
                cql3::query_options::specific_options{opts.page_size, state, db::consistency_level::SERIAL, api::new_timestamp(),
                        service::node_local_only::no});
        options->prepare(bound_names);
        service::query_state query_state(_env.local_client_state(), empty_service_permit());
        page p;
        reads = 0;
        try {
            auto msg = stmt->execute_with_query_function(_env.local_qp(), query_state, *options, &query_function).get();
            msg = cql_transport::messages::propagate_exception_as_future(std::move(msg)).get();
            p.rows = rows_of(msg);
            if (auto next = paging_state_of(msg)) {
                // A client receives the paging state serialized.
                p.state = service::pager::paging_state::deserialize(next->serialize());
            }
        } catch (...) {
            p.trace = coord.take_trace();
            o.pages.push_back(std::move(p));
            std::tie(o.error, o.internal_error) = describe_page_failure(std::current_exception(), o.pages.size() - 1);
            break;
        }
        p.trace = coord.take_trace();
        p.trace.push_back(p.state ? fmt::format("paging state: {}", describe(*s, *p.state)) : "exhausted");
        o.rows.insert(o.rows.end(), p.rows.begin(), p.rows.end());
        state = p.state;
        o.pages.push_back(std::move(p));
        if (!state) {
            break;
        }
        if (!seen_states.insert(*state->serialize()).second) {
            o.error = fmt::format("Page {} repeats the paging state of an earlier page: {}", o.pages.size() - 1, describe(*s, *state));
            break;
        }
    }
    const auto lookups_after = querier_lookups_of(_env.db());
    o.querier_lookups = lookups_after.first - lookups_before.first;
    o.reused_queriers = lookups_after.second - lookups_before.second;
    o.coordinator_violations = coord.take_violations();
    return o;
}

std::string database_table::report(const read_model::select_query& q, const database_read_options& opts, const outcome& o,
        const std::vector<answer_row>& expected, const std::vector<std::string>& violations) const {
    return fmt::format("{}\n{}\nFlushed: {}\n{},\n{}\n{}\nExpected: {}\nActual:   {}\n{}Querier lookups: {}, reused: {}",
            fmt::join(violations, "\n"), read_model::describe(_history), _flushed, q, opts, statement_of(q, "ks", "cf"), expected, o.rows,
            describe_pages(o), o.querier_lookups, o.reused_queriers);
}

} // namespace tests::paged_read

auto fmt::formatter<tests::paged_read::read_options>::format(const tests::paged_read::read_options& o, fmt::format_context& ctx) const
        -> decltype(ctx.out()) {
    std::vector<std::string> fields{fmt::format(".replica_count = {}", o.replica_count)};
    if (o.extra_replicas) {
        fields.push_back(fmt::format(".extra_replicas = {}", o.extra_replicas));
    }
    fields.push_back(fmt::format(".page_size = {}", o.page_size));
    if (o.page_size_in_bytes) {
        fields.push_back(fmt::format(".page_size_in_bytes = {}", *o.page_size_in_bytes));
    }
    if (o.tombstone_limit) {
        fields.push_back(fmt::format(".tombstone_limit = {}", *o.tombstone_limit));
    }
    if (!o.empty_replica_pages) {
        fields.push_back(".empty_replica_pages = false");
    }
    if (!o.empty_replica_mutation_pages) {
        fields.push_back(".empty_replica_mutation_pages = false");
    }
    if (!o.native_reverse_queries) {
        fields.push_back(".native_reverse_queries = false");
    }
    if (!o.read_frontiers) {
        fields.push_back(".read_frontiers = false");
    }
    if (o.old_coordinator) {
        fields.push_back(".old_coordinator = true");
    }
    if (o.serial) {
        fields.push_back(".serial = true");
    }
    if (o.querier_cache) {
        fields.push_back(".querier_cache = true");
    }
    if (o.apply_repairs) {
        fields.push_back(".apply_repairs = true");
    }
    if (o.forged_limit_exponents) {
        fields.push_back(fmt::format(".forged_limit_exponents = service::reconciliation_limit_exponents{{{}, {}}}",
                o.forged_limit_exponents->partition_row_limit, o.forged_limit_exponents->row_limit));
    }
    if (o.schedule_seed) {
        fields.push_back(fmt::format(".schedule_seed = {}", *o.schedule_seed));
    }
    if (o.client_retries) {
        fields.push_back(".client_retries = true");
    }
    if (o.rotating_replicas) {
        fields.push_back(".rotating_replicas = true");
    }
    if (o.partial_contact) {
        fields.push_back(".partial_contact = true");
    }
    if (o.changing_coordinator) {
        fields.push_back(".changing_coordinator = true");
    }
    if (o.upgrade_at_page) {
        fields.push_back(fmt::format(".upgrade_at_page = {}", *o.upgrade_at_page));
    }
    return fmt::format_to(ctx.out(), "read_options{{{}}}", fmt::join(fields, ", "));
}

auto fmt::formatter<tests::paged_read::database_read_options>::format(const tests::paged_read::database_read_options& o, fmt::format_context& ctx) const
        -> decltype(ctx.out()) {
    std::vector<std::string> fields{fmt::format(".page_size = {}", o.page_size)};
    if (o.page_size_in_bytes) {
        fields.push_back(fmt::format(".page_size_in_bytes = {}", *o.page_size_in_bytes));
    }
    if (o.tombstone_limit) {
        fields.push_back(fmt::format(".tombstone_limit = {}", *o.tombstone_limit));
    }
    if (o.scan_mutations) {
        fields.push_back(".scan_mutations = true");
    }
    if (o.with_digest) {
        fields.push_back(".with_digest = true");
    }
    if (o.extra_reads) {
        fields.push_back(".extra_reads = true");
    }
    return fmt::format_to(ctx.out(), "database_read_options{{{}}}", fmt::join(fields, ", "));
}
