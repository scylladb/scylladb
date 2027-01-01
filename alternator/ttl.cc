/*
 * Copyright 2021-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <exception>
#include <optional>
#include <seastar/core/sstring.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/future.hh>
#include <seastar/core/lowres_clock.hh>
#include <seastar/coroutine/maybe_yield.hh>

#include "cdc/log.hh"
#include "exceptions/exceptions.hh"
#include "gms/gossiper.hh"
#include "gms/inet_address.hh"
#include "inet_address_vectors.hh"
#include "locator/abstract_replication_strategy.hh"
#include "locator/tablet_metadata_guard.hh"
#include "utils/log.hh"
#include "gc_clock.hh"
#include "replica/database.hh"
#include "service/client_state.hh"
#include "service_permit.hh"
#include "mutation/timestamp.hh"
#include "service/storage_proxy.hh"
#include "service/pager/paging_state.hh"
#include "service/pager/query_pagers.hh"
#include "gms/feature_service.hh"
#include "mutation/mutation.hh"
#include "types/types.hh"
#include "types/map.hh"
#include "utils/assert.hh"
#include "utils/error_injection.hh"
#include "utils/rjson.hh"
#include "utils/big_decimal.hh"
#include "cql3/selection/selection.hh"
#include "cql3/values.hh"
#include "cql3/query_options.hh"
#include "cql3/column_identifier.hh"
#include "alternator/executor.hh"
#include "alternator/executor_util.hh"
#include "alternator/controller.hh"
#include "alternator/serialization.hh"
#include "alternator/ttl_tag.hh"
#include "dht/sharder.hh"
#include "db/config.hh"
#include "db/tags/utils.hh"
#include "utils/labels.hh"
#include "utils/error_injection.hh"

#include "ttl.hh"

static logging::logger tlogger("alternator_ttl");

namespace alternator {

future<executor::request_return_type> executor::update_time_to_live(client_state& client_state, service_permit permit, rjson::value request, std::unique_ptr<audit::audit_info_alternator>& audit_info) {
    _stats.api_operations.update_time_to_live++;
    if (!_proxy.features().alternator_ttl) {
        co_return api_error::unknown_operation("UpdateTimeToLive not yet supported. Upgrade all nodes to a version that supports it.");
    }

    schema_ptr schema = get_table(_proxy, request);
    get_stats_from_schema(_proxy, *schema)->api_operations.update_time_to_live++;

    maybe_audit(audit_info, audit::statement_category::DDL,
                schema->ks_name(), schema->cf_name(), "UpdateTimeToLive", request);

    rjson::value* spec = rjson::find(request, "TimeToLiveSpecification");
    if (!spec || !spec->IsObject()) {
        co_return api_error::validation("UpdateTimeToLive missing mandatory TimeToLiveSpecification");
    }
    const rjson::value* v = rjson::find(*spec, "Enabled");
    if (!v || !v->IsBool()) {
        co_return api_error::validation("UpdateTimeToLive requires boolean Enabled");
    }
    bool enabled = v->GetBool();
    v = rjson::find(*spec, "AttributeName");
    if (!v || !v->IsString()) {
        co_return api_error::validation("UpdateTimeToLive requires string AttributeName");
    }
    // Although the DynamoDB documentation specifies that attribute names
    // should be between 1 and 64K bytes, in practice, it only allows
    // between 1 and 255 bytes. There are no other limitations on which
    // characters are allowed in the name.
    if (v->GetStringLength() < 1 || v->GetStringLength() > 255) {
        co_return api_error::validation("The length of AttributeName must be between 1 and 255");
    }
    sstring attribute_name = rjson::to_sstring(*v);

    co_await verify_permission(_enforce_authorization, _warn_authorization, client_state, schema, auth::permission::ALTER, _stats);
    co_await modify_tags(schema->ks_name(), schema->cf_name(), [&](std::map<sstring, sstring>& tags_map) {
        if (enabled) {
            if (tags_map.contains(TTL_TAG_KEY)) {
                throw api_error::validation("TTL is already enabled");
            }
            tags_map[TTL_TAG_KEY] = attribute_name;
        } else {
            auto i = tags_map.find(TTL_TAG_KEY);
            if (i == tags_map.end()) {
                throw api_error::validation("TTL is already disabled");
            } else if (i->second != attribute_name) {
                throw api_error::validation(format(
                    "Requested to disable TTL on attribute {}, but a different attribute {} is enabled.",
                    attribute_name, i->second));
            }
            tags_map.erase(TTL_TAG_KEY);
        }
    });

    // Prepare the response, which contains a TimeToLiveSpecification
    // basically identical to the request's
    rjson::value response = rjson::empty_object();
    rjson::add(response, "TimeToLiveSpecification", std::move(*spec));
    co_return rjson::print(std::move(response));
}

future<executor::request_return_type> executor::describe_time_to_live(client_state& client_state, service_permit permit, rjson::value request, std::unique_ptr<audit::audit_info_alternator>& audit_info) {
    _stats.api_operations.describe_time_to_live++;
    schema_ptr schema = get_table(_proxy, request);
    
    maybe_audit(audit_info, audit::statement_category::QUERY,
                schema->ks_name(), schema->cf_name(), "DescribeTimeToLive", request);

    std::map<sstring, sstring> tags_map = get_tags_of_table_or_throw(schema);
    rjson::value desc = rjson::empty_object();
    auto i = tags_map.find(TTL_TAG_KEY);
    if (i == tags_map.end()) {
        rjson::add(desc, "TimeToLiveStatus", "DISABLED");
    } else {
        rjson::add(desc, "TimeToLiveStatus", "ENABLED");
        rjson::add(desc, "AttributeName", rjson::from_string(i->second));
    }
    rjson::value response = rjson::empty_object();
    rjson::add(response, "TimeToLiveDescription", std::move(desc));
    co_return rjson::print(std::move(response));
}

// expiration_service is a sharded service that cleans up expired items in all
// tables with per-item expiration enabled. Currently, this includes Alternator
// tables with TTL configured via UpdateTimeToLive and CQL tables using
// per-row TTL.
//
// Here is a brief overview of how the expiration service works:
//
// On each shard, an expiration thread periodically scans items (rows) owned by
// that shard, checks their configured expiration-time attribute, and deletes
// expired items. The expiration thread on each shard runs in a lower priority
// (the streaming scheduling group), and scans all tables that require
// expiration scans.
//
// The expiration-time attribute can be either:
// 1) a real Scylla column (must be numeric), or
// 2) an Alternator attribute stored in ATTRS_COLUMN_NAME (map<utf8, bytes>),
//    where the numeric expiration time is encoded using DynamoDB JSON inside
//    the bytes value.
//
// Scans and deletes are done with CL=LOCAL_QUORUM:
// - Scans use LOCAL_QUORUM so expiration decisions are based on a consistent
//   value (for RF=3, this means the scanning thread reads the local replica
//   plus asking one additional replica for a digest).
// - Deletes use LOCAL_QUORUM so they are visible to LOCAL_QUORUM readers.
//
// TTL deletions are also written to CDC as system-originated expiration
// deletions (not user-initiated deletes): In Alternator Streams, these events
// include userIdentity (with Type=Service). In CQL CDC, the cdc$operation of
// these expirations are different from regular deletes - service_row_delete
// and service_partition_delete instead of the regular row_delete and
// partition_delete.
//
// To avoid scanning each item RF times, exactly one node scans a token range
// at a time. Normally this is the global primary owner (first replica in ring
// order). If that node is down, the global secondary owner (second replica)
// may temporarily take over.
//
// "Primary"/"secondary" ownership here is global (cluster-wide), not per DC,
// so each item is scanned once per cluster. Resulting deletes are replicated
// to other DCs by normal replication.
expiration_service::expiration_service(data_dictionary::database db, service::storage_proxy& proxy, gms::gossiper& g)
        : _db(db)
        , _proxy(proxy)
        , _gossiper(g)
{
}

// Convert the big_decimal used to represent expiration time to an integer.
// Any fractional part is dropped. If the number is negative or invalid,
// 0 is returned, and if it's too high, the maximum unsigned long is returned.
static unsigned long bigdecimal_to_ul(const big_decimal& bd) {
    // The big_decimal format has an integer mantissa of arbitrary length
    // "unscaled_value" and then a (power of 10) exponent "scale".
    if (bd.unscaled_value() <= 0) {
        return 0;
    }
    if (bd.scale() == 0) {
        // The fast path, when the expiration time is an integer, scale==0.
        return static_cast<unsigned long>(bd.unscaled_value());
    }
    // Because the mantissa can be of arbitrary length, we work on it
    // as a string. TODO: find a less ugly algorithm.
    auto str = bd.unscaled_value().str();
    if (bd.scale() > 0) {
        int len = str.length();
        if (len < bd.scale()) {
            return 0;
        }
        str = str.substr(0, len-bd.scale());
    } else {
        if (bd.scale() < -20) {
            return std::numeric_limits<unsigned long>::max();
        }
        for (int i = 0; i < -bd.scale(); i++) {
            str.push_back('0');
        }
    }
    // strtoul() returns ULONG_MAX if the number is too large, or 0 if not
    // a number.
    return strtoul(str.c_str(), nullptr, 10);
}

// The following is_expired() functions all check if an item with the given
// expiration time has expired, according to the DynamoDB API rules.
// The rules are:
// 1. If the expiration time attribute's value is not a number type,
//    the item is not expired.
// 2. The expiration time is measured in seconds since the UNIX epoch.
// 3. If the expiration time is more than 5 years in the past, it is assumed
//    to be malformed and ignored - and the item does not expire.
static bool is_expired(gc_clock::time_point expiration_time, gc_clock::time_point now) {
    return expiration_time <= now &&
           expiration_time > now - std::chrono::years(5);
}

static bool is_expired(const big_decimal& expiration_time, gc_clock::time_point now) {
    unsigned long t = bigdecimal_to_ul(expiration_time);
    // We assume - and the assumption turns out to be correct - that the
    // epoch of gc_clock::time_point and the one used by the DynamoDB protocol
    // are the same (the UNIX epoch in UTC). The resolution (seconds) is also
    // the same.
    return is_expired(gc_clock::time_point(gc_clock::duration(std::chrono::seconds(t))), now);
}
static bool is_expired(const rjson::value& expiration_time, gc_clock::time_point now) {
    std::optional<big_decimal> n = try_unwrap_number(expiration_time);
    return n && is_expired(*n, now);
}

// expire_item() expires an item - i.e., deletes it as appropriate for
// expiration - with CL=LOCAL_QUORUM, and in a way Alternator Streams
// understands is an expiration event - not a user-initiated deletion.
static future<> expire_item(service::storage_proxy& proxy,
                            const service::query_state& qs,
                            const std::vector<managed_bytes_opt>& row,
                            schema_ptr schema,
                            api::timestamp_type ts) {
    // Prepare the row key to delete
    // NOTICE: the order of columns is guaranteed by the fact that selection::wildcard
    // is used, which indicates that columns appear in the order defined by
    // schema::all_columns_in_select_order() - partition key columns goes first,
    // immediately followed by clustering key columns
    std::vector<bytes> exploded_pk;
    const unsigned pk_size = schema->partition_key_size();
    const unsigned ck_size = schema->clustering_key_size();
    for (unsigned c = 0; c < pk_size; ++c) {
        const auto& row_c = row[c];
        if (!row_c) {
            // This shouldn't happen - all key columns must have values.
            // But if it ever happens, let's just *not* expire the item.
            // FIXME: log or increment a metric if this happens.
            return make_ready_future<>();
        }
        exploded_pk.push_back(to_bytes(*row_c));
    }
    auto pk = partition_key::from_exploded(exploded_pk);
    mutation m(schema, pk);
    // If there's no clustering key, a tombstone should be created directly
    // on a partition, not on a clustering row - otherwise it will look like
    // an open-ended range tombstone, which will crash on KA/LA sstable format.
    // See issue #6035
    if (ck_size == 0) {
        m.partition().apply(tombstone(ts, gc_clock::now()));
    } else {
        std::vector<bytes> exploded_ck;
        for (unsigned c = pk_size; c < pk_size + ck_size; ++c) {
            const auto& row_c = row[c];
            if (!row_c) {
                // This shouldn't happen - all key columns must have values.
                // But if it ever happens, let's just *not* expire the item.
                // FIXME: log or increment a metric if this happens.
                return make_ready_future<>();
            }
            exploded_ck.push_back(to_bytes(*row_c));
        }
        auto ck = clustering_key::from_exploded(exploded_ck);
        m.partition().clustered_row(*schema, ck).apply(tombstone(ts, gc_clock::now()));
    }
    utils::chunked_vector<mutation> mutations;
    mutations.push_back(std::move(m));
    return proxy.mutate(std::move(mutations),
        db::consistency_level::LOCAL_QUORUM,
        executor::default_timeout(), // FIXME - which timeout?
        qs.get_trace_state(), qs.get_permit(),
        db::allow_per_partition_rate_limit::no,
        false,
        cdc::per_request_options{
            // tell Alternator Streams to report this deletion as a TTL
            // expiration, not a user-initiated DeleteItem request.
            .is_system_originated = true,
        }
    );
}

static size_t random_offset(size_t min, size_t max) {
    static thread_local std::default_random_engine re{std::random_device{}()};
    std::uniform_int_distribution<size_t> dist(min, max);
    return dist(re);
}

// Get a list of secondary token ranges for the given node, and the primary
// node responsible for each of these token ranges.
// A "secondary range" is a range of tokens where for each token, the second
// node (in ring order) out of the RF replicas that hold this token is the
// given node.
// In the expiration scanner, we want to scan a secondary range but only if
// this range's primary node is down. For this we need to return not just
// a list of this node's secondary ranges - but also the primary owner of
// each of those ranges.
//
// The function is to be used with vnodes only
static future<std::vector<std::pair<dht::token_range, locator::host_id>>> get_secondary_ranges(
        const locator::effective_replication_map* erm,
        locator::host_id ep) {
    const auto& tm = *erm->get_token_metadata_ptr();
    const auto& sorted_tokens = tm.sorted_tokens();
    std::vector<std::pair<dht::token_range, locator::host_id>> ret;
    throwing_assert(!sorted_tokens.empty());
    auto prev_tok = sorted_tokens.back();
    for (const auto& tok : sorted_tokens) {
        co_await coroutine::maybe_yield();
        // FIXME: pass is_vnode=true to get_natural_replicas since the token is in tm.sorted_tokens()
        host_id_vector_replica_set eps = erm->get_natural_replicas(tok);
        if (eps.size() <= 1 || eps[1] != ep) {
            prev_tok = tok;
            continue;
        }
        // Add the range (prev_tok, tok] to ret. However, if the range wraps
        // around, split it to two non-wrapping ranges.
        if (prev_tok < tok) {
            ret.emplace_back(
                dht::token_range{
                    dht::token_range::bound(prev_tok, false),
                    dht::token_range::bound(tok, true)},
                eps[0]);
        } else {
            ret.emplace_back(
                dht::token_range{
                    dht::token_range::bound(prev_tok, false),
                    std::nullopt},
                eps[0]);
            ret.emplace_back(
                dht::token_range{
                    std::nullopt,
                    dht::token_range::bound(tok, true)},
                eps[0]);
        }
        prev_tok = tok;
    }
    co_return ret;
}


// A class for iterating over all the token ranges *owned* by this shard.
// To avoid code duplication, it is a template with two distinct cases -
// <primary> and <secondary>:
//
// In the <primary> case, we consider a token *owned* by this shard if:
// 1. This node is a replica for this token.
// 2. Moreover, this node is the *primary* replica of the token (i.e., the
//    first replica in the ring).
// 3. In this node, this shard is responsible for this token.
// We will use this definition of which shard in the cluster owns which tokens
// to split the expiration scanner's work between all the shards of the
// system.
//
// In the <secondary> case, we consider a token *owned* by this shard if:
// 1. This node is the *secondary* replica for this token (i.e., the second
//    replica in the ring).
// 2. The primary replica for this token is currently marked down.
// 3. In this node, this shard is responsible for this token.
// We use the <secondary> case to handle the possibility that some of the
// nodes in the system are down. A dead node will not be expiring
// the tokens owned by it, so we want the secondary owner to take over its
// primary ranges.
//
// Multi-DC design choice: We use get_primary_ranges() (global primary) rather
// than get_primary_ranges_within_dc() (DC-local primary). This means each
// token range is scanned by exactly one node in the entire cluster - not once
// per DC. Deletions done with CL=LOCAL_QUORUM are replicated to all DCs by
// the normal replication mechanism. A known limitation is that if an entire DC
// goes down, some token ranges may not be scanned promptly: if both the global
// primary and global secondary for a range are in the same down DC, expiration
// of items in that range will be delayed until the DC comes back up.
//
// NOTICE: Iteration currently starts from a random token range in order to improve
// the chances of covering all ranges during a scan when restarts occur.
// A more deterministic way would be to regularly persist the scanning state,
// but that incurs overhead that we want to avoid if not needed.
//
// Note: this class is only used for the vnode path; the tablet path in
// scan_table() is handled separately but follows the same multi-DC design
// decisions described above.

// ranges_holder_primary holds just the primary ranges themselves
class ranges_holder_primary {
    dht::token_range_vector _token_ranges;
public:
    explicit ranges_holder_primary(dht::token_range_vector token_ranges) : _token_ranges(std::move(token_ranges)) {}
    static future<ranges_holder_primary> make(const locator::vnode_effective_replication_map* erm, locator::host_id ep) {
        co_return ranges_holder_primary(co_await erm->get_primary_ranges(ep));
    }
    std::size_t size() const { return _token_ranges.size(); }
    const dht::token_range& operator[](std::size_t i) const {
        return _token_ranges[i];
    }
    bool should_skip(std::size_t i) const {
        return false;
    }
};
// ranges_holder<secondary> holds the secondary token ranges plus each
// range's primary owner, needed to implement should_skip().
class ranges_holder_secondary {
    std::vector<std::pair<dht::token_range, locator::host_id>> _token_ranges;
    const gms::gossiper& _gossiper;
public:
    explicit ranges_holder_secondary(std::vector<std::pair<dht::token_range, locator::host_id>> token_ranges, const gms::gossiper& g)
        : _token_ranges(std::move(token_ranges))
        , _gossiper(g) {}
    static future<ranges_holder_secondary> make(const locator::vnode_effective_replication_map* erm, locator::host_id ep, const gms::gossiper& g) {
        co_return ranges_holder_secondary(co_await get_secondary_ranges(erm, ep), g);
    }
    std::size_t size() const { return _token_ranges.size(); }
    const dht::token_range& operator[](std::size_t i) const {
        return _token_ranges[i].first;
    }
    // range i should be skipped if its primary owner is alive.
    bool should_skip(std::size_t i) const {
        return _gossiper.is_alive(_token_ranges[i].second);
    }
};

// The token_ranges_owned_by_this_shard class is only used for vnodes, where the vnodes give a partition range for the entire node
// and such range still needs to be divided between the shards.
template<class primary_or_secondary_t>
class token_ranges_owned_by_this_shard {
    schema_ptr _s;
    locator::effective_replication_map_ptr _erm;
    // _token_ranges will contain a list of token ranges owned by this node.
    // We'll further need to split each such range to the pieces owned by
    // the current shard, using _intersecter.
    const primary_or_secondary_t _token_ranges;
    // NOTICE: _range_idx is used modulo _token_ranges size when accessing
    // the data to ensure that it doesn't go out of bounds
    size_t _range_idx;
    size_t _end_idx;
    std::optional<dht::selective_token_range_sharder> _intersecter;
public:
    token_ranges_owned_by_this_shard(schema_ptr s, primary_or_secondary_t token_ranges)
        :  _s(s)
        , _erm(s->table().get_effective_replication_map())
        , _token_ranges(std::move(token_ranges))
        , _range_idx(random_offset(0, _token_ranges.size() - 1))
        , _end_idx(_range_idx + _token_ranges.size())
    {
        tlogger.debug("Generating token ranges starting from base range {} of {}", _range_idx, _token_ranges.size());
    }

    // Return the next token_range owned by this shard, or nullopt when the
    // iteration ends.
    std::optional<dht::token_range> next() {
        // We may need three or more iterations in the following loop if a
        // vnode doesn't intersect with the given shard at all (such a small
        // vnode is unlikely, but possible). The loop cannot be infinite
        // because each iteration of the loop advances _range_idx.
        for (;;) {
            if (_intersecter) {
                std::optional<dht::token_range> ret = _intersecter->next();
                if (ret) {
                    return ret;
                }
                // done with this range, go to next one
                ++_range_idx;
                _intersecter = std::nullopt;
            }
            if (_range_idx == _end_idx) {
                return std::nullopt;
            }
            // If should_skip(), the range should be skipped. This happens for
            // a secondary range whose primary owning node is still alive.
            while (_token_ranges.should_skip(_range_idx % _token_ranges.size())) {
                ++_range_idx;
                if (_range_idx == _end_idx) {
                    return std::nullopt;
                }
            }
            _intersecter.emplace(_erm->get_sharder(*_s), _token_ranges[_range_idx % _token_ranges.size()], this_shard_id());
        }
    }

    // Same as next(), just return a partition_range instead of token_range
    std::optional<dht::partition_range> next_partition_range() {
        std::optional<dht::token_range> ret = next();
        if (ret) {
            return dht::to_partition_range(*ret);
        } else {
            return std::nullopt;
        }
    }
};

// Precomputed information needed to perform a scan on partition ranges
struct scan_ranges_context {
    schema_ptr s;
    bytes column_name;
    std::optional<std::string> member;

    service::client_state internal_client_state;
    ::shared_ptr<cql3::selection::selection> selection;
    std::unique_ptr<service::query_state> query_state_ptr;
    std::unique_ptr<cql3::query_options> query_options;
    ::lw_shared_ptr<query::read_command> command;
    // The limit on the number of rows of the scan's next page, see
    // next_expiration_page_rows(). 0 before the first page.
    uint32_t page_rows = 0;

    scan_ranges_context(schema_ptr s, service::storage_proxy& proxy, bytes column_name, std::optional<std::string> member)
        : s(s)
        , column_name(column_name)
        , member(member)
        , internal_client_state(service::client_state::internal_tag())
    {
        // FIXME: don't read the entire items - read only parts of it.
        // We must read the key columns (to be able to delete) and also
        // the requested attribute. If the requested attribute is a map's
        // member we may be forced to read the entire map - but it would
        // be good if we can read only the single item of the map - it
        // should be possible (and a must for issue #7751!).
        lw_shared_ptr<const service::pager::paging_state> paging_state = nullptr;
        auto regular_columns =
            s->regular_columns() | std::views::transform(&column_definition::id)
            | std::ranges::to<query::column_id_vector>();
        selection = cql3::selection::selection::wildcard(s);
        query::partition_slice::option_set opts = selection->get_query_options();
        opts.set<query::partition_slice::option::allow_short_read>();
        // It is important that the scan bypass cache to avoid polluting it:
        opts.set<query::partition_slice::option::bypass_cache>();
        std::vector<query::clustering_range> ck_bounds{query::clustering_range::make_open_ended_both_sides()};
        auto partition_slice = query::partition_slice(std::move(ck_bounds), {}, std::move(regular_columns), opts);
        command = ::make_lw_shared<query::read_command>(s->id(), s->version(), partition_slice, proxy.get_max_result_size(partition_slice), query::tombstone_limit(proxy.get_tombstone_limit()));
        tracing::trace_state_ptr trace_state;
        // NOTICE: empty_service_permit is used because the TTL service has fixed parallelism
        query_state_ptr = std::make_unique<service::query_state>(internal_client_state, trace_state, empty_service_permit());
        db::consistency_level cl = db::consistency_level::LOCAL_QUORUM;
        query_options = std::make_unique<cql3::query_options>(cl, std::vector<cql3::raw_value>{});
        query_options = std::make_unique<cql3::query_options>(std::move(query_options), std::move(paging_state));
    }
};

// An expired item is deleted with a tombstone timestamped when the scan read
// the item, not when the deletion is made, so that a write to the item made
// after the read survives the deletion.
//
// But the tombstone can't be much older than the time it's written: its
// timestamp is also that of the deletion's CDC log entry (e.g., the REMOVE
// event of Alternator Streams), and an Alternator Streams reader, which reads
// the entries older than alternator_streams_time_window_s (10 seconds by
// default), can miss an entry added with an older timestamp than that. With
// vnodes, CDC also rejects a write older than its generation leeway (5
// seconds) during a change of CDC generation. So the tombstone is never older
// than max_expiration_tombstone_age, which is well below both, before the
// time it's written. This means that a write made after the read is still
// lost if the deletion is written more than max_expiration_tombstone_age
// after the read.
static constexpr std::chrono::seconds max_expiration_tombstone_age{1};

// The expired items of a page are deleted one by one after the page is read,
// so the deletion of the page's last item should also be written less than
// max_expiration_tombstone_age after the read. Smaller pages don't make the
// scan faster, but they shorten the time from the read of an item to its
// deletion. Besides its limit in bytes, a page has no limit on its number of
// rows, so it can have thousands of rows, and when most of them have
// expired, deleting them takes many seconds.
//
// So the number of rows in a page is limited, to have its read and
// deletions take about target_expiration_page_time, according to the time
// per row of the previous page. The first page of a table's scan has
// min_expiration_page_rows rows, and the limit at most doubles from one page
// to the next, so that pages with no expired items, which take almost no
// time, don't make the limit too large for a page whose items have expired.
// A page can still take longer when the share of expired items changes
// suddenly between pages (e.g., between partitions with many rows ordered by
// their expiration time), or when writes suddenly become much slower.
static constexpr std::chrono::milliseconds target_expiration_page_time{250};
static constexpr uint32_t min_expiration_page_rows = 100;

// Returns the limit on the number of rows of the scan's next page, given the
// limit on the previous page, the number of rows it had, and the time it took
// to read them and delete the expired ones among them.
static uint32_t next_expiration_page_rows(uint32_t limit, size_t rows, std::chrono::steady_clock::duration time) {
    if (rows == 0) {
        return limit;
    }
    uint64_t next = uint64_t(limit) * 2;
    if (time.count() > 0) {
        next = std::min<uint64_t>(next, rows * target_expiration_page_time / time);
    }
    return std::clamp<uint64_t>(next, min_expiration_page_rows, std::numeric_limits<uint32_t>::max());
}

// Scan data in a list of token ranges in one table, looking for expired
// items and deleting them.
// Because of issue #9167, partition_ranges must have a single partition
// range for this code to work correctly.
static future<> scan_table_ranges(
        service::storage_proxy& proxy,
        scan_ranges_context& scan_ctx,
        dht::partition_range_vector&& partition_ranges,
        abort_source& abort_source,
        named_semaphore& page_sem,
        expiration_service::stats& expiration_stats)
{
    const schema_ptr& s = scan_ctx.s;
    throwing_assert(partition_ranges.size() == 1); // otherwise issue #9167 will cause incorrect results.
    // The pager gets its own copy of the command, because it changes it: it
    // sets the command's row limit to the limit of each page it reads. A pager
    // given the same command for the next range would take that limit as its
    // limit on the rows of the whole range, and stop reading the range there.
    auto p = service::pager::query_pagers::pager(proxy, s, scan_ctx.selection, *scan_ctx.query_state_ptr,
            *scan_ctx.query_options, make_lw_shared<query::read_command>(*scan_ctx.command), std::move(partition_ranges), nullptr);
    while (!p->is_exhausted()) {
        if (abort_source.abort_requested()) {
            co_return;
        }
        auto units = co_await get_units(page_sem, 1);
        // Besides this limit on the number of rows (see
        // next_expiration_page_rows()), there is a builtin limit of the
        // page's size in bytes. Setting this limit to 1 is useful for
        // debugging the paging code with moderate-size data.
        const uint32_t limit = std::max(scan_ctx.page_rows, min_expiration_page_rows);
        // Read a page, and if that times out, try again after a small sleep.
        // If we didn't catch the timeout exception, it would cause the scan
        // be aborted and only be restarted at the next scanning period.
        // If we retry too many times, give up and restart the scan later.
        std::unique_ptr<cql3::result_set> rs;
        // The time of the read, for the tombstones of the expired items
        // found in the page (see max_expiration_tombstone_age). It is taken
        // before the read, so a write which the read didn't see is newer.
        api::timestamp_type page_read_ts;
        std::chrono::steady_clock::time_point page_read_time;
        for (int retries=0; ; retries++) {
            page_read_ts = api::new_timestamp();
            page_read_time = std::chrono::steady_clock::now();
            try {
                // FIXME: which timeout?
                rs = co_await p->fetch_page(limit, gc_clock::now(), executor::default_timeout());
                break;
            } catch(exceptions::read_timeout_exception&) {
                tlogger.warn("expiration scanner read timed out, will retry: {}",
                    std::current_exception());
            }
            // If we didn't break out of this loop, add a minimal sleep
            if (retries >= 10) {
                // Don't get stuck forever asking the same page, maybe there's
                // a bug or a real problem in several replicas. Give up on
                // this scan and retry the scan from a random position later,
                // in the next scan period.
                throw runtime_exception("scanner thread failed after too many timeouts for the same page");
            }
            co_await sleep_abortable(std::chrono::seconds(1), abort_source);
        }
        auto rows = rs->rows();
        auto meta = rs->get_metadata().get_names();
        std::optional<unsigned> expiration_column;
        for (unsigned i = 0; i < meta.size(); i++) {
            const cql3::column_specification& col = *meta[i];
            if (col.name->name() == scan_ctx.column_name) {
                expiration_column = i;
                break;
            }
        }
        if (!expiration_column) {
            continue;
        }
        for (const auto& row : rows) {
            const managed_bytes_opt& cell = row[*expiration_column];
            if (!cell) {
                continue;
            }
            auto v = meta[*expiration_column]->type->deserialize(*cell);
            bool expired = false;
            // FIXME: don't recalculate "now" all the time
            auto now = gc_clock::now();
            if (scan_ctx.member) {
                // In this case, the expiration-time attribute we're
                // looking for is a member in a map, saved serialized
                // into bytes using Alternator's serialization (basically
                // a JSON serialized into bytes)
                // FIXME: is it possible to find a specific member of a map
                // without iterating through it like we do here and compare
                // the key?
                for (const auto& entry : value_cast<map_type_impl::native_type>(v)) {
                    if (value_cast<sstring>(entry.first) == std::string_view(*scan_ctx.member)) {
                        const bytes& value = value_cast<bytes>(entry.second);
                        rjson::value json = deserialize_item(value);
                        expired = is_expired(json, now);
                        break;
                    }
                }
            } else {
                // For a real column to contain an expiration time, it
                // must be a numeric type. We currently support decimal
                // (used by Alternator TTL) as well as bigint, int and
                // timestamp (used by CQL per-row TTL).
                switch (meta[*expiration_column]->type->get_kind()) {
                    case abstract_type::kind::decimal:
                        // Used by Alternator TTL for key columns not stored
                        // in the map. The value is in seconds, fractional
                        // part is ignored.
                        expired = is_expired(value_cast<big_decimal>(v), now);
                        break;
                    case abstract_type::kind::long_kind:
                        // Used by CQL per-row TTL. The value is in seconds.
                        expired = is_expired(gc_clock::time_point(std::chrono::seconds(value_cast<int64_t>(v))), now);
                        break;
                    case abstract_type::kind::int32:
                        // Used by CQL per-row TTL. The value is in seconds.
                        // Using int type is not recommended because it will
                        // overflow in 2038, but we support it to allow users
                        // to use existing int columns for expiration.
                        expired = is_expired(gc_clock::time_point(std::chrono::seconds(value_cast<int32_t>(v))), now);
                        break;
                    case abstract_type::kind::timestamp:
                        // Used by CQL per-row TTL. The value is in milliseconds
                        // but we truncate it to gc_clock's precision (whole seconds).
                        expired = is_expired(gc_clock::time_point(std::chrono::duration_cast<gc_clock::duration>(value_cast<db_clock::time_point>(v).time_since_epoch())), now);
                        break;
                    default:
                        // Should never happen - we verified the column's type
                        // before starting the scan.
                        [[unlikely]]
                        on_internal_error(tlogger, format("expiration scanner value of unsupported type {} in column {}", meta[*expiration_column]->type->cql3_type_name(), scan_ctx.column_name) );
                }
            }
            if (expired) {
                expiration_stats.items_deleted++;
                // The tombstone is timestamped when the page was read, but
                // not older than max_expiration_tombstone_age (see above).
                // The timestamp is taken before the following injection
                // point, so a test which pauses there can write the item
                // while its deletion, with an older timestamp, is pending.
                const api::timestamp_type ts = std::max(page_read_ts,
                        api::new_timestamp() - std::chrono::duration_cast<std::chrono::microseconds>(max_expiration_tombstone_age).count());
                // FIXME: if expire_item() throws on timeout, we need to retry it.
                co_await utils::get_local_injector().inject("alternator_ttl_before_expire_item", [&s] (auto& handler) -> future<> {
                    if (s->cf_name() != handler.get("cf_name")) {
                        co_return;
                    }
                    co_await handler.wait_for_message(std::chrono::steady_clock::now() + std::chrono::minutes{5});
                });
                co_await expire_item(proxy, *scan_ctx.query_state_ptr, row, s, ts);
            }
        }
        scan_ctx.page_rows = next_expiration_page_rows(limit, rows.size(), std::chrono::steady_clock::now() - page_read_time);
        // FIXME: once in a while, persist p->state(), so on reboot
        // we don't start from scratch.
    }
}

// scan_table() scans, in one table, data "owned" by this shard, looking for
// expired items and deleting them.
// We consider each node to "own" its primary token ranges, i.e., the tokens
// that this node is their first replica in the ring. Inside the node, each
// shard "owns" subranges of the node's token ranges - according to the node's
// sharding algorithm.
// When a node goes down, the token ranges owned by it will not be scanned by
// it, but this function also has each node take over scanning the token
// ranges whose primary owner is down and this node is the range's secondary
// owner. This is implemented below, separately, for both the tablets case
// and the vnodes case (the latter using the <secondary> case of
// ranges_holder_primary/ranges_holder_secondary above).
// If the TTL (expiration-time scanning) feature is not enabled for this
// table, scan_table() returns false without doing anything. Remember that the
// TTL feature may be enabled later so this function will need to be called
// again when the feature is enabled.
// Currently this function scans the entire table (or, rather the parts owned
// by this shard) at full rate, once. In the future (FIXME) we should consider
// how to pace this scan, how and when to repeat it, how to interleave or
// parallelize scanning of multiple tables, and how to continue scans after a
// reboot.
static future<bool> scan_table(
    service::storage_proxy& proxy,
    data_dictionary::database db,
    gms::gossiper& gossiper,
    schema_ptr s,
    abort_source& abort_source,
    named_semaphore& page_sem,
    expiration_service::stats& expiration_stats)
{
    // Check if an expiration-time attribute is enabled for this table.
    // If not, just return false immediately.
    // FIXME: the setting of the TTL may change in the middle of a long scan!
    std::optional<std::string> attribute_name = db::find_tag(*s, TTL_TAG_KEY);
    if (!attribute_name) {
        co_return false;
    }
    // attribute_name may be one of the schema's columns (in Alternator, this
    // means a key column, in CQL it's a regular column), or an element in
    // Alternator's attrs map encoded in Alternator's JSON encoding (which we
    // decode). If attribute_name is a real column, in Alternator it will have
    // the type decimal, counting seconds since the UNIX epoch, while in CQL
    // it will one of the types bigint or int (counting seconds) or timestamp
    // (counting milliseconds).
    bytes column_name = to_bytes(*attribute_name);
    const column_definition *cd = s->get_column_definition(column_name);
    std::optional<std::string> member;
    if (!cd) {
        member = std::move(attribute_name);
        column_name = bytes(executor::ATTRS_COLUMN_NAME);
        cd = s->get_column_definition(column_name);
        tlogger.info("table {} TTL enabled with attribute {} in {}", s->cf_name(), *member, executor::ATTRS_COLUMN_NAME);
    } else {
        tlogger.info("table {} TTL enabled with attribute {}", s->cf_name(), *attribute_name);
    }
    if (!cd) {
        tlogger.info("table {} TTL column is missing, not scanning", s->cf_name());
        co_return false;
    }
    data_type column_type = cd->type;
    // Verify that the column has the right type: If "member" exists
    // the column must be a map, and if it doesn't, the column must
    // be decimal_type (Alternator), bigint, int or timestamp (CQL).
    // If the column has the wrong type nothing can get expired in
    // this table, and it's pointless to scan it.
    if ((member && column_type->get_kind() != abstract_type::kind::map) ||
        (!member && column_type->get_kind() != abstract_type::kind::decimal &&
         column_type->get_kind() != abstract_type::kind::long_kind &&
         column_type->get_kind() != abstract_type::kind::int32 &&
         column_type->get_kind() != abstract_type::kind::timestamp)) {
        tlogger.info("table {} TTL column has unsupported type, not scanning", s->cf_name());
        co_return false;
    }
    expiration_stats.scan_table++;
    // FIXME: need to pace the scan, not do it all at once.
    scan_ranges_context scan_ctx{s, proxy, std::move(column_name), std::move(member)};

    if (s->table().uses_tablets()) {
        // Search only tablets this shard hosts: O(hosted), not O(tablets in the table).
        // Keep token ranges, not ids: a split or merge renumbers every tablet id.
        std::vector<std::pair<dht::token, dht::token>> candidates;
        {
            auto erm = s->table().get_effective_replication_map();
            const auto& tablet_map = erm->get_tablet_map();
            auto local_tablets = s->table().local_tablet_ids();
            candidates.reserve(local_tablets.size());
            for (auto tid : local_tablets) {
                candidates.emplace_back(tablet_map.get_first_token(tid), tablet_map.get_last_token(tid));
            }
        } // No yield above: the ERM is dropped before any preemption point.
        std::ranges::sort(candidates);
        utils::wait_for_message wfm(std::chrono::minutes(5));
        wfm.as = &abort_source;
        co_await utils::get_local_injector().inject("alternator_ttl_tablet_candidates_collected", wfm, false);

        // Walk each candidate range over the current tablet map, so all
        // children of a split are covered and a merged tablet is scanned once.
        std::optional<dht::token> scanned_up_to;
        for (const auto& [first, last] : candidates) {
            if (scanned_up_to && *scanned_up_to >= last) {
                continue;
            }
            dht::token token = scanned_up_to && *scanned_up_to >= first ? dht::next_token(*scanned_up_to) : first;
            for (;;) {
                if (abort_source.abort_requested()) {
                    co_return true;
                }
                std::optional<locator::tablet_metadata_guard> tablet_guard;
                std::optional<dht::partition_range> range;
                {
                    // Re-check against a fresh ERM: tablets may have moved, split or merged.
                    auto erm = s->table().get_effective_replication_map();
                    const auto& tablet_map = erm->get_tablet_map();
                    auto tid = tablet_map.get_tablet_id(token);
                    scanned_up_to = tablet_map.get_last_token(tid);
                    expiration_stats.tablets_probed++;
                    auto my_host_id = erm->get_topology().my_host_id();
                    auto tablet_token_range = tablet_map.get_token_range(tid);
                    auto tablet_primary_replica = tablet_map.get_primary_replica(tid, erm->get_topology());
                    if (tablet_primary_replica.host == my_host_id && tablet_primary_replica.shard == this_shard_id()) {
                        range = dht::to_partition_range(std::move(tablet_token_range));
                        expiration_stats.tablets_scanned++;
                    } else if (tablet_map.get_tablet_info(tid).replicas.size() > 1) {
                        // The tablet's own replica count, not the keyspace RF: they differ during an RF change.
                        // If each node only scans its own primary ranges, then when any node is
                        // down part of the token range will not get scanned. This can be viewed
                        // as acceptable (when it comes back online, it will resume its scan),
                        // but as noted in issue #9787, we can allow more prompt expiration
                        // by tasking another node to take over scanning of the dead node's primary
                        // ranges. What we do here is that this node will also check expiration
                        // on its *secondary* ranges - but only those whose primary owner is down.
                        auto tablet_secondary_replica = tablet_map.get_secondary_replica(tid, erm->get_topology()); // throws if no secondary replica
                        if (tablet_secondary_replica.host == my_host_id && tablet_secondary_replica.shard == this_shard_id()) {
                            if (!gossiper.is_alive(tablet_primary_replica.host)) {
                                range = dht::to_partition_range(std::move(tablet_token_range));
                                expiration_stats.secondary_tablets_scanned++;
                            }
                        }
                    }
                    if (range) {
                        // Take the tablet guard to protect the tablet while we scan it.
                        tablet_guard.emplace(s->table(), locator::global_tablet_id{s->id(), tid});
                    }
                } // Drop the ERM before the scan so to unblock any tablet operations,
                  // which would otherwise be held up by us keeping the ERM.
                  // tablet_guard blocks only the selected tablet.
                if (range) {
                    // Note that because of issue #9167 we need to run a separate query on each partition range, and can't pass
                    // several of them into one partition_range_vector that is passed to scan_table_ranges().
                    co_await scan_table_ranges(proxy, scan_ctx, {std::move(*range)}, abort_source, page_sem, expiration_stats);
                    tablet_guard.reset();
                } else {
                    co_await coroutine::maybe_yield();
                }
                if (*scanned_up_to >= last) {
                    break;
                }
                token = dht::next_token(*scanned_up_to);
            }
        }
    } else {  // VNodes
        locator::static_effective_replication_map_ptr ermp =
                db.real_database().find_keyspace(s->ks_name()).get_static_effective_replication_map();
        auto* erm = ermp->maybe_as_vnode_effective_replication_map();
        if (!erm) {
            on_internal_error(tlogger, format("Keyspace {} is local", s->ks_name()));
        }
        auto my_host_id = erm->get_topology().my_host_id();
        token_ranges_owned_by_this_shard my_ranges(s, co_await ranges_holder_primary::make(erm, my_host_id));
        while (std::optional<dht::partition_range> range = my_ranges.next_partition_range()) {
            // Note that because of issue #9167 we need to run a separate
            // query on each partition range, and can't pass several of
            // them into one partition_range_vector.
            dht::partition_range_vector partition_ranges;
            partition_ranges.push_back(std::move(*range));
            // FIXME: if scanning a single range fails, including network errors,
            // we fail the entire scan (and rescan from the beginning). Need to
            // reconsider this. Saving the scan position might be a good enough
            // solution for this problem.
            co_await scan_table_ranges(proxy, scan_ctx, std::move(partition_ranges), abort_source, page_sem, expiration_stats);
        }
        // If each node only scans its own primary ranges, then when any node is
        // down part of the token range will not get scanned. This can be viewed
        // as acceptable (when it comes back online, it will resume its scan),
        // but as noted in issue #9787, we can allow more prompt expiration
        // by tasking another node to take over scanning of the dead node's primary
        // ranges. What we do here is that this node will also check expiration
        // on its *secondary* ranges - but only those whose primary owner is down.
        token_ranges_owned_by_this_shard my_secondary_ranges(s, co_await ranges_holder_secondary::make(erm, my_host_id, gossiper));
        while (std::optional<dht::partition_range> range = my_secondary_ranges.next_partition_range()) {
            expiration_stats.secondary_ranges_scanned++;
            dht::partition_range_vector partition_ranges;
            partition_ranges.push_back(std::move(*range));
            co_await scan_table_ranges(proxy, scan_ctx, std::move(partition_ranges), abort_source, page_sem, expiration_stats);
        }
    }
    co_return true;
}


future<> expiration_service::run() {
    // FIXME: don't just tight-loop, think about timing, pace, and
    // store position in durable storage, etc.
    // FIXME: think about working on different tables in parallel.
    // also need to notice when a new table is added, a table is
    // deleted or when ttl is enabled or disabled for a table!
    for (;;) {
        auto start = lowres_clock::now();
        // _db.tables() may change under our feet during a
        // long-living loop, so we must keep our own copy of the list of
        // schemas.
        std::vector<schema_ptr> schemas;
        for (auto cf : _db.get_tables()) {
            schemas.push_back(cf.schema());
        }
        for (schema_ptr s : schemas) {
            co_await coroutine::maybe_yield();
            if (shutting_down()) {
                co_return;
            }
            try {
                co_await scan_table(_proxy, _db, _gossiper, s, _abort_source, _page_sem, _expiration_stats);
            } catch (...) {
                // The scan of a table may fail in the middle for many
                // reasons, including network failure and even the table
                // being removed. We'll continue scanning this table later
                // (if it still exists). In any case it's important to catch
                // the exception and not let the scanning service die for
                // good.
                // If the table has been deleted, it is expected that the scan
                // will fail at some point, and even a warning is excessive.
                if (_db.has_schema(s->ks_name(), s->cf_name())) {
                    tlogger.warn("table {}.{} expiration scan failed: {}",
                        s->ks_name(), s->cf_name(), std::current_exception());
                } else {
                    tlogger.info("expiration scan failed when table {}.{} was deleted",
                        s->ks_name(), s->cf_name());
                }
            }
        }
        _expiration_stats.scan_passes++;
        // The TTL scanner runs above once over all tables, at full steam.
        // After completing such a scan, we sleep until it's time start
        // another scan. TODO: If the scan went too fast, we can slow it down
        // in the next iteration by reducing the scanner's scheduling-group
        // share (if using a separate scheduling group), or introduce
        // finer-grain sleeps into the scanning code.
        std::chrono::milliseconds scan_duration(std::chrono::duration_cast<std::chrono::milliseconds>(lowres_clock::now() - start));
        std::chrono::milliseconds period(long(_db.get_config().alternator_ttl_period_in_seconds() * 1000));
        if (scan_duration < period) {
            try {
                tlogger.info("sleeping {} seconds until next period", (period - scan_duration).count()/1000.0);
                co_await seastar::sleep_abortable(period - scan_duration, _abort_source);
            } catch(seastar::sleep_aborted&) {}
        } else {
                tlogger.warn("scan took {} seconds, longer than period - not sleeping", scan_duration.count()/1000.0);
        }
    }
}

future<> expiration_service::start() {
    // Called by main() on each shard to start the expiration-service
    // thread. Just runs run() in the background and allows stop().
    if (!shutting_down()) {
        _end = run().handle_exception([] (std::exception_ptr ep) {
            tlogger.error("expiration_service failed: {}", ep);
        });
    }
    return make_ready_future<>();
}

future<> expiration_service::stop() {
    if (_abort_source.abort_requested()) {
        throw std::logic_error("expiration_service::stop() called a second time");
    }
    _abort_source.request_abort();
    if (!_end) {
        // if _end is was not set, start() was never called
        return make_ready_future<>();
    }
    return std::move(*_end);
}

expiration_service::stats::stats() {
    _metrics.add_group("expiration", {
        seastar::metrics::make_counter("scan_passes", scan_passes,
            seastar::metrics::description("number of passes over the database"))(alternator_label).set_skip_when_empty(),
        seastar::metrics::make_counter("scan_table", scan_table,
            seastar::metrics::description("number of table scans (counting each scan of each table that enabled expiration)"))(alternator_label).set_skip_when_empty(),
        seastar::metrics::make_counter("items_deleted", items_deleted,
            seastar::metrics::description("number of items deleted after expiration"))(basic_level)(alternator_label).set_skip_when_empty(),
        seastar::metrics::make_counter("secondary_ranges_scanned", secondary_ranges_scanned,
            seastar::metrics::description("number of token ranges scanned by this node while their primary owner was down"))(alternator_label).set_skip_when_empty(),
        seastar::metrics::make_counter("tablets_probed", tablets_probed,
            seastar::metrics::description("number of tablet ownership checks performed by the expiration scan"))(alternator_label).set_skip_when_empty(),
        seastar::metrics::make_counter("tablets_scanned", tablets_scanned,
            seastar::metrics::description("number of tablets scanned by this shard as their primary replica"))(alternator_label).set_skip_when_empty(),
        seastar::metrics::make_counter("secondary_tablets_scanned", secondary_tablets_scanned,
            seastar::metrics::description("number of tablets scanned by this shard as a secondary replica while the primary was down"))(alternator_label).set_skip_when_empty(),
    });
}


} // namespace alternator
