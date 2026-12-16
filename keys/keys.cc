/*
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

module;

import std.compat;
#include "dht/i_partitioner.hh"
#include "clustering_bounds_comparator.hh"
import boost;

module scylla:keys.keys_impl;

import :keys.keys;
import :utils.log;
import :keys.compound_compat;
import :utils.mutable_view;
import :bytes_fwd;
import :bytes;
import :utils.chunked_string;

logging::logger klog("keys");

const legacy_compound_view<partition_key_view::c_type>
partition_key_view::legacy_form(const schema& s) const {
    return { *get_compound_type(s), _bytes };
}

std::strong_ordering
partition_key_view::legacy_tri_compare(const schema& s, partition_key_view o) const {
    auto cmp = legacy_compound_view<c_type>::tri_comparator(*get_compound_type(s));
    return cmp(this->representation(), o.representation());
}

std::strong_ordering
partition_key_view::ring_order_tri_compare(const schema& s, partition_key_view k2) const {
    auto t1 = dht::get_token(s, *this);
    auto t2 = dht::get_token(s, k2);
    if (t1 != t2) {
        return t1 < t2 ? std::strong_ordering::less : std::strong_ordering::greater;
    }
    return legacy_tri_compare(s, k2);
}

partition_key partition_key::from_nodetool_style_string(const schema_ptr s, const sstring& key) {
    std::vector<sstring> vec;
    if (s->partition_key_type()->types().size() == 1) {
        // For a single column partition key. Don't try to split the key
        // See #16596
        vec.push_back(key);
    } else {
        boost::split(vec, key, boost::is_any_of(":"));
    }

    return from_string_components(s, vec);
}

partition_key partition_key::from_string_components(const schema_ptr s, const std::vector<sstring>& components) {
    if (components.size() != s->partition_key_type()->types().size()) {
        throw std::invalid_argument(fmt::format("partition key '{}' has mismatch number of components: expected {}, got {}", components, s->partition_key_type()->types().size(), components.size()));
    }

    auto it = std::begin(components);
    std::vector<bytes> r;
    r.reserve(components.size());
    for (auto t : s->partition_key_type()->types()) {
        r.emplace_back(to_bytes(t->from_string(*it++)));
    }
    return partition_key::from_range(std::move(r));
}

extern "C++" {
auto fmt::formatter<bound_kind>::format(bound_kind k, fmt::format_context& ctx) const
        -> decltype(ctx.out()) {
    std::string_view name;
    switch (k) {
    case bound_kind::excl_end:
        name = "excl end";
        break;
    case bound_kind::incl_start:
        name = "incl start";
        break;
    case bound_kind::incl_end:
        name = "incl end";
        break;
    case bound_kind::excl_start:
        name = "excl start";
        break;
    }
    return fmt::format_to(ctx.out(), "{}", name);
}
}

extern "C++" {
bound_kind invert_kind(bound_kind k) {
    switch (k) {
    case bound_kind::excl_start: return bound_kind::incl_end;
    case bound_kind::incl_start: return bound_kind::excl_end;
    case bound_kind::excl_end:   return bound_kind::incl_start;
    case bound_kind::incl_end:   return bound_kind::excl_start;
    }
    abort();
}
}

extern "C++" {
bound_kind reverse_kind(bound_kind k) {
    switch (k) {
    case bound_kind::excl_start: return bound_kind::excl_end;
    case bound_kind::incl_start: return bound_kind::incl_end;
    case bound_kind::excl_end:   return bound_kind::excl_start;
    case bound_kind::incl_end:   return bound_kind::incl_start;
    }
    on_internal_error(klog, format("reverse_kind(): invalid value for `bound_kind`: {}", static_cast<std::underlying_type_t<bound_kind>>(k)));
}
}

extern "C++" {
int32_t weight(bound_kind k) {
    switch (k) {
    case bound_kind::excl_end:
        return -2;
    case bound_kind::incl_start:
        return -1;
    case bound_kind::incl_end:
        return 1;
    case bound_kind::excl_start:
        return 2;
    }
    abort();
}
}

extern "C++" {
const thread_local constinit clustering_key_prefix bound_view::_empty_prefix = clustering_key_prefix::make_empty();
}

std::ostream&
operator<<(std::ostream& os, const exploded_clustering_prefix& ecp) {
    // Can't pass to_hex() to transform(), since it is overloaded, so wrap:
    auto enhex = [] (auto&& x) { return fmt_hex(x); };
    fmt::print(os, "prefix{{{}}}", fmt::join(ecp._v | std::views::transform(enhex), ":"));
    return os;
}
