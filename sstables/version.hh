/*
 * Copyright (C) 2017-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <algorithm>
#include <array>
#include <compare>
#include <cstdint>
#include <initializer_list>
#include <type_traits>
#include <utility>
#include <variant>
#include <seastar/core/sstring.hh>
#include <seastar/core/enum.hh>
#include <seastar/util/bool_class.hh>

namespace sstables {

// The version of an sstable, as the code that reads and writes it knows it.
// `mu_parquet` is `mu` with a Parquet Data file (Data.parquet). On disk it
// is a `mu` sstable: see sstable_disk_version_types.
enum class sstable_version_types { ka, la, mc, md, me, ms, mt, mu, mu_parquet };

// The version of an sstable as it is stored outside the sstable: in file
// names, in the sstables registry, in the attributes of the TOC object,
// in streaming metadata, and in configuration. It does not say whether the
// Data file is a Parquet file. The TOC says that, see resolve_version().
// The numeric values of the enumerators are sent over the network
// (`stream_sstable_meta`), so a new version is always added at the end.
// They are equal to those of the same versions in sstable_version_types.
// Unlike sstable_version_types, the disk versions are ordered: a later
// version has a larger enumerator value.
enum class sstable_disk_version_types { ka, la, mc, md, me, ms, mt, mu };

enum class sstable_format_types { big };

// The disk version of `v`.
constexpr sstable_disk_version_types disk_version_of(sstable_version_types v) {
    switch (v) {
    case sstable_version_types::ka: return sstable_disk_version_types::ka;
    case sstable_version_types::la: return sstable_disk_version_types::la;
    case sstable_version_types::mc: return sstable_disk_version_types::mc;
    case sstable_version_types::md: return sstable_disk_version_types::md;
    case sstable_version_types::me: return sstable_disk_version_types::me;
    case sstable_version_types::ms: return sstable_disk_version_types::ms;
    case sstable_version_types::mt: return sstable_disk_version_types::mt;
    case sstable_version_types::mu:
    case sstable_version_types::mu_parquet:
        return sstable_disk_version_types::mu;
    }
    std::unreachable();
}

using parquet_data_file = seastar::bool_class<struct parquet_data_file_tag>;

// The version of an sstable whose disk version is `v`, and whose Data file
// is a Parquet file if `parquet` is true. Only `mu` can have a Parquet Data
// file. Throws std::invalid_argument for another disk version with a
// Parquet Data file.
sstable_version_types resolve_version(sstable_disk_version_types v, parquet_data_file parquet);

// The version that an sstable object is made with. A writer knows the
// version. A loader knows only the disk version, and the sstable resolves
// the version when it reads the TOC.
using sstable_version_or_disk_version = std::variant<sstable_version_types, sstable_disk_version_types>;

// Versions are not ordered. Code that depends on a property of a version
// asks the predicate that names the property (see below), so that a new
// version can have any combination of properties. The ordered comparison
// operators are deleted to keep it that way.
bool operator<(sstable_version_types, sstable_version_types) = delete;
bool operator<=(sstable_version_types, sstable_version_types) = delete;
bool operator>(sstable_version_types, sstable_version_types) = delete;
bool operator>=(sstable_version_types, sstable_version_types) = delete;
std::strong_ordering operator<=>(sstable_version_types, sstable_version_types) = delete;

constexpr bool version_is_one_of(sstable_version_types v, std::initializer_list<sstable_version_types> versions) {
    return std::ranges::find(versions, v) != versions.end();
}

// The Data file has the layout of Cassandra 2.x (`ka`, `la`).
constexpr bool has_kl_data_file(sstable_version_types v) {
    using enum sstable_version_types;
    return version_is_one_of(v, {ka, la});
}

// The Data file has the layout of Cassandra 3.x (`mc` to `mu`),
// and it is read by the `mx` reader.
constexpr bool has_mx_data_file(sstable_version_types v) {
    using enum sstable_version_types;
    return version_is_one_of(v, {mc, md, me, ms, mt, mu});
}

// The Data file is a Parquet file.
constexpr bool has_parquet_data_file(sstable_version_types v) {
    using enum sstable_version_types;
    return version_is_one_of(v, {mu_parquet});
}

// The sstable has CRC.db (an uncompressed Data file) or CompressionInfo.db
// (a compressed Data file). Otherwise the Data file carries its own
// checksums and compression metadata.
constexpr bool has_compression_info_or_crc(sstable_version_types v) {
    using enum sstable_version_types;
    return version_is_one_of(v, {ka, la, mc, md, me, ms, mt, mu});
}

// The current sstable writer can write this version.
// FIXME: add `mu_parquet` once the Parquet writer exists.
constexpr bool is_writable(sstable_version_types v) {
    using enum sstable_version_types;
    return version_is_one_of(v, {mc, md, me, ms, mt, mu});
}

// The sstable has Index.db and Summary.db. Otherwise it has the trie index
// (Partitions.db and Rows.db).
constexpr bool has_summary_and_index(sstable_version_types v) {
    using enum sstable_version_types;
    return version_is_one_of(v, {ka, la, mc, md, me});
}

// The promoted index in Index.db has the `m` layout.
constexpr bool has_mx_promoted_index(sstable_version_types v) {
    using enum sstable_version_types;
    return version_is_one_of(v, {mc, md, me, ms, mt, mu, mu_parquet});
}

// Statistics.db has a serialization header, which records the column
// names and types that the sstable was written with.
constexpr bool has_serialization_header(sstable_version_types v) {
    using enum sstable_version_types;
    return version_is_one_of(v, {mc, md, me, ms, mt, mu, mu_parquet});
}

// Statistics.db lists the generations that the sstable was compacted from.
constexpr bool has_compaction_ancestors(sstable_version_types v) {
    using enum sstable_version_types;
    return version_is_one_of(v, {ka, la});
}

// Statistics.db has a correct maximum local deletion time, whoever wrote it.
// For older versions, only a Scylla-written sstable can be trusted.
constexpr bool has_correct_max_deletion_time(sstable_version_types v) {
    using enum sstable_version_types;
    return version_is_one_of(v, {mc, md, me, ms, mt, mu, mu_parquet});
}

// Statistics.db has correct minimum and maximum clustering keys.
constexpr bool has_correct_min_max_column_names(sstable_version_types v) {
    using enum sstable_version_types;
    return version_is_one_of(v, {md, me, ms, mt, mu, mu_parquet});
}

// Statistics.db records the host that wrote the sstable.
constexpr bool has_originating_host_id(sstable_version_types v) {
    using enum sstable_version_types;
    return version_is_one_of(v, {me, ms, mt, mu, mu_parquet});
}

// Filter.db uses the `m` serialization of the bloom filter.
constexpr bool has_m_format_filter(sstable_version_types v) {
    using enum sstable_version_types;
    return version_is_one_of(v, {mc, md, me, ms, mt, mu, mu_parquet});
}

// The checksums of the Data file have the `m` layout. The chunk checksums
// (in CRC.db or in a compressed Data file) and the digest use CRC32, and the
// digest of a compressed Data file also covers the chunk checksums.
// Otherwise they have the `k`/`l` layout, which uses Adler-32.
// A Parquet Data file has neither: its pages carry their own checksums.
constexpr bool has_m_format_checksums(sstable_version_types v) {
    using enum sstable_version_types;
    return version_is_one_of(v, {mc, md, me, ms, mt, mu});
}

// The version can store a table with compact storage. A Parquet Data file
// takes its column names from the serialization header, which does not hold
// for a dense table.
constexpr bool supports_compact_storage(sstable_version_types v) {
    using enum sstable_version_types;
    return version_is_one_of(v, {ka, la, mc, md, me, ms, mt, mu});
}

// Decorated keys in sstables and memtables are ordered by a bytewise comparison
// of their "legacy form".
// Due to a design mistake, `ms` was the one format with index encoding designed
// for the other (column-wise, wrong) ordering.
// All `ms` files which were ever actually produced are compatible with the legacy
// ordering anyway, because some asserts in the writer would prevent the creation
// of an sstable which doesn't match that ordering.
// Nevertheless, index readers have to know when they are dealing with `ms`, because
// it uses a specific encoding of partition keys in the index.
constexpr bool uses_legacy_dk_order(sstable_version_types v) {
    using enum sstable_version_types;
    return version_is_one_of(v, {ka, la, mc, md, me, mt, mu, mu_parquet});
}

// The keys of the trie-based indexes encode the NaNs of float and double, and
// the varints with redundant sign bytes, in the canonical way, which orders them like
// the comparators of these types do (see canonical_nans_and_varints).
// The indexes of `ms` and `mt` were always written with the old encoding, and the
// versions of Scylla which know only that one search every index of these formats
// with it. So these formats keep it. Those versions can't read `mu`.
constexpr bool index_keys_have_canonical_nans_and_varints(sstable_version_types v) {
    using enum sstable_version_types;
    return version_is_one_of(v, {mu, mu_parquet});
}

// The index of a compressed sstable holds physical (chunk position,
// chunk size, offset inside chunk) rather than logical (i.e. pre-compression)
// positions of rows and partitions. An uncompressed sstable always holds logical
// positions. The index of a Parquet Data file holds row ordinals.
constexpr bool index_holds_physical_positions(sstable_version_types v) {
    using enum sstable_version_types;
    return version_is_one_of(v, {mu});
}

// Physically indexed formats put the compressed length in a header and a footer
// for each chunk. Use the header to find the next chunk. Use the footer to find
// the previous chunk. Thus, a reader can move in both directions in Data.db
// without CompressionInfo.db.
constexpr bool chunk_has_length_framing(sstable_version_types v) {
    return index_holds_physical_positions(v);
}

// Every Scylla version that can read these formats checks the
// IncompatibleFeatures entry of Scylla.db. Older Scylla versions skip it.
constexpr bool supports_incompatible_features(sstable_version_types v) {
    using enum sstable_version_types;
    return version_is_one_of(v, {mu, mu_parquet});
}

// The cells of a row are in the order of the columns in the
// serialization header. Earlier formats follow Cassandra and put all simple
// columns before all complex (multi-cell) ones.
constexpr bool writes_columns_in_schema_order(sstable_version_types v) {
    using enum sstable_version_types;
    return version_is_one_of(v, {mu, mu_parquet});
}

// Returns true if `a` is an older version than `b`. This is the only order
// between versions. `upgradesstables` uses it to find the sstables that a
// newer version supersedes. It compares the enumerators, so it counts
// `mu_parquet` as newer than `mu`.
constexpr bool is_older_version(sstable_version_types a, sstable_version_types b) {
    return std::to_underlying(a) < std::to_underlying(b);
}

// A set of sstable versions, or of disk versions.
template <typename Version>
class basic_sstable_version_set {
    uint32_t _mask = 0;

    static constexpr uint32_t bit(Version v) {
        return uint32_t(1) << std::to_underlying(v);
    }
public:
    constexpr basic_sstable_version_set() = default;
    constexpr basic_sstable_version_set(std::initializer_list<Version> versions) {
        for (auto v : versions) {
            insert(v);
        }
    }
    constexpr void insert(Version v) {
        _mask |= bit(v);
    }
    constexpr bool contains(Version v) const {
        return _mask & bit(v);
    }
    constexpr basic_sstable_version_set& operator|=(const basic_sstable_version_set& o) {
        _mask |= o._mask;
        return *this;
    }
    friend constexpr basic_sstable_version_set operator|(basic_sstable_version_set a, const basic_sstable_version_set& b) {
        return a |= b;
    }
    constexpr bool operator==(const basic_sstable_version_set&) const = default;
};

using sstable_version_set = basic_sstable_version_set<sstable_version_types>;
using sstable_disk_version_set = basic_sstable_version_set<sstable_disk_version_types>;

// The versions that tests loop over.
// FIXME: add `mu_parquet` once the Parquet reader exists.
constexpr auto all_sstable_versions = std::to_array<sstable_version_types>({
    sstable_version_types::ka,
    sstable_version_types::la,
    sstable_version_types::mc,
    sstable_version_types::md,
    sstable_version_types::me,
    sstable_version_types::ms,
    sstable_version_types::mt,
    sstable_version_types::mu,
});

// The versions in all_sstable_versions for which is_writable() is true.
// FIXME: add `mu_parquet` once the Parquet writer exists.
constexpr auto writable_sstable_versions = std::to_array<sstable_version_types>({
    sstable_version_types::mc,
    sstable_version_types::md,
    sstable_version_types::me,
    sstable_version_types::ms,
    sstable_version_types::mt,
    sstable_version_types::mu,
});

constexpr sstable_version_types oldest_writable_sstable_format = sstable_version_types::mc;

// The newest version with a native Data file. It is the default version of
// sstables that tests create.
constexpr sstable_version_types get_highest_sstable_version() {
    return sstable_version_types::mu;
}

// Parses the name of a disk version, as in a file name.
sstable_disk_version_types version_from_string(std::string_view s);
sstable_format_types format_from_string(std::string_view s);

// Parses a version and a format that were stored together: in the sstables
// registry, or in the attributes of the TOC object. Throws for an unknown
// version or format.
sstable_disk_version_types version_and_format_from_strings(std::string_view version, std::string_view format);

// The names of the disk versions, as in file names.
extern const std::unordered_map<sstable_disk_version_types, seastar::sstring, seastar::enum_hash<sstable_disk_version_types>> version_string;
extern const std::unordered_map<sstable_format_types, seastar::sstring, seastar::enum_hash<sstable_format_types>> format_string;

// The name of `v` in logs and messages. It is the name of the disk version,
// except that it also tells a Parquet Data file apart. Never store it: a
// name that is stored is that of the disk version (see version_string).
std::string_view version_display_name(sstable_version_types v);

// Parses a display name (see version_display_name()), for the command-line
// options of the tools. Throws std::out_of_range for an unknown name.
sstable_version_types version_from_display_name(std::string_view s);

}

// Formats the display name, see version_display_name().
template <>
struct fmt::formatter<sstables::sstable_version_types> : fmt::formatter<string_view> {
    template <typename FormatContext>
    auto format(const sstables::sstable_version_types& version, FormatContext& ctx) const {
        return fmt::format_to(ctx.out(), "{}", sstables::version_display_name(version));
    }
};

template <>
struct fmt::formatter<sstables::sstable_disk_version_types> : fmt::formatter<string_view> {
    template <typename FormatContext>
    auto format(const sstables::sstable_disk_version_types& version, FormatContext& ctx) const {
        return fmt::format_to(ctx.out(), "{}", sstables::version_string.at(version));
    }
};

template <>
struct fmt::formatter<sstables::sstable_format_types> : fmt::formatter<string_view> {
    template <typename FormatContext>
    auto format(const sstables::sstable_format_types& format, FormatContext& ctx) const {
        return fmt::format_to(ctx.out(), "{}", sstables::format_string.at(format));
    }
};
