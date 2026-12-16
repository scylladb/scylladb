/*
 * Copyright (C) 2017-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

export module scylla:sstables.version;

import :seastarx;
import fmt;
import std.compat;

export {

namespace sstables {

enum class sstable_version_types { ka, la, mc, md, me, ms, mt, mu };
enum class sstable_format_types { big };

constexpr std::array<sstable_version_types, 8> all_sstable_versions = {
    sstable_version_types::ka,
    sstable_version_types::la,
    sstable_version_types::mc,
    sstable_version_types::md,
    sstable_version_types::me,
    sstable_version_types::ms,
    sstable_version_types::mt,
    sstable_version_types::mu,
};

constexpr std::array<sstable_version_types, 6> writable_sstable_versions = {
    sstable_version_types::mc,
    sstable_version_types::md,
    sstable_version_types::me,
    sstable_version_types::ms,
    sstable_version_types::mt,
    sstable_version_types::mu,
};

constexpr sstable_version_types oldest_writable_sstable_format = sstable_version_types::mc;

inline auto get_highest_sstable_version() {
    return all_sstable_versions[all_sstable_versions.size() - 1];
}

extern "C++" sstable_version_types version_from_string(std::string_view s);
extern "C++" sstable_format_types format_from_string(std::string_view s);

extern "C++" bool has_summary_and_index(sstable_version_types v);
extern "C++" bool uses_legacy_dk_order(sstable_version_types v);
extern "C++" bool index_keys_have_canonical_nans_and_varints(sstable_version_types v);
extern "C++" bool index_holds_physical_positions(sstable_version_types v);
extern "C++" bool chunk_has_length_framing(sstable_version_types v);
extern "C++" bool supports_incompatible_features(sstable_version_types v);
extern "C++" bool writes_columns_in_schema_order(sstable_version_types v);

extern "C++" { extern const std::unordered_map<sstable_version_types, seastar::sstring, seastar::enum_hash<sstable_version_types>> version_string; }
extern "C++" { extern const std::unordered_map<sstable_format_types, seastar::sstring, seastar::enum_hash<sstable_format_types>> format_string; }

}

template <>
struct fmt::formatter<sstables::sstable_version_types> : fmt::formatter<string_view> {
    template <typename FormatContext>
    auto format(const sstables::sstable_version_types& version, FormatContext& ctx) const {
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

} // export
