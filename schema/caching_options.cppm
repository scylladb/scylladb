/*
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

export module schema.caching_options;

import std.compat;
import seastarx;

// Attached to the global module: ordinary translation units define or
// forward-declare what this declares.
export extern "C++" {

class schema;

class caching_options {
    // For Origin, the default value for the row is "NONE". However, since our
    // row_cache will cache both keys and rows, we will default to ALL.
    //
    // FIXME: We don't yet make any changes to our caching policies based on
    // this (and maybe we shouldn't)
    static constexpr auto default_key = "ALL";
    static constexpr auto default_row = "ALL";

    sstring _key_cache;
    sstring _row_cache;
    bool _enabled = true;
    caching_options(sstring k, sstring r, bool enabled);

    friend class schema;
    caching_options();
public:
    // do not used schema.cdc_options().enabled(), use cdc::cdc_enabled(schema)
    // instead. This is because cdc_enabled() also checks for CDC being enabled
    // by a vector index.
    bool enabled() const {
        return _enabled;
    }

    std::map<sstring, sstring> to_map() const;

    sstring to_sstring() const;

    static caching_options get_disabled_caching_options();
    static caching_options from_map(const std::map<sstring, sstring>& map);
    static caching_options from_sstring(const sstring& str);

    bool operator==(const caching_options& other) const = default;
};

} // export
