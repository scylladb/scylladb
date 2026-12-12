/*
 * Modified by ScyllaDB
 * Copyright (C) 2017-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <memory>

#include <seastar/core/future.hh>
#include <seastar/core/sstring.hh>

#include "seastarx.hh"

namespace utils {
class directories;
} // namespace utils

namespace db {
class extensions;
} // namespace db

namespace db::hints {

/// A helper class which tracks hints directory creation
/// and allows to perform hints directory initialization lazily.
class directory_initializer {
private:
    class impl;
    ::std::shared_ptr<impl> _impl;

    directory_initializer(::std::shared_ptr<impl> impl);

public:
    /// Creates an initializer that does nothing. Useful in tests.
    static directory_initializer make_dummy() noexcept {
        return {nullptr};
    }
    /// \param extensions The extensions whose commitlog file extensions must follow segments moved
    ///                   during rebalancing. Must outlive the initializer.
    static future<directory_initializer> make(utils::directories& dirs, sstring hints_directory, const db::extensions* extensions);

    future<> ensure_created_and_verified();
    future<> ensure_rebalanced();
};

} // namespace db::hints
