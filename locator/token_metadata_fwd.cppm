/*
 * Copyright (C) 2023-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.1 and Apache-2.0)
 */

export module locator.token_metadata.fwd;

import seastarx;

// Attached to the global module: what this declares is defined in
// ordinary headers and translation units.
export extern "C++" {

namespace locator {

class token_metadata;

using token_metadata_ptr = lw_shared_ptr<const token_metadata>;
using mutable_token_metadata_ptr = lw_shared_ptr<token_metadata>;

} // namespace locator

} // export
