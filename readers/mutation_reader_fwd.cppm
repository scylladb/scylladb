/*
 * Copyright (C) 2022-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

export module readers.fwd;

import seastarx;

// Attached to the global module: what this declares is defined in
// ordinary headers and translation units.
export extern "C++" {

class mutation_source;
class position_in_partition;
class mutation_reader;
class reader_permit;

namespace streamed_mutation {
    class forwarding_tag;
    using forwarding = bool_class<forwarding_tag>;
}

} // export
