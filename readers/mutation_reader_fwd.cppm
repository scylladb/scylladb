/*
 * Copyright (C) 2022-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

export module scylla:readers.mutation_reader_fwd;

import :seastarx;

export {

extern "C++" class mutation_source;
extern "C++" class position_in_partition;
extern "C++" class mutation_reader;
extern "C++" class reader_permit;

namespace streamed_mutation {
    extern "C++" class forwarding_tag;
    using forwarding = bool_class<forwarding_tag>;
}

} // export
