/*
 * Modified by ScyllaDB
 * Copyright (C) 2022-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.1 and Apache-2.0)
 */

export module scylla:dht.i_partitioner_fwd;

import std.compat;
import :utils.interval;
import :utils.small_vector;
import :utils.chunked_vector;

export {

namespace sstables {

extern "C++" class key_view;
extern "C++" class decorated_key_view;

}

namespace dht {

extern "C++" class decorated_key;
extern "C++" class ring_position;
extern "C++" class token;
extern "C++" class sharder;

using partition_range = interval<ring_position>;
using token_range = interval<token>;

using partition_range_vector = std::vector<partition_range>;
using token_range_vector = utils::chunked_vector<token_range>;

extern "C++" class decorated_key;

using decorated_key_opt = std::optional<decorated_key>;
}

} // export
