/*
 * Copyright (C) 2021-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

module;

#include "serializer_impl.hh"

module scylla:serializer_impl;

import :serializer;
import :utils.managed_bytes_fwd;

namespace ser {

logging::logger serlog("serializer");

} // namespace ser

namespace utils {

extern "C++" {
managed_bytes_view
buffer_view_to_managed_bytes_view(ser::buffer_view<bytes_ostream::fragment_iterator> bv) {
    auto impl = bv.extract_implementation();
    return build_managed_bytes_view_from_internals(
            impl.current,
            impl.next.extract_implementation().current_chunk,
            impl.size
    );
}
}

extern "C++" {
managed_bytes_view_opt
buffer_view_to_managed_bytes_view(std::optional<ser::buffer_view<bytes_ostream::fragment_iterator>> bvo) {
    if (!bvo) {
        return std::nullopt;
    }
    return buffer_view_to_managed_bytes_view(*bvo);
}
}


} // namespace utils
