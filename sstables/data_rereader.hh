/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <cstdint>
#include <optional>

#include <seastar/core/future.hh>
#include <seastar/core/temporary_buffer.hh>
#include <seastar/util/noncopyable_function.hh>

namespace sstables {

// Reads the byte range [offset, offset + length) of an sstable's Data
// component again, for a reader which found that the bytes it read there
// failed their checksum: the bytes may have come from a corrupt page of the
// object storage page cache - a copy, on the local disk, of bytes which the
// object store holds intact. It returns the bytes as the object store holds
// them - after replacing the cache's pages which hold them, if the reader
// populates the cache (see populate_disk_cache); or nothing if the
// sstable's Data isn't read through the cache, so the bytes which failed their
// checksum came from where the sstable is stored (see storage::reread_data()).
//
// A reader which has one (see make_data_rereader()) checks the bytes it
// returns again, and fails the read as before if they fail their checksum too.
using data_rereader = seastar::noncopyable_function<
        seastar::future<std::optional<seastar::temporary_buffer<char>>>(uint64_t offset, uint64_t length)>;

} // namespace sstables
