/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <optional>

#include <seastar/core/abort_source.hh>
#include <seastar/core/future.hh>
#include <seastar/core/iostream.hh>
#include <seastar/core/sstring.hh>
#include <seastar/core/temporary_buffer.hh>

#include "db/pitr/archive_format.hh"
#include "db/pitr/archive_storage.hh"
#include "seastarx.hh"
#include "utils/chunked_vector.hh"

namespace db::pitr {

/// Reads one table's sections of an archive object from the object storage, with
/// as few requests as possible. A small object is downloaded whole, with one
/// request. A large one needs one request for the footer, and another for the
/// sections, or one for each section if they are large.
///
/// Throws malformed_archive_error only if the object itself is damaged or
/// missing. If only the download failed, which trying again may solve, it
/// throws another error.
class archive_reader {
    // Requests cost money and time, but so does downloading what isn't needed.
    // Also limits the memory that a reader uses.
    static constexpr uint64_t max_download = 1 << 20;

    const archive_storage& _storage;
    sstring _key;
    uint64_t _size;
    abort_source& _as;
    // The part of the object that was downloaded, from this offset: the whole
    // object if it is small, and otherwise the sections, if they are small.
    utils::chunked_vector<temporary_buffer<char>> _downloaded;
    uint64_t _downloaded_offset = 0;
    uint64_t _downloaded_size = 0;
public:
    /// `size` is the size of the object, from its name.
    archive_reader(const archive_storage& storage, sstring key, uint64_t size, abort_source& as);

    /// Must be called first, and only once.
    future<archive_footer> footer();
    /// Must be called after footer(), with the sections that will be read, which
    /// are next to each other in the object. Returns whether they are small. Then
    /// they were all downloaded, so reading them doesn't hold a connection.
    future<bool> prepare(uint64_t offset, uint64_t size);
    /// The reader must stay alive until the section is closed. `cipher` must be
    /// set if the section is encrypted.
    section_reader section(const table_section& section, std::optional<section_cipher> cipher, uint64_t max_type_depth);
private:
    // Ends only after it gave all that was asked for. Otherwise it fails.
    input_stream<char> open(uint64_t offset, uint64_t size);
    future<utils::chunked_vector<temporary_buffer<char>>> download(uint64_t offset, uint64_t size);
    // Throws malformed_archive_error if the object doesn't exist, or its size
    // is wrong.
    future<> check_object();
};

}
