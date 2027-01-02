/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "idl/frozen_mutation.idl.hh"
#include "idl/mutation.idl.hh"
#include "idl/replay_position.idl.hh"
#include "idl/uuid.idl.hh"

namespace db {
namespace pitr {

struct archived_column {
    bytes name;
    sstring type;
};

struct archived_columns {
    utils::chunked_vector<db::pitr::archived_column> columns;
    uint32_t n_static;
};

struct archived_write {
    db::replay_position position;
    std::optional<db::pitr::archived_columns> columns;
    // archive_writer relies on this being the last field.
    frozen_mutation mutation;
};

struct section_encryption {
    std::map<sstring, sstring> options;
    std::optional<bytes> key_id;
    bytes salt;
    bytes tag;
};

struct table_section {
    table_id table;
    uint32_t shard;
    uint64_t offset;
    uint64_t size;
    uint64_t uncompressed_size;
    uint64_t writes;
    api::timestamp_type min_timestamp;
    api::timestamp_type max_timestamp;
    std::optional<db::pitr::section_encryption> encryption;
};

struct archive_footer {
    utils::chunked_vector<db::pitr::table_section> sections;
    utils::chunked_vector<db::replay_position> archived_until;
};

// These two are final because a reader has to know their size before it reads
// them.

struct archive_block_header final {
    uint32_t size;
    uint32_t uncompressed_size;
    uint32_t checksum;
};

struct archive_trailer final {
    uint32_t footer_size;
    uint32_t version;
    uint32_t checksum;
    uint64_t magic;
};

}
}
