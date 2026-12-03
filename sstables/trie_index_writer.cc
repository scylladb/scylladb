/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "sstables/trie_index_writer.hh"
#include "sstables/sstables.hh"
#include "sstables/storage.hh"
#include "sstables/writer.hh"
#include "sstables/writer_impl.hh"
#include "utils/assert.hh"

namespace sstables {

static uint32_t close_digest_writer(std::unique_ptr<file_writer>& w) {
    auto writer = std::move(w);
    writer->close();
    auto chksum_wr = static_cast<crc32_digest_file_writer*>(writer.get());
    return chksum_wr->full_checksum();
}

trie_index_writer::trie_index_writer(sstable& sst)
        : _sst(sst) {
    // The compressed data stream has set the chunk length in the compression
    // component, so the sstable can build the encoding now, the same way as a
    // reader does.
    auto position_encoding = _sst.get_bti_position_encoding();
    // The encoding of the keys depends on the format, like the one of the positions.
    const auto canonical = canonical_nans_and_varints(index_keys_have_canonical_nans_and_varints(_sst.get_version()));
    auto out = _sst._storage->make_data_or_index_sink(_sst, component_type::Rows).get();
    _rows_writer = std::make_unique<crc32_digest_file_writer>(std::move(out), _sst.sstable_buffer_size, component_name(_sst, component_type::Rows));
    _row_index_writer = trie::bti_row_index_writer(_sst.get_version(), canonical, *_rows_writer, position_encoding);
    out = _sst._storage->make_data_or_index_sink(_sst, component_type::Partitions).get();
    _partitions_writer = std::make_unique<crc32_digest_file_writer>(std::move(out), _sst.sstable_buffer_size, component_name(_sst, component_type::Partitions));
    _partition_index_writer = trie::bti_partition_index_writer(_sst.get_version(), canonical, *_partitions_writer, position_encoding);
}

trie_index_writer::~trie_index_writer() {
    // An index file that is still open wasn't finished, because the write failed.
    // (On success, finish() takes the file writers out when it closes them).
    if (_partitions_writer && _partition_index_writer) {
        _partition_index_writer->abandon();
    }
    if (_rows_writer && _row_index_writer) {
        _row_index_writer->abandon();
    }
    auto close_writer = [](auto& writer) {
        if (writer) {
            try {
                writer->close();
            } catch (...) {
                sstlog.error("writer failed to close file: {:t}", std::current_exception());
            }
        }
    };
    close_writer(_partitions_writer);
    close_writer(_rows_writer);
}

// The caller starts and ends each partition in turn. A missing end would
// silently drop a partition from Partitions.db, so the order is checked.

void trie_index_writer::start_partition(const dht::decorated_key& dk, sstable_position partition_position) {
    throwing_assert(!_current_partition_position);
    _current_dk = dk;
    _current_partition_position = partition_position;
}

void trie_index_writer::add_row_index_block(const schema& s, const clustering_info& first, const clustering_info& last,
        sstable_position block_position, const deletion_time& preceding_range_tombstone) {
    throwing_assert(_current_partition_position);
    _row_index_writer->add(
        s,
        first,
        last,
        _current_partition_position.value(),
        block_position,
        preceding_range_tombstone
    );
}

void trie_index_writer::end_partition(const schema& s, const utils::hashed_key& hash, sstable_position partition_end,
        const key& partition_key, const deletion_time& partition_tombstone) {
    throwing_assert(_current_partition_position && _current_dk);
    auto partitions_db_payload = _row_index_writer->finish(
        s,
        std::exchange(_current_partition_position, std::nullopt).value(),
        partition_end,
        partition_key,
        partition_tombstone
    );
    _partition_index_writer->add(
        s,
        *std::exchange(_current_dk, std::nullopt),
        hash,
        partitions_db_payload
    );
}

void trie_index_writer::finish(const key& first_key, const key& last_key) {
    throwing_assert(!_current_partition_position);
    _sst._partitions_db_footer = std::move(*_partition_index_writer).finish(
        first_key,
        last_key);
    _sst.get_components_digests().map[component_type::Partitions] = close_digest_writer(_partitions_writer);
    _row_index_writer->finish_file();
    _sst.get_components_digests().map[component_type::Rows] = close_digest_writer(_rows_writer);
}

} // namespace sstables
