/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <memory>

#include <seastar/core/sharded.hh>
#include <seastar/core/shared_ptr.hh>

#include "schema/schema_fwd.hh"

namespace data_dictionary {
struct storage_options;
}

namespace sstables {

class table_storage_handle;
using table_storage_handle_ptr = seastar::lw_shared_ptr<table_storage_handle>;

// A reference to the directories of a table on local storage. The object
// lives on shard 0, where the storage manager counts the references. Its
// constructor adds the reference to the count, and its destructor removes
// the reference from the count. So the count is always the number of these
// objects. Only storage_manager::acquire_table_directories() makes them.
//
// A counted table_storage_handle on any shard holds the object through a
// foreign_ptr, which destroys the object on shard 0.
class table_directories_ref;
using table_directories_ref_ptr = seastar::foreign_ptr<std::unique_ptr<table_directories_ref>>;

// A handle to the storage of a table, held on one shard.
//
// The storage of a table is the place where its sstables live. On local
// storage, it is the directory of the table in every data directory.
//
// On local storage, the handle keeps the directories of the table in place.
// All shards share them, so the storage manager counts the handles of all
// shards. It removes the directories of a dropped table only when no shard
// holds a handle, see storage_manager::drop_table_directories().
//
// On object storage, the handle is not counted. A table there has no
// directory to create or to remove: each sstable removes its own objects.
//
// The handle is also the only way to tell the sstables manager where an
// sstable lives: sstables_manager::make_sstable() takes a handle, and the
// sstable keeps it. So an sstable can't be made in a directory that nothing
// keeps in place, and its files can be opened by name for as long as the
// sstable object lives.
//
// The table object holds a handle from its construction until it stops.
// Whoever makes an sstable of the table gets the handle from the table, see
// replica::table::get_table_storage().
//
// sstables_manager::open_table_storage() makes a handle, and creates the
// directories of the table if needed. A counted handle holds a
// table_directories_ref, which is removed from the count when the handle is
// destroyed.
class table_storage_handle : public seastar::enable_lw_shared_from_this<table_storage_handle> {
    table_id _id;
    seastar::lw_shared_ptr<const data_dictionary::storage_options> _options;
    // Not null if the storage manager counts the handle. It then removes the
    // directories of a dropped table once the last counted handle is gone.
    // Only the handles to local storage that open_table_storage() makes are
    // counted.
    table_directories_ref_ptr _directories;
    // The handle that this one was derived from with with_options(). It is
    // held so that the storage stays in place.
    table_storage_handle_ptr _parent;
    // See caches_pages().
    bool _caches_pages;
public:
    table_storage_handle(table_id id, seastar::lw_shared_ptr<const data_dictionary::storage_options> options,
            table_directories_ref_ptr directories, table_storage_handle_ptr parent = nullptr);
    table_storage_handle(const table_storage_handle&) = delete;
    table_storage_handle& operator=(const table_storage_handle&) = delete;
    // Defined where table_directories_ref is complete.
    ~table_storage_handle();

    table_id id() const noexcept { return _id; }
    // The storage options of the table. For local storage, they name the
    // directory of the table.
    // The 'disk_cache' option in them is the one which the keyspace had when
    // the handle was made: see caches_pages().
    const seastar::lw_shared_ptr<const data_dictionary::storage_options>& options() const noexcept { return _options; }
    // Whether the sstables of the table read through the object storage page
    // cache: whether its keyspace has the 'disk_cache': 'pages' storage option.
    // ALTER KEYSPACE can change the option while the table's sstables are
    // open, so they ask the handle which they keep (see
    // replica::table::set_caches_pages()), rather than their storage options.
    // A handle made with with_options() answers for the one it was made from.
    bool caches_pages() const noexcept { return _parent ? _parent->_caches_pages : _caches_pages; }
    void set_caches_pages(bool caches) noexcept { _caches_pages = caches; }
    // Returns a handle to the same storage, with other storage options. It
    // keeps this handle alive. It is for sstables of the table that
    // live elsewhere than options() say: in the directory of the table in
    // another data directory, or under another object storage prefix.
    table_storage_handle_ptr with_options(seastar::lw_shared_ptr<const data_dictionary::storage_options> options);
};

} // namespace sstables
