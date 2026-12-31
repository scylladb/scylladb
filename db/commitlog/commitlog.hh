/*
 * Modified by ScyllaDB
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.1 and Apache-2.0)
 */

#pragma once

#include <memory>

#include <seastar/core/future.hh>
#include <seastar/core/simple-stream.hh>
#include "replay_position.hh"
#include "commitlog_entry.hh"
#include "db/timeout_clock.hh"
#include "gc_clock.hh"
#include "utils/fragmented_temporary_buffer.hh"

namespace seastar { class file; }

#include "seastarx.hh"

class commitlog_mutation_entry_writer;
class commitlog_raft_batch_writer;

namespace db {

class config;
class rp_set;
class rp_handle;
class commitlog_file_extension;
class extensions;

/*
 * Commit Log tracks every write operation into the system. The aim of
 * the commit log is to be able to successfully recover data that was
 * not stored to disk via the Memtable.
 *
 * This impl is cassandra log format compatible (for what it is worth).
 * The behaviour is similar, but not 100% identical as "stock cl".
 *
 * Files are managed with "normal" file writes (as normal as seastar
 * gets) - no mmapping. Data is kept in internal buffers which, when
 * full, are written to disk (see below). Files are also flushed
 * periodically (or always), ensuring all data is written + writes are
 * complete.
 *
 * In BATCH mode, every write to the log will also send the data to disk
 * + issue a flush and wait for both to complete.
 *
 * In PERIODIC mode, most writes will only add to the internal memory
 * buffers. If the mem buffer is saturated, data is sent to disk, but we
 * don't wait for the write to complete. However, if periodic (timer)
 * flushing has not been done in X ms, we will write + flush to file. In
 * which case we wait for it.
 *
 * The commitlog does not guarantee any ordering between "add" callers
 * (due to the above). The actual order in the commitlog is however
 * identified by the replay_position returned.
 *
 * Like the stock cl, the log segments keep track of the highest dirty
 * (added) internal position for a given table id (cf_id_type / UUID).
 * Code should ensure to use discard_completed_segments with UUID +
 * highest rp once a memtable has been flushed. This will allow
 * discarding used segments. Failure to do so will keep stuff
 * indefinitely.
 */
class commitlog {
public:
    class segment_manager;
    class segment;

    friend class rp_handle;

    struct buffer_and_replay_position {
        fragmented_temporary_buffer buffer;
        replay_position position;
    };
private:
    ::shared_ptr<segment_manager> _segment_manager;
public:
    enum class sync_mode {
        PERIODIC, BATCH
    };
    using force_sync = db::commitlog_force_sync;
    struct config {
        config() = default;
        config(const config&) = default;
        static config from_db_config(const db::config&, seastar::scheduling_group sg, size_t shard_available_memory);

        seastar::scheduling_group sched_group;
        sstring commit_log_location;
        sstring metrics_category_name;
        uint64_t commitlog_total_space_in_mb = 0;
        std::optional<uint64_t> commitlog_flush_threshold_in_mb = {};
        std::optional<uint64_t> commitlog_data_max_lifetime_in_seconds = {};
        // Overwritten by from_db_config; the effective default is in db/config.cc/scylla.yaml.
        uint64_t commitlog_segment_size_in_mb = 32;
        uint64_t commitlog_sync_period_in_ms = 10 * 1000; //TODO: verify default!
        // Max number of segments to keep in pre-alloc reserve.
        // Not (yet) configurable from scylla.conf.
        uint64_t max_reserve_segments = 12;
        // Max active flushes. Default value
        // zero means try to figure it out ourselves
        uint64_t max_active_flushes = 0;

        sync_mode mode = sync_mode::PERIODIC;
        std::string fname_prefix = descriptor::FILENAME_PREFIX;
        // Optional tag appended before the file extension
        // (e.g. entry_tag="variant" produces "CommitLog-4-12345.variant.log").
        // When non-empty, the entry format is determined by the tag.
        std::string descriptor_tag;

        bool use_o_dsync = false;
        bool warn_about_segments_left_on_disk_after_shutdown = true;
        bool allow_going_over_size_limit = false;
        bool allow_fragmented_entries = false;
        // The segment files found on disk at start that this shard deletes
        // (see split_segments_for_delete()) are deleted by replay cleanup:
        // one delete_segments() call with all of them. Live segments are not
        // deleted or recycled before them.
        bool wait_for_replay_cleanup = false;

        // The base segment ID to use.
        // The segment IDs of newly allocated segments will be issued sequentially
        // and will start _right after_ this parameter.
        // If not set, it will be calculated based on the number of milliseconds
        // since boot time.
        // If there are segments to replay which have base IDs greater than
        // this parameter, new segment IDs will start after the largest one
        // of them.
        std::optional<segment_id_type> base_segment_id;

        const db::extensions * extensions = nullptr;
    };

    struct descriptor {
    private:
        sstring _filename;
    public:
        static const std::string SEPARATOR;
        static const std::string FILENAME_PREFIX;
        static const std::string FILENAME_EXTENSION;

        static inline constexpr uint32_t segment_version_1 = 1u;
        static inline constexpr uint32_t segment_version_2 = 2u;
        static inline constexpr uint32_t segment_version_3 = 3u;
        static inline constexpr uint32_t segment_version_4 = 4u;
        static inline constexpr uint32_t current_version = segment_version_4;

        descriptor(descriptor&&) noexcept = default;
        descriptor(const descriptor&) = default;
        descriptor(segment_id_type i, const std::string& fname_prefix, uint32_t v = current_version, sstring = {}, std::string tag = {});
        descriptor(replay_position p, const std::string& fname_prefix = FILENAME_PREFIX);
        descriptor(const std::string& filename, const std::string& fname_prefix = FILENAME_PREFIX);

        sstring filename() const;
        operator replay_position() const;

        const segment_id_type id;
        const uint32_t ver;
        const std::string filename_prefix = FILENAME_PREFIX;
        const std::string descriptor_tag;
    };

    commitlog(commitlog&&) noexcept;
    ~commitlog();

    /**
     * Commitlog is created via a factory func.
     * This of course because it needs to access disk to get up to speed.
     * Optionally, could have an "init" func and require calling this.
     */
    static future<commitlog> create_commitlog(config);

    /**
     * Update a running instance with new config options.
     * Note: only some options (see code part) are actually 
     * applied once started.
     */
    void update_configuration(const config&);

    /**
     * Note: To be able to keep impl out of header file,
     * actual data writing is done via a std::function.
     * If it is proven that this has unacceptable overhead, this can be replace
     * by iter an interface or move segments and stuff into the header. But
     * I hope not.
     *
     * A serializing func is provided along with a parameter indicating the size
     * of data to be written. (See add).
     * Don't write less, absolutely don't write more...
     */
    using output = typename seastar::memory_output_stream<detail::sector_split_iterator>;
    using serializer_func = std::function<void(output&)>;

    /**
     * Add a "Mutation" to the commit log.
     *
     * Resolves with timed_out_error when timeout is reached.
     *
     * @param mutation_func a function that writes 'size' bytes to the log, representing the mutation.
     */
    future<rp_handle> add(const cf_id_type& id, size_t size, db::timeout_clock::time_point timeout, force_sync sync, serializer_func mutation_func);

    /**
     * Template version of add.
     * Resolves with timed_out_error when timeout is reached.
     * @param mu an invocable op that generates the serialized data. (Of size bytes)
     */
    template<typename MutationOp>
    future<rp_handle> add_mutation(const cf_id_type& id, size_t size, db::timeout_clock::time_point timeout, force_sync sync, MutationOp&& mu) {
        return add(id, size, timeout, sync, [mu = std::forward<MutationOp>(mu)](output& out) {
            mu(out);
        });
    }

    /**
     * Template version of add.
     * @param mu an invocable op that generates the serialized data. (Of size bytes)
     */
    template<typename MutationOp>
    future<rp_handle> add_mutation(const cf_id_type& id, size_t size, force_sync sync, MutationOp&& mu) {
        return add_mutation(id, size, db::timeout_clock::time_point::max(), sync, std::forward<MutationOp>(mu));
    }

    /**
     * Add an entry to the commit log.
     * Resolves with timed_out_error when timeout is reached.
     * @param entry_writer a writer responsible for writing the entry
     */
    future<rp_handle> add_entry(const cf_id_type& id, const commitlog_mutation_entry_writer& entry_writer, db::timeout_clock::time_point timeout);


    /**
     * Add N entries to the commit log as a single operation (in a single segment).
     * Resolves with timed_out_error when timeout is reached.
     * @param entry_writers a vector of writers responsible for writing respective entry
     */
    future<utils::chunked_vector<rp_handle>> add_entries(
            utils::chunked_vector<commitlog_mutation_entry_writer> entry_writers, db::timeout_clock::time_point timeout);

    /**
     * Modifies the per-CF dirty cursors of any commit log segments for the column family according to the position
     * given. Discards any commit log segments that are no longer used.
     *
     * @param cfId    the column family ID that was flushed
     * @param rp_set  the replay positions of the flush
     */
    void discard_completed_segments(const cf_id_type&, const rp_set&);

    /**
     * Forces active segment switch.
     * Called from API calls to help tests that need predictable
     * compaction behaviour.
    */
    future<> force_new_active_segment() noexcept;

    /**
     * Disposes of the segment files released up until now that no older file
     * (or an archiver) holds back, and fails if one of them could not be
     * disposed of.
     * Segment delete is done when a segment no longer is active or dirty,
     * thus most often by calls to `discard_completed_segments` above.
    */
    future<> wait_for_pending_deletes();

    /**
     * A 'flush_handler' is invoked when the CL determines that size on disk has
     * exceeded allowable threshold. It is called once for every currently active
     * CF id with the highest replay_position which we would prefer to free "until".
     * I.e. a the highest potentially freeable position in the CL.
     *
     * Whatever the callback does to help (or not) this desire is up to him.
     * This is called synchronously, so callee might want to instigate async ops
     * in the background.
     *
     */
    typedef std::function<void(cf_id_type, replay_position)> flush_handler;
    typedef uint64_t flush_handler_id;

    class flush_handler_anchor {
    public:
        friend class commitlog;
        ~flush_handler_anchor();
        flush_handler_anchor(flush_handler_anchor&&);
        flush_handler_anchor(const flush_handler_anchor&) = delete;

        flush_handler_id release(); // disengage anchor - danger danger.
        void unregister();

    private:
        flush_handler_anchor(commitlog&, flush_handler_id);

        commitlog & _cl;
        flush_handler_id _id;
    };

    flush_handler_anchor add_flush_handler(flush_handler);
    void remove_flush_handler(flush_handler_id);

    /**
     * Returns a vector of the segment names
     */
    std::vector<sstring> get_active_segment_names() const;

    /**
     * Returns a vector of segment paths which were
     * preexisting when this instance of commitlog was created.
     */
    future<std::vector<sstring>> get_segments_to_replay() const;

    /**
     * Delete aforementioned segments, and possible metadata
     * associated with them. With wait_for_replay_cleanup, the files must be
     * exactly the ones found on disk at start that this shard deletes. The
     * call disposes of them, then of the live segment files that waited for
     * them, and fails if any of these fails to be disposed of. Without it, a file
     * that fails to be deleted stays queued and is retried later, so the call
     * can return with it still on disk.
     */
    future<> delete_segments(std::vector<sstring>) const;

    /**
     * Splits segment paths into one group per shard, for delete_segments().
     * All segments written by one shard land in the same group, so that one
     * shard deletes them in order. Names that do not parse go to group 0.
     */
    static std::vector<std::vector<sstring>> split_segments_for_delete(std::vector<sstring> paths, unsigned shards);

    uint64_t get_total_size() const;
    uint64_t get_buffer_size() const;
    uint64_t get_completed_tasks() const;
    uint64_t get_flush_count() const;
    uint64_t get_pending_tasks() const;
    uint64_t get_pending_flushes() const;
    uint64_t get_pending_allocations() const;
    uint64_t get_flush_limit_exceeded_count() const;
    uint64_t get_num_segments_created() const;
    uint64_t get_num_segments_destroyed() const;
    uint64_t get_num_blocked_on_new_segment() const;
    uint64_t get_num_active_allocations() const;


    /**
     * Get number of inactive (finished), segments lingering
     * due to still being dirty
     */
    uint64_t get_num_dirty_segments() const;
    /**
     * Get number of active segments, i.e. still being allocated to
     */
    uint64_t get_num_active_segments() const;

    /**
     * Returns the largest amount of data that can be written in a single "mutation".
     */
    size_t max_record_size() const;

    /**
     * Return max allowed pending flushes (per this shard)
     */
    uint64_t max_active_flushes() const;

    /**
     * Return disk footprint
     */
    uint64_t disk_footprint() const;

    /**
     * Return configured disk footprint limit
     */
    uint64_t disk_limit() const;

    future<> clear();

    const config& active_config() const;

    /**
     * Issues disk sync on all (allocating) segments. I.e. ensures that
     * all data written up until this call is indeed on disk.
     * _However_, if you issue new "add" ops while this is executing,
     * those can/will be missed.
     */
    future<> sync_all_segments();
    /**
     * Shuts everything down and causes any
     * incoming writes to throw exceptions
     */
    future<> shutdown();
    /**
     * Ensure segments are released, even if we don't free the
     * commitlog proper. (hint, our shutdown is "partial")
     */
    future<> release();

    future<std::vector<descriptor>> list_existing_descriptors() const;
    future<std::vector<descriptor>> list_existing_descriptors(const sstring& dir) const;

    future<std::vector<sstring>> list_existing_segments() const;
    future<std::vector<sstring>> list_existing_segments(const sstring& dir) const;

    /**
     * Gets the recorded min timestamp for the given id. Optionally filter by
     * replay position, i.e. skip segments that have top position <= rp_filter
     */
    gc_clock::time_point min_gc_time(const cf_id_type&, const db::replay_position& rp_filter = {}) const;

    // Return the lowest possible replay position across all existing or future commitlog segments.
    // In other words, only positions greater or equal to min_position() can
    // be replayed on the next reboot.
    replay_position min_position() const;

    // The last position written on this shard, whether or not it has reached the
    // disk yet: the end of the newest entry. Every entry added so far is at or below
    // it, and every entry added later is above it. Default-constructed (not valid())
    // if nothing was added since start.
    //
    // Kept as a value of its own, not computed from the newest segment: a closed
    // segment with nothing left to flush leaves the segment list at once, while its
    // file is deleted in the background, so the list can end below the newest entry
    // that is still on disk. And an entry spread over several segments counts only
    // once all of it is written, since a failed one is rolled back.
    replay_position last_written_position() const;

    // Like last_written_position(), but also valid if nothing was added since
    // start: every entry that was added so far, in this run or in earlier runs,
    // is at or below it, and every entry added later is above it. This includes
    // entries added after a restart only if never_reuse_ids() was called.
    replay_position cut_position() const;

    // When the returned future resolves, no segment will get an id that is the
    // same as or lower than the id of an earlier segment, also after restarts.
    // Without this, it can happen if the clock is set back and the files of the
    // earlier segments were already deleted, because the ids begin with the
    // time of the boot.
    //
    // It works by keeping on disk an id that is higher than all those used so
    // far. After a restart the ids begin above it.
    future<> never_reuse_ids();

    struct synced_segment {
        segment_id_type id;
        sstring path;
        // The size of the segment's synced part: the entries before this offset
        // are on disk, and never change.
        uint64_t synced_size;
    };

    /**
     * Returns the segment files of this shard that have synced entries, from
     * the oldest to the newest. This includes the segment that is being written
     * now, and segments that the commitlog doesn't need any more but are kept
     * for the archiver (see segment_archiver).
     * An entry that is spread over several segments is not part of the synced
     * size until all of it is written, because if it fails, it is rolled back.
     * So the result has either all the parts of an entry, or none of them.
     *
     * The result ends with the first segment that can still get entries, or has
     * entries that aren't synced yet, even if newer segments have synced
     * entries. So the entries that a later call adds are always after all the
     * entries of an earlier one. After sync_all_segments(), the result has all
     * the entries that were added before it was called.
     *
     * The synced part of a segment can be read by read_log_file_range() while
     * more entries are added to the segment.
     */
    std::vector<synced_segment> synced_segments() const;

    /**
     * Someone who copies the segments elsewhere, and needs the commitlog to
     * keep a segment until its copy is complete.
     */
    class segment_archiver {
    public:
        enum class action {
            // The file isn't needed any more: it is deleted or recycled. The
            // archiver isn't asked about it again.
            release,
            // Move the file to the archive directory. It then belongs to the
            // archiver, which has to delete it. It isn't replayed on restart,
            // and doesn't count in the commitlog's disk usage, so writes can
            // continue.
            move,
            // Keep the file where it is, together with all the newer ones. They
            // count in the disk usage, so in the end writes have to wait.
            // The commitlog asks again on each tick of its timer (every
            // commitlog_sync_period_in_ms), and when wait_for_pending_deletes()
            // is called: call it when the answer changes. A segment from before
            // start can't wait, because after delete_segments() it must not be
            // replayed again, so it is moved instead.
            wait,
        };

        virtual ~segment_archiver() = default;

        // Called when the commitlog doesn't need a segment any more, to ask
        // what to do with its file. Segments are passed from the oldest to the
        // newest, and nothing is written to them any more. A segment may be
        // passed again if it waited, or if moving it failed. The entries are
        // all before `synced_size`, and what is after it should not be read.
        // For a segment from before start, `synced_size` isn't known, and is
        // the size of the file. Reading it may then fail after the last entry,
        // as in a replay.
        virtual action on_segment_released(segment_id_type id, uint64_t synced_size) noexcept = 0;

        // Called after a segment's file was moved to `path`. `size` is the size
        // of the file, which can be larger than the segment's synced size.
        virtual void on_segment_moved(segment_id_type id, const sstring& path, uint64_t size) noexcept = 0;

        // Called if moving the file failed. Usually it is still where it was,
        // and on_segment_released() is called again later. But after some
        // errors, for example an I/O error, it isn't known where the file is,
        // and the commitlog doesn't dispose of any more segments.
        virtual void on_segment_move_failed(segment_id_type id) noexcept = 0;

        // The archive is a sequence of objects, and the archiver numbers them.
        // Returns a number such that no object with a lower one will ever have
        // entries that are added, on any shard, after this was called. Returns
        // nullopt if that isn't known now. Called only on shard 0.
        virtual future<std::optional<uint64_t>> first_object_of_new_entries() {
            return make_ready_future<std::optional<uint64_t>>();
        }
    };

    /**
     * Sets the archiver, or removes it (nullptr). To get the segments from
     * before start, set it before delete_segments() is called. Unless it is
     * removed, it must stay valid as long as the commitlog exists: files are
     * disposed of also during the shutdown, and after it. Without an archiver,
     * the files are deleted or recycled as if it returned `release`.
     */
    void set_archiver(segment_archiver*) noexcept;
    // May be null.
    segment_archiver* archiver() const noexcept;

    /**
     * The directory that segments are moved to for the archiver: a
     * sub-directory of the commitlog directory, so that a move is only a
     * rename. It is created on the first move.
     */
    sstring archive_directory() const;

    // For testing only. Returns the active segments current position
    // (ignoring chunk overhead etc)
    replay_position current_position() const;
    // Gets sector overhead for size in given segment
    size_t sector_overhead(segment_id_type, size_t) const;

    // (Re-)set data mix lifetime.
    void update_max_data_lifetime(std::optional<uint64_t> commitlog_data_max_lifetime_in_seconds);

    // Whitebox testing. Do not use for production
    void set_oversized_pre_wait_memory_func(std::function<future<>()>);

    using commit_load_reader_func = std::function<future<>(buffer_and_replay_position)>;

    class segment_error : public std::exception {};

    class segment_data_corruption_error: public segment_error {
        std::string _msg;
    public:
        segment_data_corruption_error(std::string_view msg, uint64_t s);
        uint64_t bytes() const {
            return _bytes;
        }
        const char* what() const noexcept override {
            return _msg.c_str();
        }
    private:
        uint64_t _bytes;
    };

    class invalid_segment_format : public segment_error {
        static constexpr const char* _msg = "Not a scylla format commitlog file";
    public:
        const char* what() const noexcept override {
            return _msg;
        }
    };

    class header_checksum_error : public segment_error {
        static constexpr const char* _msg = "Checksum error in file header";
    public:
        const char* what() const noexcept override {
            return _msg;
        }
    };

    class segment_truncation : public segment_error {
        std::string _msg;
        uint64_t _pos;
    public:
        segment_truncation(std::string_view reason, uint64_t position);

        uint64_t position() const;
        const char* what() const noexcept override;
    };

    class replay_state {
    public:
        replay_state();
        ~replay_state();

        // Whether the last thing that was read of the segments that this shard
        // wrote is a part of an oversized entry, and the rest of the entry
        // wasn't read yet.
        bool has_incomplete_entry(shard_id shard) const;
    private:
        friend class commitlog;
        class impl;
        std::unique_ptr<impl> _impl;
    };

    static future<> read_log_file(sstring filename, sstring prefix, commit_load_reader_func, position_type = 0, const db::extensions* = nullptr);
    static future<> read_log_file(const replay_state&, sstring filename, sstring prefix, commit_load_reader_func, position_type = 0, const db::extensions* = nullptr);

    /// \brief Read the entries in the range [begin, end) of a segment file.
    ///
    /// Unlike read_log_file(), this doesn't read the rest of the file, except for its header, so it can
    /// read the new entries of a segment that is still being written.
    ///
    /// Throws a segment_error if the file doesn't begin with the segment's header.
    ///
    /// `begin` and `end` must be 0 or a segment's synced size, as returned by synced_segments(). An
    /// oversized entry has parts in several segments, so to get it, read what one call of synced_segments()
    /// added to all the segments, in order, with the same replay_state. If this fails, start again with
    /// another replay_state: the parts which were already read must not be added to it again.
    static future<> read_log_file_range(const replay_state&, sstring filename, sstring prefix, commit_load_reader_func, uint64_t begin, uint64_t end,
            const db::extensions* = nullptr);

    /// \brief Rename a segment that's not in use by any commitlog instance, e.g. move it to another directory.
    ///
    /// The files that the commitlog file extensions keep for the segment follow it.
    /// The segment is never left without them, even if we crash in the middle.
    static future<> rename_segment(sstring from, sstring to, const db::extensions* = nullptr);
private:
    commitlog(config);

    struct file_range {
        uint64_t begin;
        uint64_t end;
    };
    static future<> do_read_log_file(const replay_state&, sstring filename, sstring prefix, commit_load_reader_func, position_type, const db::extensions*,
            std::optional<file_range>);

    struct entry_writer;
};

}
