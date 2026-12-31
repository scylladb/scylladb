/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
#pragma once

#include "types.hh"
#include "dht/i_partitioner_fwd.hh"
#include "schema/schema_fwd.hh"
#include "utils/chunked_vector.hh"
#include "write_buffer.hh"
#include "utils/log_heap.hh"
#include "segment_stats.hh"
#include "segment_ref.hh"
#include <seastar/core/abort_source.hh>
#include <seastar/core/format.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/util/noncopyable_function.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include "mutation_writer/token_group_based_splitting_writer.hh"
#include <algorithm>
#include <array>
#include <limits>
#include <ranges>
#include <optional>
#include <vector>
#include <functional>
#include <utility>

namespace replica {
class compaction_group;
} // namespace replica

namespace replica::logstor {

extern seastar::logger logstor_logger;

class primary_index;
struct segment_descriptor;
class segment_set;
struct separator_buffer;
class logstor_group;

// What the separator owes the index for one record it rewrote: the entry that pointed at the record
// in the segment it came from has to point at the copy the separator wrote. There is one of these
// per record, which is why it is a struct rather than a closure - a closure carrying a key does not
// fit inside a noncopyable_function and would take a heap allocation of its own on every write.
struct separator_index_update {
    primary_index* index;
    primary_index_key key;
    record_location prev_location;

    void operator()(record_location new_location, seastar::gate::holder) const;
};

using split_target_group = std::function<logstor_group&(log_segment_id, dht::token first_token, dht::token last_token)>;

// The separator buffer pool is sized for one buffer per compaction group - the one the group writes
// into - plus this reserve, which covers the second buffer a group holds while its flush is writing
// the first one out. It therefore bounds how many groups can be flushing while every other group
// still holds the buffer it writes into; beyond that a group waits for a buffer to come back, which
// is the same back-pressure it already takes when its own flush is in flight.
constexpr size_t separator_flush_reserve = 16;

inline constexpr log_heap_options segment_descriptor_hist_options(4 * 1024, 3, 128 * 1024);

struct segment_descriptor : public log_heap_hook<segment_descriptor_hist_options> {
    // free_space = segment_size - record_bytes
    // initially set to segment_size
    // when writing records, decrease by the record frame sizes written
    // when freeing a record, increase by that record's frame size
    size_t free_space{0};
    size_t record_count{0};
    segment_set* owner{nullptr}; // non-owning, set when added to a segment_set
    int ref_count{0};
    // Position in segment_set::_segment_list, set to no_index when the segment has no owner.
    static constexpr uint32_t no_index = std::numeric_limits<uint32_t>::max();
    uint32_t index_in_set{no_index};
    // The sequence of the latest use of the segment, which each valid chunk of the segment also
    // has, except between take_segment() and the write of the first chunk. reset() keeps it.
    segment_sequence seq{0};
    // A kept segment is not freed when its last reference goes, because the index can still point
    // into the segment.
    bool kept{false};

    void reset(size_t segment_size) noexcept {
        free_space = segment_size;
        record_count = 0;
    }

    // The frame sizes of the live records of the segment summed, their padding excluded.
    size_t record_bytes(size_t segment_size) const noexcept {
        return segment_size - free_space;
    }

    bool has_live_records() const noexcept {
        return record_count > 0;
    }

    // Returns true if a reference other than the one of the segment set holds the segment, for
    // example the reference of a record stream source. The removal of such a segment from its set
    // does not free the segment, so compaction of it frees no space until the reference is released.
    // The segment must be in a segment set, because the set holds one reference.
    bool is_held() const noexcept {
        return ref_count > 1;
    }

    void on_write(size_t record_bytes, size_t cnt = 1) noexcept {
        free_space -= record_bytes;
        record_count += cnt;
    }

    void on_write(record_location loc) noexcept {
        on_write(loc.size);
    }

    void on_free(size_t record_bytes, size_t cnt = 1) noexcept {
        free_space += record_bytes;
        record_count -= cnt;
    }

    void on_free(record_location loc) noexcept {
        on_free(loc.size);
    }
};

using segment_descriptor_hist = log_heap<segment_descriptor, segment_descriptor_hist_options>;

// The segments of one compaction group, and the statistics of their live record bytes.
class segment_set {
public:
    // `shard_stats` are the shard-wide statistics. All the sets of the shard add their changes to
    // them. Thus, the shard can read its utilization from one field, and it does not have to walk
    // over the groups. Use nullptr for a set that is not part of a shard, for example in a test.
    explicit segment_set(size_t segment_size, shard_segment_totals* shard_stats = nullptr) noexcept
        : _segment_size(segment_size)
        , _shard_stats(shard_stats) {
        // The set calculates the live record bytes and the utilization of a segment from its free
        // space and from the segment size. Thus, a set without a segment size cannot account for
        // its segments.
        if (_segment_size == 0) {
            on_fatal_internal_error(logstor_logger, "segment_set created with a zero segment size");
        }
    }

    // Descriptors point back at their set and are linked into its containers, so a set cannot
    // be copied or moved without leaving all of them dangling.
    segment_set(const segment_set&) = delete;
    segment_set& operator=(const segment_set&) = delete;
    segment_set(segment_set&&) = delete;
    segment_set& operator=(segment_set&&) = delete;

    ~segment_set() {
        if (_reserved_rooms != 0) {
            on_fatal_internal_error(logstor_logger, "Destroying a segment set that has a reserved room");
        }
        clear();
    }

    // Moves `desc` from `other` to this set. The reference that `other` holds on the segment goes to
    // this set, so the reference count of the segment does not change.
    // Throws if this set cannot grow, in which case nothing is modified.
    void move_segment_from(segment_set& other, segment_descriptor& desc) {
        // Make room before unlinking, so that failing to grow leaves the segment in `other`.
        reserve_one();
        other.unlink(desc);
        link(desc);
    }

    future<> merge(segment_set& other) {
        while (!other.empty()) {
            // Each move reserves room for its segment. Reserving per segment rather than for all
            // of them up front also covers `other` growing while this yields, which link() could
            // not report, being noexcept.
            move_segment_from(other, *other._segment_list.back());
            co_await coroutine::maybe_yield();
        }
    }

    // Throws if the set cannot grow, in which case nothing is modified.
    void add_segment(segment_descriptor& desc) {
        if (desc.owner) {
            on_internal_error(logstor_logger, "add_segment called for segment that has an owner");
        }
        reserve_one();
        link(desc);
        ++desc.ref_count;
    }

    // Holds the room for one more segment in a segment set. add_segment(desc, room) uses the room
    // and cannot fail, also when the set gets other segments before that call.
    // The set must outlive the room.
    class reserved_room {
        segment_set* _set;

        friend class segment_set;

        explicit reserved_room(segment_set& set) noexcept
            : _set(&set) {
            ++_set->_reserved_rooms;
        }

        void release() noexcept {
            if (_set) {
                --_set->_reserved_rooms;
                _set = nullptr;
            }
        }

    public:
        reserved_room(reserved_room&& other) noexcept
            : _set(std::exchange(other._set, nullptr)) {
        }
        reserved_room& operator=(reserved_room&&) = delete;

        ~reserved_room() {
            release();
        }
    };

    // Returns the room for one more segment.
    // Throws std::bad_alloc if the set cannot grow, and then the set does not change.
    reserved_room reserve_room() {
        reserve_one();
        return reserved_room(*this);
    }

    // Adds the segment in a room that reserve_room() of this set returned.
    void add_segment(segment_descriptor& desc, reserved_room room) noexcept {
        if (desc.owner) {
            on_fatal_internal_error(logstor_logger, "Attempted to add a segment that has an owner to a segment set");
        }
        if (room._set != this) {
            on_fatal_internal_error(logstor_logger, "Attempted to add a segment in the room of another segment set");
        }
        room.release();
        link(desc);
        ++desc.ref_count;
    }

    // Accounts a record that was freed from a segment of this set. `freed_bytes` is the space the
    // record gave back, which the caller has already added to the free space of the descriptor.
    void update_segment(segment_descriptor& desc, size_t freed_bytes) noexcept {
        // Freeing more than the set holds means its live bytes have drifted from its segments, and
        // the wrap that would follow turns them into a huge number rather than a small one, which
        // the size a tablet reports for itself is then read from. Abort over carrying that.
        if (freed_bytes > _stats.live_record_bytes) [[unlikely]] {
            on_fatal_internal_error(logstor_logger, format("freeing {} bytes from a set holding {} live record bytes", freed_bytes, _stats.live_record_bytes));
        }
        _segments.adjust_up(desc);
        const auto record_bytes = desc.record_bytes(_segment_size);
        const auto old_bucket = utilization_bucket_of(record_bytes + freed_bytes, _segment_size);
        const auto new_bucket = utilization_bucket_of(record_bytes, _segment_size);
        _stats.free_from_segment(freed_bytes, record_bytes, old_bucket, new_bucket);
        if (_shard_stats) {
            _shard_stats->free_from_segment(freed_bytes, record_bytes, old_bucket, new_bucket);
        }
    }

    void remove_segment(segment_descriptor& desc) noexcept {
        unlink(desc);
        --desc.ref_count;
    }

    // unlink all segments for shutdown.
    // don't decrement ref_count because the segments are still owned
    // by this group and we don't want to free them.
    void clear() noexcept {
        while (!empty()) {
            unlink(*_segment_list.back());
        }
    }

    size_t segment_count() const noexcept {
        return _segment_list.size();
    }

    // Bytes of the live records held by the segments of this set, which is the data the group owns
    // rather than the space it takes: the rest of the space those segments hold is dead records,
    // which compaction has yet to reclaim. Maintained as segments are linked, unlinked and freed
    // from, so reading it is O(1) and exact.
    uint64_t live_record_bytes() const noexcept {
        return _stats.live_record_bytes;
    }

    bool empty() const noexcept {
        return _segment_list.empty();
    }

    // The segments ordered approximately by free space, by histogram bucket, the most free first,
    // which is the order compaction takes them in.
    const segment_descriptor_hist& by_free_space() const noexcept {
        return _segments;
    }

    // The segment at `index`, in [0, segment_count()), in no particular order. add_segment()
    // appends a segment at the end, and remove_segment() moves the last segment into the position
    // of the removed one. So, while no segment is removed, the positions below a segment_count()
    // read before a walk do not change, and the walk can yield between calls.
    const segment_descriptor& segment_at(size_t index) const noexcept {
        return *_segment_list[index];
    }

    const segment_stats& stats() const noexcept {
        return _stats;
    }

    // Counts the release of the last reference to a segment of the set other than the reference of
    // the set, because compaction can select the segment again, see segment_descriptor::is_held().
    void on_hold_released() noexcept {
        if (_shard_stats) {
            _shard_stats->on_hold_released();
        }
    }

    // Calculates the statistics again from the segments. A test compares the result with the
    // maintained statistics. All the paths that change the set must keep the two equal.
    segment_stats recompute_stats_for_test() const noexcept {
        segment_stats stats;
        for (const auto* desc : _segment_list) {
            const auto record_bytes = desc->record_bytes(_segment_size);
            stats.add_segment(record_bytes, utilization_bucket_of(record_bytes, _segment_size));
        }
        return stats;
    }

private:
    // The segments ordered by free space.
    segment_descriptor_hist _segments;
    // The same segments, in no particular order, so that a walk over them can yield safely.
    utils::chunked_vector<segment_descriptor*> _segment_list;
    // The count of the rooms of reserve_room() that are not used or destroyed yet. `_segment_list`
    // has the capacity for its segments and for these rooms.
    size_t _reserved_rooms = 0;
    // The size of a segment. The set uses it to calculate the live record bytes of a segment from
    // its free space, and the utilization of a segment from its live record bytes.
    size_t _segment_size;
    // The statistics of this set, and the shard-wide statistics that get the same changes.
    segment_stats _stats;
    shard_segment_totals* _shard_stats;

    // Makes room for one more segment, so that the following link() cannot fail. Only useful when
    // nothing can be added to the set in between, since the room is not reserved for a caller.
    // The rooms of reserve_room() stay free for their owners.
    void reserve_one() {
        static constexpr size_t min_reservation = 16;
        static constexpr size_t chunk_capacity = decltype(_segment_list)::max_chunk_capacity();
        const size_t capacity = _segment_list.capacity();
        if (_segment_list.size() + _reserved_rooms < capacity) {
            return;
        }
        // While the list is under one chunk, grow geometrically: reserving a single element
        // reallocates the partially filled last chunk and migrates it, which would make appending
        // segments quadratic. Once the capacity is a whole number of chunks there is nothing to
        // migrate, so add exactly one chunk. Clamping to chunk_capacity keeps the capacity chunk
        // aligned, which is what makes the following reservations migration free.
        _segment_list.reserve(capacity < chunk_capacity
                ? std::min(std::max(capacity * 2, min_reservation), chunk_capacity)
                : capacity + chunk_capacity);
    }

    // The caller must have made room for the segment, see reserve_one(), reserve_room() and
    // move_segment_from().
    // Linking must not fail, or the segment would be left owned by a set that doesn't hold it.
    void link(segment_descriptor& desc) noexcept {
        _segment_list.push_back(&desc);
        desc.owner = this;
        desc.index_in_set = _segment_list.size() - 1;
        _segments.push(desc);
        const auto record_bytes = desc.record_bytes(_segment_size);
        const auto bucket = utilization_bucket_of(record_bytes, _segment_size);
        _stats.add_segment(record_bytes, bucket);
        if (_shard_stats) {
            _shard_stats->add_segment(record_bytes, bucket);
        }
    }

    // Validates the invariants of every removal path, and aborts rather than throwing, both
    // because it cannot leave the set half-updated and because it runs from the destructor.
    void unlink(segment_descriptor& desc) noexcept {
        if (desc.owner != this) {
            on_fatal_internal_error(logstor_logger, "unlinking a segment from a set that is not its owner");
        }
        if (desc.index_in_set >= _segment_list.size() || _segment_list[desc.index_in_set] != &desc) {
            on_fatal_internal_error(logstor_logger, "segment is not at its recorded position in its set");
        }
        const size_t record_bytes = desc.record_bytes(_segment_size);
        if (record_bytes > _stats.live_record_bytes) [[unlikely]] {
            on_fatal_internal_error(logstor_logger, format("unlinking a segment holding {} bytes from a set holding {} live record bytes", record_bytes, _stats.live_record_bytes));
        }
        _segments.erase(desc);
        const auto bucket = utilization_bucket_of(record_bytes, _segment_size);
        _stats.remove_segment(record_bytes, bucket);
        if (_shard_stats) {
            _shard_stats->remove_segment(record_bytes, bucket);
        }
        // Keep the list compact by moving the last segment into the freed slot.
        auto* last = _segment_list.back();
        _segment_list[desc.index_in_set] = last;
        last->index_in_set = desc.index_in_set;
        _segment_list.pop_back();
        desc.owner = nullptr;
        desc.index_in_set = segment_descriptor::no_index;
    }
};

struct separator_buffer {
    owned_write_buffer buf;
    utils::chunked_vector<future<>> pending_updates;
    // A successful flush cancels the guards of the source segments. Otherwise the guards keep the
    // segments.
    utils::chunked_vector<segment_keep_guard> held_segments;
    std::optional<segment_sequence> min_seq_num;

    separator_buffer() = default;

    separator_buffer(const separator_buffer&) = delete;
    separator_buffer& operator=(const separator_buffer&) = delete;

    separator_buffer(separator_buffer&&) noexcept = default;
    separator_buffer& operator=(separator_buffer&&) noexcept = default;

    ~separator_buffer();

    // Writes the record to the buffer. The index update `after_written` runs when the flush of the
    // buffer wrote the record to a segment.
    // If the write throws, the caller can write the record again. A write that throws can leave
    // the guard of the source segment and a copy of the record in the buffer. Both are harmless.
    // The flush cancels the guard, and only one copy of a record changes the index, because each
    // index update applies only while the index points at the source.
    template <log_record_writer_concept Writer>
    void write(segment_ref seg_ref, std::optional<segment_sequence> segment_seq_num, const Writer& writer, separator_index_update after_written) {
        // The separator buffer holds a reference to the source segment until its updates are durable.
        if (held_segments.empty() || held_segments.back().ref().id() != seg_ref.id()) {
            held_segments.emplace_back();
            held_segments.back() = segment_keep_guard(std::move(seg_ref));
        }

        if (segment_seq_num && (!min_seq_num || *segment_seq_num < *min_seq_num)) {
            min_seq_num = *segment_seq_num;
        }

        pending_updates.push_back(
            buf->write(writer).then_unpack(std::move(after_written))
        );
    }

    bool allocated() const noexcept {
        return bool(buf);
    }

    template <log_record_writer_concept Writer>
    bool fits(const Writer& writer) const noexcept {
        return buf && buf->fits(writer);
    }

    bool empty() const noexcept {
        return !buf || !buf->has_data();
    }

    size_t record_bytes() const noexcept {
        return buf ? buf->record_bytes() : 0;
    }

    future<> close() {
        return buf ? buf->close() : make_ready_future<>();
    }

    // Fails the writes that the buffer still holds, and gives the write buffer back to the pool.
    // The guards in `held_segments` keep their segments, so the caller must cancel or move a guard
    // first when its segment must not be kept.
    future<> release();

    // Does the first step of release(): fails the writes that the buffer still holds with `ex`, and
    // closes the write buffer.
    // Makes no allocation.
    future<> abort_writes(std::exception_ptr ex) noexcept;

    // Does the last step of release(): gives the write buffer back to the pool.
    // The caller must wait for abort_writes() first.
    void reset() noexcept;

    // Cancels the guards of the source segments, so that the segments can be freed.
    // The caller must call release_held_segments() only after a flush wrote the records.
    void release_held_segments() noexcept {
        for (auto& guard : held_segments) {
            guard.cancel();
        }
        held_segments.clear();
    }
};

// The guards of the source segments of discarded records, one vector for each separator buffer of a
// group.
using separator_source_segments = std::array<utils::chunked_vector<segment_keep_guard>, 2>;

class compaction_reenabler {
    noncopyable_function<void() noexcept> _release;
public:
    compaction_reenabler() = default;
    explicit compaction_reenabler(noncopyable_function<void() noexcept> release)
        : _release(std::move(release)) {}
    ~compaction_reenabler() { if (_release) _release(); }

    compaction_reenabler(compaction_reenabler&&) noexcept = default;
    compaction_reenabler& operator=(compaction_reenabler&& o) noexcept {
        if (this != &o) {
            if (_release) {
                _release();
            }
            _release = std::move(o._release);
        }
        return *this;
    }
    compaction_reenabler(const compaction_reenabler&) = delete;
    compaction_reenabler& operator=(const compaction_reenabler&) = delete;
};

class compaction_manager {
public:
    virtual ~compaction_manager() = default;

    // Writes the records of `buf`, a separator buffer of `cg` that takes no more records, to a new
    // full segment of `cg`, and makes the index point at the records there. Then it gives `buf` back
    // to the pool.
    // A failed step is tried again with the policy of the separator flush, so the call fails only in
    // these cases:
    // - When the table of `cg` stopped or logstor stops, the source segments of the records are kept.
    // - When `hold` requested the abort, the call leaves the records in `buf` and does not give `buf`
    //   back to the pool, so the caller can flush `buf` again.
    virtual future<> flush_separator_buffer(separator_buffer& buf, logstor_group& cg, abort_source& hold) = 0;

    // Runs `wait_for_writes`, which waits until each write that logstor accepted before the call is
    // in a separator buffer, and then flushes the separator buffers of the group. A caller that
    // already waited for the writes gives a function that does nothing.
    // A step that fails is tried again with the policy of the separator flush, also a step that
    // does not start. So the call fails only when the table of the group stopped or logstor stops.
    virtual future<> flush_group_separator(logstor_group&, noncopyable_function<future<> ()> wait_for_writes) noexcept = 0;

    virtual future<owned_write_buffer> allocate_separator_buffer() = 0;

    virtual void add(logstor_group&) = 0;
    virtual future<> remove(logstor_group&) = 0;
    // Returns true from the add() call of the group until its remove() call takes the group out of
    // the registry, which waits for the erase semaphore of the index of the group. A group that was
    // removed does not register again.
    virtual bool is_registered(logstor_group&) const noexcept = 0;

    virtual void submit(logstor_group&) = 0;
    virtual void on_automatic_compaction_enabled() noexcept = 0;

    virtual future<> submit_split_compaction(logstor_group& src, mutation_writer::classify_by_token_group, split_target_group) = 0;

    virtual future<> stop_ongoing_compactions(logstor_group&) = 0;

    virtual future<compaction_reenabler> disable_compaction(logstor_group&) = 0;
    virtual compaction_reenabler disable_compaction_no_wait(logstor_group&) = 0;
    // Disables the compaction of the group as disable_compaction() does, and also requests the
    // abort of the compaction of the group that runs, so that the call does not wait for the end of
    // its work. The compaction that the abort ends fails, and it leaves the records that it did not
    // copy in their segments.
    virtual future<compaction_reenabler> stop_and_disable_compaction(logstor_group&) = 0;

    // See schema_table_size_estimator.
    virtual size_t schema_table_size_estimate(table_id) const noexcept = 0;
};

// A compaction group in logstor.
//
// The group owns a `segment_set` of segments whose records all belong to it, and therefore to a
// single table and token range. Compaction rewrites the live records of a batch of those segments
// into new segments of the same group.
//
// The group is also the target of a write: the separator hands it the records of the shared active
// segment that belong to it, and buffers them in its separator buffer, which is flushed into a new
// segment in the group.
class logstor_group {
    segment_set _logstor_segments;
    separator_buffer _active_buffer;
    separator_buffer _flushing_buffer;
    uint64_t _separator_generation{1};
    // The flush in flight, or the hold of the flushes, see separator_hold. A switch of the buffers
    // waits for it.
    shared_future<> _separator_flush{make_ready_future<>()};
    // The first failure of a separator flush of the group that no hold ended. Such a flush fails
    // only when the table of the group stopped or logstor stops, and the records of that flush are
    // then in no segment of the group, so each later flush_separator() call reports the failure.
    std::exception_ptr _separator_flush_failure;
    shared_future<> _active_buffer_allocation{make_ready_future<>()};
    seastar::gate _separator_flush_calls;
    // A hold_separator() call requests the abort to end the flush in flight.
    abort_source _separator_hold_abort;
    // Whether the separator may write to this group. The group must be registered with the compaction
    // manager in order for it to be enabled.
    bool _separator_enabled{false};

    void switch_active_separator_buffer();
    // Starts the flush of the flushing buffer, and keeps the first failure of a flush that no hold
    // ended in `_separator_flush_failure`.
    future<> start_separator_flush() noexcept;

    // Waits for the allocation of the active buffer, and starts the allocation if none is in
    // progress.
    future<> wait_for_active_separator_buffer();
    future<> allocate_active_separator_buffer();

protected:
    // `shard_stats` are the shard-wide segment statistics. The set of this group adds its segments
    // to them, see segment_set.
    explicit logstor_group(size_t segment_size, shard_segment_totals* shard_stats) noexcept
        : _logstor_segments(segment_size, shard_stats) {
    }

    virtual compaction_manager& logstor_compaction_manager() noexcept = 0;

public:
    virtual ~logstor_group() = default;

    virtual table_id table_id() const noexcept = 0;

    // Returns true when automatic compaction of the table is off, for example after nodetool
    // disableautocompaction. A compaction that is asked for explicitly still runs.
    virtual bool automatic_compaction_disabled() const noexcept {
        return false;
    }

    // Returns true after the stop of the table of the group started. The store then does not need
    // the records of the group in segments of the group, because after a drop the records are dead,
    // and after a shutdown recovery separates them.
    virtual bool table_stopped() const noexcept {
        return false;
    }

    virtual const dht::token_range& token_range() const noexcept = 0;

    virtual primary_index& logstor_index() noexcept = 0;
    virtual const primary_index& logstor_index() const noexcept = 0;

    segment_set& logstor_segments() noexcept {
        return _logstor_segments;
    }
    const segment_set& logstor_segments() const noexcept {
        return _logstor_segments;
    }

    void add_logstor_segment(segment_descriptor& desc) {
        _logstor_segments.add_segment(desc);
    }

    void clear_segments() {
        _logstor_segments.clear();
    }

    // Writes the record to the active separator buffer of the group, after it waited for room.
    // Throws if the separator of the group closed, or if a step fails. The record is then not in
    // the group, and the caller can write it again.
    // The caller must keep the writer valid until the future resolves.
    template <log_record_writer_concept Writer>
    future<> write_to_separator(const Writer&, segment_ref, std::optional<segment_sequence>, separator_index_update);
    // A temporary writer does not live until the future resolves.
    template <log_record_writer_concept Writer>
    future<> write_to_separator(const Writer&&, segment_ref, std::optional<segment_sequence>, separator_index_update) = delete;

    // Flushes each separator buffer of the group that holds a record of a segment with a segment_seq
    // lower than `seq_num`, or each separator buffer that holds a record when `seq_num` is not given.
    // A flush that fails is tried again until it succeeds, so the call fails only when a flush does
    // not start, or when the table of the group stopped or logstor stops. After a flush of the group
    // failed, each call reports that failure after it waited for its flushes, because the records of
    // that flush are in no segment of the group.
    // During a separator_hold the call waits. When the hold ends without a discard, the call goes on
    // until its records are flushed, and it does not fail when the hold discards them.
    future<> flush_separator(std::optional<segment_sequence> seq_num = std::nullopt);

    // Lets the separator write to this group. Called by the compaction manager when the group is
    // registered with it, which is what makes the group's buffers flushable.
    void enable_separator_writes() noexcept {
        _separator_enabled = true;
    }

    // Returns false before the group is registered with the compaction manager and after
    // close_separator() started. write_to_separator() then throws.
    bool separator_writes_enabled() const noexcept {
        return _separator_enabled;
    }

    // Holds the separator flushes of a group. No flush of the group starts while the object exists, and
    // the separator buffers keep their records until discard().
    // The destruction of the object without a discard starts the flush again that the hold ended, so
    // the group then flushes its records as if the hold did not happen.
    // The caller must hold the erase semaphore of the index of the group while the object exists, so
    // that the group gets no other hold and no close of its separator.
    class separator_hold {
        // Null after a discard and in an object that was moved from.
        logstor_group* _group;
        // Ends the hold in `_separator_flush` of the group.
        promise<> _end;
        // The failure of the buffered writes that a discard drops.
        std::exception_ptr _discarded;

    public:
        separator_hold(logstor_group& group, promise<> end, std::exception_ptr discarded) noexcept
            : _group(&group)
            , _end(std::move(end))
            , _discarded(std::move(discarded))
        {}

        separator_hold(separator_hold&& o) noexcept
            : _group(std::exchange(o._group, nullptr))
            , _end(std::move(o._end))
            , _discarded(std::move(o._discarded))
        {}

        ~separator_hold();

        // Discards the records that the separator buffers of the group hold, gives the buffers back
        // to the pool, and ends the hold.
        // Returns the guards of the source segments of the discarded records. The index still points
        // at these records, so the caller must cancel a guard only after it erased the records of the
        // group from the index. A guard that the caller destroys keeps its segment.
        // A call that fails changes nothing.
        // The caller must call the function at most one time, and must keep the object until the
        // future resolves.
        future<separator_source_segments> discard();
    };

    // Starts a hold of the separator flushes of the group. The call ends a flush that waits for a
    // segment or that tries a failed step again, and it waits for a flush that has its segment.
    // A call that fails changes nothing.
    // The caller must hold the erase semaphore of the index of the group.
    future<separator_hold> hold_separator();

    // Stops the separator writes to the group, waits for the flush_separator() calls, and gives the
    // separator buffers back to the pool with the records that they still hold.
    // The index still points at these records, so the release keeps their source segments.
    // The caller should flush the group first, and must call close_separator() at most one time.
    future<> close_separator();

    bool empty() const noexcept {
        return _logstor_segments.empty()
            && _active_buffer.empty() && _flushing_buffer.empty()
            && _separator_flush.available();
    }

    bool separator_has_data() const noexcept {
        return !_active_buffer.empty() || !_flushing_buffer.empty();
    }

    size_t separator_held_segment_count() const noexcept {
        return _active_buffer.held_segments.size() + _flushing_buffer.held_segments.size();
    }
};

} // namespace replica::logstor
