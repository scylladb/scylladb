/*
 * Copyright (C) 2018-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <seastar/core/seastar.hh>
#include <seastar/core/format.hh>
#include <seastar/core/file.hh>
#include <seastar/util/lazy.hh>
#include <seastar/util/log.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include <seastar/coroutine/as_future.hh>
#include <seastar/core/metrics.hh>
#include <utility>

#include "reader_concurrency_semaphore.hh"
#include "query/query-result.hh"
#include "readers/mutation_reader.hh"
#include "utils/assert.hh"
#include "utils/exceptions.hh"
#include "schema/schema.hh"
#include "utils/human_readable.hh"
#include "utils/memory_limit_reached.hh"
#include "tracing/trace_state.hh"

logger rcslog("reader_concurrency_semaphore");

struct reader_concurrency_semaphore::inactive_read {
    mutation_reader reader;
    const dht::partition_range* range = nullptr;
    eviction_notify_handler notify_handler;
    inactive_read_handle* handle = nullptr;
    // The permit's timer is the TTL of the inactive read, see set_notify_handler().
    // Otherwise it is the timeout of the read.
    bool ttl = false;

    explicit inactive_read(mutation_reader reader_, const dht::partition_range* range_) noexcept
        : reader(std::move(reader_))
        , range(range_)
    { }
    inactive_read(inactive_read&& o)
        : reader(std::move(o.reader))
        , range(o.range)
        , notify_handler(std::move(o.notify_handler))
        , handle(o.handle)
        , ttl(o.ttl)
    {
        o.handle = nullptr;
    }
    ~inactive_read() {
        detach();
    }
    void detach() noexcept {
        if (handle) {
            handle->_permit = {};
            handle = nullptr;
        }
    }
};

template <>
struct fmt::formatter<reader_concurrency_semaphore::evict_reason> : fmt::formatter<string_view> {
    template <typename FormatContext>
    auto format(const reader_concurrency_semaphore::evict_reason& reason, FormatContext& ctx) const {
        static const char* value_table[] = {"permit", "time", "manual"};
        return fmt::format_to(ctx.out(), "{}", value_table[static_cast<int>(reason)]);
    }
};

namespace {

void maybe_dump_reader_permit_diagnostics(const reader_concurrency_semaphore& semaphore, std::string_view problem, reader_permit::impl* permit) noexcept;

}

auto fmt::formatter<reader_resources>::format(const reader_resources& r, fmt::format_context& ctx) const
        -> decltype(ctx.out()) {
    return fmt::format_to(ctx.out(), "{{{}, {}}}", r.count, r.memory);
}

reader_permit::resource_units::resource_units(reader_permit permit, reader_resources res, already_consumed_tag)
    : _permit(std::move(permit)), _resources(res) {
}

reader_permit::resource_units::resource_units(reader_permit permit, reader_resources res)
    : _permit(std::move(permit)) {
    _permit.consume(res);
    _resources = res;
}

reader_permit::resource_units::resource_units(resource_units&& o) noexcept
    : _permit(std::move(o._permit))
    , _resources(std::exchange(o._resources, {})) {
}

reader_permit::resource_units::~resource_units() {
    reset_to_zero();
}

reader_permit::resource_units& reader_permit::resource_units::operator=(resource_units&& o) noexcept {
    if (&o == this) {
        return *this;
    }
    reset_to_zero();
    _permit = std::move(o._permit);
    _resources = std::exchange(o._resources, {});
    return *this;
}

void reader_permit::resource_units::add(resource_units&& o) {
    SCYLLA_ASSERT(_permit == o._permit);
    _resources += std::exchange(o._resources, {});
}

void reader_permit::resource_units::reset_to(reader_resources res) {
    if (res == _resources) {
        return;
    }
    if (res.count < _resources.count && res.memory < _resources.memory) {
        _permit.signal(reader_resources{_resources.count - res.count, _resources.memory - res.memory});
        _resources = res;
        return;
    }

    if (res.non_zero()) {
        _permit.consume(res);
    }
    if (_resources.non_zero()) {
        _permit.signal(_resources);
    }
    _resources = res;
}

void reader_permit::resource_units::reset_to_zero() noexcept {
    if (_resources.non_zero()) {
        _permit.signal(_resources);
        _resources = {};
    }
}

class reader_permit::impl
        : public boost::intrusive::list_base_hook<boost::intrusive::link_mode<boost::intrusive::auto_unlink>>
        , public enable_shared_from_this<reader_permit::impl> {
public:
    // Lazily allocated: only needed when permit waits for memory or is inactive.
    struct auxiliary_data {
        std::optional<shared_future<>> fut;  // only for memory-wait path
        std::optional<reader_concurrency_semaphore::inactive_read> ir;  // only for inactive reads
    };

private:
    const db::timeout_clock::time_point _created;
    reader_concurrency_semaphore& _semaphore;
    schema_ptr _schema;

    sstring _op_name;
    std::string_view _op_name_view;
    // The resource estimate credited to the read when it is admitted, see top_up_credit().
    const reader_resources _admission_credit;
    // How much of the credited resources is still outstanding, i.e. was consumed
    // on the read's behalf, but isn't backed by real consumption (yet).
    reader_resources _credited_resources;
    reader_resources _resources;
    std::exception_ptr _ex; // exception the permit was aborted with, nullptr if not aborted
    timer<db::timeout_clock> _ttl_timer;
    query::max_result_size _max_result_size{query::result_memory_limiter::unlimited_result_size};
    tracing::trace_state_ptr _trace_ptr;

    // Used by with_permit/with_ready_permit for admission signaling.
    // Kept inline since it's used on the hot (direct admission) path.
    promise<> _pr;
    // Used by with_permit/with_ready_permit to store the read function.
    // Kept inline since it's checked on the hot (direct admission) path.
    reader_concurrency_semaphore::read_func _func;

    // Lazily allocated: only needed for memory-wait or inactive-read paths.
    std::unique_ptr<auxiliary_data> _aux_data;

    uint64_t _need_cpu_branches = 0;
    uint64_t _awaits_branches = 0;
    uint64_t _sstables_read = 0;
    size_t _requested_memory = 0;
    uint64_t _oom_kills = 0;
    reader_permit::state _state = reader_permit::state::active;
    bool _marked_as_need_cpu = false;
    bool _marked_as_awaits = false;

private:
    void on_permit_need_cpu() {
        _semaphore.on_permit_need_cpu();
        _marked_as_need_cpu = true;
    }
    void on_permit_not_need_cpu() {
        _semaphore.on_permit_not_need_cpu();
        _marked_as_need_cpu = false;
    }
    void on_permit_awaits() {
        _semaphore.on_permit_awaits();
        _marked_as_awaits = true;
    }
    void on_permit_not_awaits() {
        _semaphore.on_permit_not_awaits();
        _marked_as_awaits = false;
    }
    void on_permit_active() {
        if (_need_cpu_branches) {
            _state = reader_permit::state::active_need_cpu;
            on_permit_need_cpu();
            if (_awaits_branches) {
                _state = reader_permit::state::active_await;
                on_permit_awaits();
            }
        } else {
            _state = reader_permit::state::active;
        }
    }

    void on_permit_inactive(reader_permit::state st) {
        // If the permit is registered as inactive, while waiting for memory,
        // clear the memory amount, the requests are failed anyway.
        if (_state == reader_permit::state::waiting_for_memory) {
            _requested_memory = {};
        }
        _state = st;
        if (_marked_as_awaits) {
            on_permit_not_awaits();
        }
        if (_marked_as_need_cpu) {
            on_permit_not_need_cpu();
        }
    }

    void on_timeout() {
        if (_state == reader_permit::state::inactive && _aux_data && _aux_data->ir) {
            // Evicting the inactive read closes its reader, which can be
            // expensive. Timer callbacks run in the reactor's poller context,
            // outside of any task quota, so leave it to the eviction loop.
            // The read stays registered until then, so its owner can still
            // resume it. That is fine if the timer was the TTL of the inactive
            // read. If it was the timeout of the read, the read has to fail
            // even if it is resumed.
            if (!_aux_data->ir->ttl) {
                mark_timed_out();
            }
            _semaphore.schedule_eviction(*this);
            return;
        }

        auto ex = named_semaphore_timed_out(_semaphore._name);
        _ex = std::make_exception_ptr(ex);

        switch (_state) {
            case state::waiting_for_admission:
            case state::waiting_for_memory:
            case state::waiting_for_execution:
                _pr.set_exception(ex);
                maybe_dump_reader_permit_diagnostics(_semaphore, "timed out", this);
                _semaphore.dequeue_permit(*this);
                break;
            case state::active:
            case state::active_need_cpu:
            case state::active_await:
                maybe_dump_reader_permit_diagnostics(_semaphore, "timed out", this);
                break;
            case state::inactive:
                // Not a registered inactive read (anymore), nothing to evict.
            case state::evicted:
            case state::preemptive_aborted:
                break;
        }

        // The function call not only sets state to reader_permit::state::preemptive_aborted
        // but also correctly decreases the statistics i.e. need_cpu_permits and awaits_permits.
        on_permit_inactive(reader_permit::state::preemptive_aborted);
    }

public:
    struct value_tag {};

    impl(reader_concurrency_semaphore& semaphore, schema_ptr schema, const std::string_view& op_name, reader_resources admission_credit, db::timeout_clock::time_point timeout, tracing::trace_state_ptr trace_ptr)
        : _created(db::timeout_clock::now())
        , _semaphore(semaphore)
        , _schema(std::move(schema))
        , _op_name_view(op_name)
        , _admission_credit(admission_credit)
        , _ttl_timer([this] { on_timeout(); })
        , _trace_ptr(std::move(trace_ptr))
    {
        set_timeout(timeout);
        _semaphore.on_permit_created(*this);
    }
    impl(reader_concurrency_semaphore& semaphore, schema_ptr schema, sstring&& op_name, reader_resources admission_credit, db::timeout_clock::time_point timeout, tracing::trace_state_ptr trace_ptr)
        : _created(db::timeout_clock::now())
        , _semaphore(semaphore)
        , _schema(std::move(schema))
        , _op_name(std::move(op_name))
        , _op_name_view(_op_name)
        , _admission_credit(admission_credit)
        , _ttl_timer([this] { on_timeout(); })
        , _trace_ptr(std::move(trace_ptr))
    {
        set_timeout(timeout);
        _semaphore.on_permit_created(*this);
    }
    ~impl() {
        release_credited_resources();

        if (_resources.non_zero()) {
            on_internal_error_noexcept(rcslog, format("reader_permit::impl::~impl(): permit {} detected a leak of {{count={}, memory={}}} resources",
                        description(),
                        _resources.count,
                        _resources.memory));
            signal(_resources);
        }

        if (_need_cpu_branches) {
            on_internal_error_noexcept(rcslog, seastar::format("reader_permit::impl::~impl(): permit {}.{}:{} destroyed with {} need_cpu branches",
                        _schema ? _schema->ks_name() : "*",
                        _schema ? _schema->cf_name() : "*",
                        _op_name_view,
                        _need_cpu_branches));
            _semaphore.on_permit_not_need_cpu();
        }

        if (_awaits_branches) {
            on_internal_error_noexcept(rcslog, seastar::format("reader_permit::impl::~impl(): permit {}.{}:{} destroyed with {} awaits branches",
                        _schema ? _schema->ks_name() : "*",
                        _schema ? _schema->cf_name() : "*",
                        _op_name_view,
                        _awaits_branches));
            _semaphore.on_permit_not_awaits();
        }

        // Should probably make a scene here, but its not worth it.
        _semaphore._stats.sstables_read -= _sstables_read;
        _semaphore._stats.disk_reads -= bool(_sstables_read);

        _semaphore.on_permit_destroyed(*this);
    }

    reader_concurrency_semaphore& semaphore() {
        return _semaphore;
    }

    const schema_ptr& get_schema() const {
        return _schema;
    }

    std::string_view get_op_name() const {
        return _op_name_view;
    }

    reader_permit::state get_state() const {
        return _state;
    }

    // Returns the lazily-allocated auxiliary data, allocating it if needed.
    // Must only be called from contexts where allocation is acceptable (i.e.,
    // NOT from noexcept functions). The memory-wait and inactive-read paths
    // call this when the permit transitions to those states.
    auxiliary_data& aux_data() {
        if (!_aux_data) {
            _aux_data = std::make_unique<auxiliary_data>();
        }
        return *_aux_data;
    }

    // Returns the auxiliary data without allocating. Asserts that it has
    // already been allocated. Use in noexcept contexts where the permit
    // is known to have auxiliary_data (e.g., it is already inactive).
    auxiliary_data& aux_data_ref() noexcept {
        SCYLLA_ASSERT(_aux_data);
        return *_aux_data;
    }

    reader_concurrency_semaphore::read_func& func() {
        return _func;
    }

    promise<>& promise() {
        return _pr;
    }

    void on_waiting_for_admission() {
        on_permit_inactive(reader_permit::state::waiting_for_admission);
    }

    void on_waiting_for_memory() {
        on_permit_inactive(reader_permit::state::waiting_for_memory);
    }

    void on_waiting_for_execution() {
        on_permit_inactive(reader_permit::state::waiting_for_execution);
    }

    void on_admission() {
        SCYLLA_ASSERT(_state != reader_permit::state::active_await);
        on_permit_active();

        top_up_credit(_admission_credit);
    }

    void on_granted_memory() {
        if (_state == reader_permit::state::waiting_for_memory) {
            on_permit_active();
        }
        consume({0, std::exchange(_requested_memory, 0)});
    }

    void on_executing() {
        on_permit_active();
    }

    void on_preemptive_aborted() {
        if (_state != reader_permit::state::waiting_for_admission) {
            on_internal_error(rcslog, format("on_preemptive_aborted(): permit in invalid state {}", _state));
        }

        auto ex = named_semaphore_aborted(_semaphore._name);
        _ex = std::make_exception_ptr(ex);

        _ttl_timer.cancel();
        _state = reader_permit::state::preemptive_aborted;
        _pr.set_exception(ex);
        _semaphore.on_permit_preemptive_aborted();
    }

    void on_register_as_inactive() {
        SCYLLA_ASSERT(_state == reader_permit::state::active || _state == reader_permit::state::active_need_cpu || _state == reader_permit::state::waiting_for_memory);
        on_permit_inactive(reader_permit::state::inactive);
    }

    void on_unregister_as_inactive() {
        SCYLLA_ASSERT(_state == reader_permit::state::inactive);
        on_permit_active();
    }

    void on_evicted() {
        SCYLLA_ASSERT(_state == reader_permit::state::inactive);
        _state = reader_permit::state::evicted;
        release_credited_resources();
    }

    // Consume resources on the read's behalf, in advance of the read actually
    // using them. Keeps the resources consumed so far in _credited_resources,
    // so that the read's real consumption can be drawn against them, instead of
    // adding to them -- the credit is an estimate of what the read is going to
    // consume, not an extra cost on top of it.
    // Crediting on admission is what makes admission self-limiting: a read which
    // was admitted, but hasn't started consuming yet, is already accounted for,
    // so it cannot be joined by an unbounded number of reads flying through
    // admission before any of them gets to consume anything.
    // The credit is only ever topped up to _admission_credit, never beyond it.
    // Otherwise a read which is admitted repeatedly -- e.g. one which is evicted
    // and re-admitted in a loop -- could accumulate credit faster than it manages
    // to draw it down, ending up with an ever growing amount of resources
    // consumed on its behalf.
    void top_up_credit(reader_resources credit) {
        const reader_resources missing{
                std::max(credit.count - _credited_resources.count, 0),
                std::max(credit.memory - _credited_resources.memory, ssize_t(0))};
        if (!missing.non_zero()) {
            return;
        }
        do_consume(missing);
        _credited_resources += missing;
    }

    // The part of \p res, component-wise, which the outstanding credit covers.
    reader_resources credit_coverage(reader_resources res) const noexcept {
        return reader_resources{
                std::min(res.count, _credited_resources.count),
                std::min(res.memory, _credited_resources.memory)};
    }

    void do_consume(reader_resources res) {
        _semaphore.consume(*this, res);
        _resources += res;
    }

    // Draw \p res from the outstanding credit first, consume for real only the
    // part the credit doesn't cover.
    // The credit is drawn only after the excess was consumed successfully, so a
    // failed consumption leaves the credit intact.
    void consume(reader_resources res) {
        const auto covered = credit_coverage(res);
        if (const auto excess = res - covered; excess.non_zero()) {
            do_consume(excess);
        }
        _credited_resources -= covered;
    }

    void signal(reader_resources res) {
        _resources -= res;
        _semaphore.signal(res);
    }

    future<resource_units> request_memory(size_t memory) {
        _requested_memory += memory;
        return _semaphore.request_memory(*this, memory).then([this, memory] {
            return resource_units(reader_permit(shared_from_this()), {0, ssize_t(memory)}, resource_units::already_consumed_tag{});
        });
    }

    reader_resources resources() const {
        return _resources;
    }

    reader_resources admission_credit() const {
        return _admission_credit;
    }

    reader_resources credited_resources() const {
        return _credited_resources;
    }

    void release_credited_resources() noexcept {
        if (_credited_resources.non_zero()) {
            signal(std::exchange(_credited_resources, reader_resources{}));
        }
    }

    sstring description() const {
        return seastar::format("{}.{}:{}",
                _schema ? _schema->ks_name() : "*",
                _schema ? _schema->cf_name() : "*",
                _op_name_view);
    }

    void mark_need_cpu() noexcept {
        ++_need_cpu_branches;
        if (!_marked_as_need_cpu && _state == reader_permit::state::active) {
            _state = reader_permit::state::active_need_cpu;
            on_permit_need_cpu();
            if (_awaits_branches && !_marked_as_awaits) {
                _state = reader_permit::state::active_await;
                on_permit_awaits();
            }
        }
    }

    void mark_not_need_cpu() noexcept {
        SCYLLA_ASSERT(_need_cpu_branches);
        --_need_cpu_branches;
        if (_marked_as_need_cpu && !_need_cpu_branches) {
            // When an exception is thrown, need_cpu and awaits guards might be
            // destroyed out-of-order. Force the state out of awaits state here
            // so that we maintain awaits >= need_cpu.
            if (_marked_as_awaits) {
                on_permit_not_awaits();
            }
            _state = reader_permit::state::active;
            on_permit_not_need_cpu();
        }
    }

    void mark_awaits() noexcept {
        ++_awaits_branches;
        if (_awaits_branches == 1 && _state == reader_permit::state::active_need_cpu) {
            _state = reader_permit::state::active_await;
            on_permit_awaits();
        }
    }

    void mark_not_awaits() noexcept {
        SCYLLA_ASSERT(_awaits_branches);
        --_awaits_branches;
        if (_marked_as_awaits && !_awaits_branches) {
            _state = reader_permit::state::active_need_cpu;
            on_permit_not_awaits();
        }
    }

    bool needs_readmission() const {
        return _state == reader_permit::state::evicted;
    }

    future<> wait_readmission() {
        return _semaphore.do_wait_admission(*this);
    }

    db::timeout_clock::time_point created() const noexcept {
        return _created;
    }

    db::timeout_clock::time_point timeout() const noexcept {
        return _ttl_timer.armed() ? _ttl_timer.get_timeout() : db::no_timeout;
    }

    void set_timeout(db::timeout_clock::time_point timeout) noexcept {
        _ttl_timer.cancel();
        if (timeout != db::no_timeout) {
            _ttl_timer.arm(timeout);
        }
    }

    const tracing::trace_state_ptr& trace_state() const noexcept {
        return _trace_ptr;
    }

    void set_trace_state(tracing::trace_state_ptr trace_ptr) noexcept {
        if (_trace_ptr) {
            // Create a continuation trace point
            tracing::trace(trace_ptr, "Continuing paged query, previous page's trace session is {}", _trace_ptr->session_id());
        }
        _trace_ptr = std::move(trace_ptr);
    }

    bool aborted() const {
        return bool(_ex);
    }

    void mark_timed_out() {
        _ex = std::make_exception_ptr(named_semaphore_timed_out(_semaphore._name));
    }

    const std::exception_ptr& get_abort_exception() const noexcept {
        return _ex;
    }

    query::max_result_size max_result_size() const {
        return _max_result_size;
    }

    void set_max_result_size(query::max_result_size s) {
        _max_result_size = std::move(s);
    }

    void on_start_sstable_read() noexcept {
        if (!_sstables_read) {
            ++_semaphore._stats.disk_reads;
        }
        ++_sstables_read;
        ++_semaphore._stats.sstables_read;
    }

    void on_finish_sstable_read() noexcept {
        --_sstables_read;
        --_semaphore._stats.sstables_read;
        if (!_sstables_read) {
            --_semaphore._stats.disk_reads;
        }
    }

    bool on_oom_kill() noexcept {
        return !bool(_oom_kills++);
    }
};

static_assert(std::is_nothrow_copy_constructible_v<reader_permit>);
static_assert(std::is_nothrow_move_constructible_v<reader_permit>);

reader_permit::reader_permit(shared_ptr<impl> impl) : _impl(std::move(impl))
{
}

reader_permit::reader_permit(reader_concurrency_semaphore& semaphore, schema_ptr schema, std::string_view op_name,
        reader_resources admission_credit, db::timeout_clock::time_point timeout, tracing::trace_state_ptr trace_ptr)
    : _impl(::seastar::make_shared<reader_permit::impl>(semaphore, std::move(schema), op_name, admission_credit, timeout, std::move(trace_ptr)))
{
}

reader_permit::reader_permit(reader_concurrency_semaphore& semaphore, schema_ptr schema, sstring&& op_name,
        reader_resources admission_credit, db::timeout_clock::time_point timeout, tracing::trace_state_ptr trace_ptr)
    : _impl(::seastar::make_shared<reader_permit::impl>(semaphore, std::move(schema), std::move(op_name), admission_credit, timeout, std::move(trace_ptr)))
{
}

reader_permit::~reader_permit() {
}

reader_concurrency_semaphore& reader_permit::semaphore() {
    return _impl->semaphore();
}

const schema_ptr& reader_permit::get_schema() const {
    return _impl->get_schema();
}

std::string_view reader_permit::get_op_name() const {
    return _impl->get_op_name();
}

reader_permit::state reader_permit::get_state() const {
    return _impl->get_state();
}

bool reader_permit::needs_readmission() const {
    return _impl->needs_readmission();
}

future<> reader_permit::wait_readmission() {
    return _impl->wait_readmission();
}

void reader_permit::consume(reader_resources res) {
    _impl->consume(res);
}

void reader_permit::signal(reader_resources res) {
    _impl->signal(res);
}

reader_permit::resource_units reader_permit::consume_memory(size_t memory) {
    return consume_resources(reader_resources{0, ssize_t(memory)});
}

reader_permit::resource_units reader_permit::consume_resources(reader_resources res) {
    return resource_units(*this, res);
}

future<reader_permit::resource_units> reader_permit::request_memory(size_t memory) {
    return _impl->request_memory(memory);
}

reader_resources reader_permit::consumed_resources() const {
    return _impl->resources();
}

reader_resources reader_permit::credited_resources() const {
    return _impl->credited_resources();
}

void reader_permit::release_credited_resources() noexcept {
    return _impl->release_credited_resources();
}

sstring reader_permit::description() const {
    return _impl->description();
}

void reader_permit::mark_need_cpu() noexcept {
    _impl->mark_need_cpu();
}

void reader_permit::mark_not_need_cpu() noexcept {
    _impl->mark_not_need_cpu();
}

void reader_permit::mark_awaits() noexcept {
    _impl->mark_awaits();
}

void reader_permit::mark_not_awaits() noexcept {
    _impl->mark_not_awaits();
}

db::timeout_clock::time_point reader_permit::timeout() const noexcept {
    return _impl->timeout();
}

void reader_permit::set_timeout(db::timeout_clock::time_point timeout) noexcept {
    _impl->set_timeout(timeout);
}

const tracing::trace_state_ptr& reader_permit::trace_state() const noexcept {
    return _impl->trace_state();
}

void reader_permit::set_trace_state(tracing::trace_state_ptr trace_ptr) noexcept {
    _impl->set_trace_state(std::move(trace_ptr));
}

const std::exception_ptr& reader_permit::get_abort_exception() const noexcept {
    return _impl->get_abort_exception();
}

query::max_result_size reader_permit::max_result_size() const {
    return _impl->max_result_size();
}

void reader_permit::set_max_result_size(query::max_result_size s) {
    _impl->set_max_result_size(std::move(s));
}

void reader_permit::on_start_sstable_read() noexcept {
    _impl->on_start_sstable_read();
}

void reader_permit::on_finish_sstable_read() noexcept {
    _impl->on_finish_sstable_read();
}

auto fmt::formatter<reader_permit::state>::format(reader_permit::state s, fmt::format_context& ctx) const
        -> decltype(ctx.out()) {
    std::string_view name;
    switch (s) {
        case reader_permit::state::waiting_for_admission:
            name = "waiting_for_admission";
            break;
        case reader_permit::state::waiting_for_memory:
            name = "waiting_for_memory";
            break;
        case reader_permit::state::waiting_for_execution:
            name = "waiting_for_execution";
            break;
        case reader_permit::state::active:
            name = "active";
            break;
        case reader_permit::state::active_need_cpu:
            name = "active/need_cpu";
            break;
        case reader_permit::state::active_await:
            name = "active/await";
            break;
        case reader_permit::state::inactive:
            name= "inactive";
            break;
        case reader_permit::state::evicted:
            name = "evicted";
            break;
        case reader_permit::state::preemptive_aborted:
            name = "preemptive_aborted";
            break;
    }
    return formatter<string_view>::format(name, ctx);
}

namespace {

struct permit_stats {
    uint64_t permits = 0;
    reader_resources resources;

    void add(const reader_permit::impl& permit) {
        ++permits;
        resources += permit.resources();
    }

    permit_stats& operator+=(const permit_stats& o) {
        permits += o.permits;
        resources += o.resources;
        return *this;
    }
};

using permit_group_key = std::tuple<const schema*, std::string_view, reader_permit::state>;

struct permit_group_key_hash {
    size_t operator()(const permit_group_key& k) const {
        using underlying_type = std::underlying_type_t<reader_permit::state>;
        return std::hash<uintptr_t>()(reinterpret_cast<uintptr_t>(std::get<0>(k)))
            ^ std::hash<std::string_view>()(std::get<1>(k))
            ^ std::hash<underlying_type>()(static_cast<underlying_type>(std::get<2>(k)));
    }
};

using permit_groups = std::unordered_map<permit_group_key, permit_stats, permit_group_key_hash>;

static permit_stats do_dump_reader_permit_diagnostics(std::ostream& os, const permit_groups& permits, unsigned max_lines = 20) {
    struct permit_summary {
        const schema* s;
        std::string_view op_name;
        reader_permit::state state;
        uint64_t permits;
        reader_resources resources;
    };

    std::vector<permit_summary> permit_summaries;
    for (const auto& [k, v] : permits) {
        const auto& [s, op_name, k_state] = k;
        permit_summaries.emplace_back(permit_summary{s, op_name, k_state, v.permits, v.resources});
    }

    std::ranges::sort(permit_summaries, [] (const permit_summary& a, const permit_summary& b) {
        return a.resources.memory > b.resources.memory;
    });

    permit_stats total;
    unsigned lines = 0;
    permit_stats omitted_permit_stats;

    auto print_line = [&os] (auto col1, auto col2, auto col3, auto col4) {
        fmt::print(os, "{}\t{}\t{}\t{}\n", col1, col2, col3, col4);
    };

    print_line("permits", "count", "memory", "table/operation/state");
    for (const auto& summary : permit_summaries) {
        total.permits += summary.permits;
        total.resources += summary.resources;
        if (!max_lines || lines++ < max_lines) {
            print_line(summary.permits, summary.resources.count, utils::to_hr_size(summary.resources.memory), fmt::format("{}.{}/{}/{}",
                        summary.s ? summary.s->ks_name() : "*",
                        summary.s ? summary.s->cf_name() : "*",
                        summary.op_name,
                        summary.state));
        } else {
            omitted_permit_stats.permits += summary.permits;
            omitted_permit_stats.resources += summary.resources;
        }
    }
    if (max_lines && lines > max_lines) {
        print_line(omitted_permit_stats.permits, omitted_permit_stats.resources.count, utils::to_hr_size(omitted_permit_stats.resources.memory), "permits omitted for brevity");
    }
    fmt::print(os, "\n");
    print_line(total.permits, total.resources.count, utils::to_hr_size(total.resources.memory), "total");
    return total;
}

static void do_dump_reader_permit_diagnostics(std::ostream& os, const reader_concurrency_semaphore& semaphore, std::string_view problem,
        reader_permit::impl* permit, unsigned max_lines = 20) {
    permit_groups permits;

    semaphore.foreach_permit([&] (const reader_permit::impl& permit) {
        permits[permit_group_key(permit.get_schema().get(), permit.get_op_name(), permit.get_state())].add(permit);
    });

    permit_stats total;

    fmt::print(os, "Semaphore {} with {}/{} count and {}/{} memory resources: {}, dumping permit diagnostics:\n",
            semaphore.name(),
            semaphore.initial_resources().count - semaphore.available_resources().count,
            semaphore.initial_resources().count,
            semaphore.initial_resources().memory - semaphore.available_resources().memory,
            semaphore.initial_resources().memory,
            problem);

    if (permit) {
        const auto& schema = permit->get_schema();
        fmt::print(os, "Trigger permit: count={}, memory={}, table={}.{}, operation={}, state={}\n",
            permit->resources().count,
            permit->resources().memory,
            schema ? permit->get_schema()->ks_name() : "*",
            schema ? permit->get_schema()->cf_name() : "*",
            permit->get_op_name(),
            permit->get_state());
    }

    std::vector<sstring> bottlenecks;
    if (semaphore.get_stats().need_cpu_permits > 0) {
        bottlenecks.push_back("CPU");
    }
    if (semaphore.available_resources().memory <= 0) {
        bottlenecks.push_back("memory");
    }
    if (semaphore.available_resources().count <= 0) {
        bottlenecks.push_back("disk");
    }

    if (!bottlenecks.empty()) {
        fmt::print(os, "Identified bottleneck(s): {}\n", fmt::join(bottlenecks, ", "));
    }

    fmt::print(os, "\n");
    total += do_dump_reader_permit_diagnostics(os, permits, max_lines);
    fmt::print(os, "\n");
    const auto& stats = semaphore.get_stats();
    fmt::print(os, "Stats:\n"
            "permit_based_evictions: {}\n"
            "time_based_evictions: {}\n"
            "inactive_reads: {}\n"
            "total_successful_reads: {}\n"
            "total_failed_reads: {}\n"
            "total_reads_shed_due_to_overload: {}\n"
            "total_reads_killed_due_to_kill_limit: {}\n"
            "reads_admitted: {}\n"
            "reads_enqueued_for_admission: {}\n"
            "reads_enqueued_for_memory: {}\n"
            "reads_admitted_immediately: {}\n"
            "reads_queued_because_ready_list: {}\n"
            "reads_queued_because_need_cpu_permits: {}\n"
            "reads_queued_because_memory_resources: {}\n"
            "reads_queued_because_count_resources: {}\n"
            "total_permits: {}\n"
            "current_permits: {}\n"
            "need_cpu_permits: {}\n"
            "awaits_permits: {}\n"
            "disk_reads: {}\n"
            "sstables_read: {}\n"
            "reads_memory_borrowed_from_shared_pool: {}",
            stats.permit_based_evictions,
            stats.time_based_evictions,
            stats.inactive_reads,
            stats.total_successful_reads,
            stats.total_failed_reads,
            stats.total_reads_shed_due_to_overload,
            stats.total_reads_killed_due_to_kill_limit,
            stats.reads_admitted,
            stats.reads_enqueued_for_admission,
            stats.reads_enqueued_for_memory,
            stats.reads_admitted_immediately,
            stats.reads_queued_because_ready_list,
            stats.reads_queued_because_need_cpu_permits,
            stats.reads_queued_because_memory_resources,
            stats.reads_queued_because_count_resources,
            stats.total_permits,
            stats.current_permits,
            stats.need_cpu_permits,
            stats.awaits_permits,
            stats.disk_reads,
            stats.sstables_read,
            stats.reads_memory_borrowed_from_shared_pool);
}

void maybe_dump_reader_permit_diagnostics(const reader_concurrency_semaphore& semaphore, std::string_view problem, reader_permit::impl* permit) noexcept {
    static thread_local logger::rate_limit rate_limit(std::chrono::seconds(30));

    rcslog.log(log_level::info, rate_limit, "{}", value_of([&] {
        std::ostringstream os;
        do_dump_reader_permit_diagnostics(os, semaphore, problem, permit);
        return std::move(os).str();
    }));
}

} // anonymous namespace

void reader_concurrency_semaphore::inactive_read_handle::abandon() noexcept {
    if (_permit) {
        auto& permit = **_permit;
        auto& sem = permit.semaphore();
        sem.close_reader(std::move(permit.aux_data_ref().ir->reader));
        sem.dequeue_permit(permit);
        // Break the handle <-> inactive read connection, to prevent the inactive
        // read attempting to detach(). Not only is that unnecessary (the handle
        // is abandoning the inactive read), but detach() will reset _permit,
        // which might be the last permit instance alive. Destroying it could
        // yank out *this from under our feet.
        permit.aux_data_ref().ir->handle = nullptr;
        permit.aux_data_ref().ir.reset();
    }
}

reader_concurrency_semaphore::inactive_read_handle::inactive_read_handle(reader_permit permit) noexcept
    : _permit(permit) {
    (*_permit)->aux_data_ref().ir->handle = this;
}

reader_concurrency_semaphore::inactive_read_handle::inactive_read_handle(inactive_read_handle&& o) noexcept
    : _permit(std::exchange(o._permit, std::nullopt)) {
    if (_permit) {
        (*_permit)->aux_data_ref().ir->handle = this;
    }
}

reader_concurrency_semaphore::inactive_read_handle&
reader_concurrency_semaphore::inactive_read_handle::operator=(inactive_read_handle&& o) noexcept {
    if (this == &o) {
        return *this;
    }
    abandon();
    _permit = std::exchange(o._permit, std::nullopt);
    if (_permit) {
        (*_permit)->aux_data_ref().ir->handle = this;    }
    return *this;
}

void reader_concurrency_semaphore::wait_queue::push_to_admission_queue(reader_permit::impl& p) {
    p.unlink();
    _admission_queue.push_back(p);
}

void reader_concurrency_semaphore::wait_queue::push_to_memory_queue(reader_permit::impl& p) {
    p.unlink();
    _memory_queue.push_back(p);
}

reader_permit::impl& reader_concurrency_semaphore::wait_queue::front() {
    if (_memory_queue.empty()) {
        return _admission_queue.front();
    } else {
        return _memory_queue.front();
    }
}

const reader_permit::impl& reader_concurrency_semaphore::wait_queue::front() const {
    return const_cast<wait_queue&>(*this).front();
}

namespace {

struct stop_execution_loop {
};

struct stop_eviction_loop {
};

future<> close_evicted_reader(mutation_reader reader, std::string_view semaphore_name) noexcept {
    const auto schema = reader.schema();
    // Don't let a failed close kill the eviction loop.
    auto f = co_await coroutine::as_future(reader.close());
    if (f.failed()) {
        rcslog.warn("[semaphore {}] failed to close the reader of an evicted inactive read of {}.{}, ignoring: {}",
                semaphore_name, schema->ks_name(), schema->cf_name(), f.get_exception());
    }
}

}

future<> reader_concurrency_semaphore::execution_loop() noexcept {
    while (true) {
        try {
            co_await _ready_list_cv.when([this] { return _execution_loop_woken; });
        } catch (stop_execution_loop) {
            co_return;
        }
        _execution_loop_woken = false;

        maybe_admit_waiters();

        while (!_ready_list.empty()) {
            auto& permit = _ready_list.front();
            dequeue_permit(permit);
            permit.on_executing();
            auto func = std::move(permit.func());
            auto pr = std::move(permit.promise());

            tracing::trace(permit.trace_state(), "[reader concurrency semaphore {}] executing read", _name);

            try {
                func(reader_permit(permit.shared_from_this())).forward_to(std::move(pr));
            } catch (...) {
                pr.set_exception(std::current_exception());
            }

            // We now possibly have >= CPU concurrency, so even if the above read
            // didn't release any resources, just dequeueing it from the
            // _ready_list could allow us to admit new reads.
            maybe_admit_waiters();

            if (need_preempt()) {
                co_await coroutine::maybe_yield();
            }
        }
    }
}

uint64_t reader_concurrency_semaphore::get_serialize_limit() const {
    if (!_serialize_limit_multiplier() || _serialize_limit_multiplier() == std::numeric_limits<uint32_t>::max() || is_unlimited()) [[unlikely]] {
        return std::numeric_limits<uint64_t>::max();
    }
    return _initial_resources.memory * _serialize_limit_multiplier();
}

uint64_t reader_concurrency_semaphore::get_kill_limit() const {
    if (!_kill_limit_multiplier() || _kill_limit_multiplier() == std::numeric_limits<uint32_t>::max() || is_unlimited()) [[unlikely]] {
        return std::numeric_limits<uint64_t>::max();
    }
    return _initial_resources.memory * _kill_limit_multiplier();
}

ssize_t reader_concurrency_semaphore::oom_protection_consumed_memory() const noexcept {
    return consumed_resources().memory - _shared_pool.available_memory();
}

void reader_concurrency_semaphore::consume(reader_permit::impl& permit, resources r) {
    // We check whether we even reached the memory limit first.
    // This is a cheap check and should be false most of the time, providing a
    // cheap short-circuit.
    if (_resources.memory <= 0 && std::cmp_greater_equal(oom_protection_consumed_memory() + r.memory, get_kill_limit())) [[unlikely]] {
        // Don't kill unless kill limit is reached also when shared pool is out from the calculations
        if (std::cmp_greater_equal(consumed_resources().memory + r.memory, _unreduced_memory * _kill_limit_multiplier())) {
            if (permit.on_oom_kill()) {
                ++_stats.total_reads_killed_due_to_kill_limit;
            }
            maybe_dump_reader_permit_diagnostics(*this, "kill limit triggered", &permit);
            throw utils::memory_limit_reached(format("kill limit triggered on semaphore {} by permit {}", _name, permit.description()));
        }
    }

    if (_resources.memory < r.memory && _shared_pool.available_memory() > 0) {
        const ssize_t needed_from_shared = r.memory - _resources.memory;
        const ssize_t from_pool = std::min(needed_from_shared, _shared_pool.available_memory());
        _shared_pool.borrow(from_pool);
        _stats.reads_memory_borrowed_from_shared_pool += from_pool;
        _resources.memory += from_pool;
    }

    _resources -= r;
}

reader_concurrency_semaphore::resources reader_concurrency_semaphore::repay_shared_pool(const resources& r) noexcept {
    // First, recover the deficit: add just enough of r.memory to bring
    // _resources.memory up to 0 (it may be negative when consumption
    // exceeded borrowed amount). Negative _resources.memory speed ups
    // eviction of inactive reads, and avoiding eviction with use of
    // shared pool is desired.
    const ssize_t deficit_recovery = std::clamp(-_resources.memory, ssize_t(0), r.memory);
    const ssize_t remaining = r.memory - deficit_recovery;

    // Then repay the shared pool from the remaining freed memory.
    const ssize_t memory_return = std::min(remaining, _stats.reads_memory_borrowed_from_shared_pool);
    if (memory_return > 0) {
        _shared_pool.repay(memory_return);
        _stats.reads_memory_borrowed_from_shared_pool -= memory_return;
    }

    return {r.count, r.memory - memory_return};
}

void reader_concurrency_semaphore::signal(const resources& r) noexcept {
    resources returned = r;
    if (_stats.reads_memory_borrowed_from_shared_pool > 0) {
        returned = repay_shared_pool(r);
    }

    _resources += returned;
    if (_resources.count > _initial_resources.count || _resources.memory > _initial_resources.memory) [[unlikely]] {
        on_internal_error_noexcept(rcslog,
                format("reader_concurrency_semaphore::signal(): semaphore {} detected resource leak, available {} exceeds initial {}", _name,
                        _resources, _initial_resources));
        _resources.count = std::min(_resources.count, _initial_resources.count);
        _resources.memory = std::min(_resources.memory, _initial_resources.memory);
    }
    maybe_wake_execution_loop();
}

namespace sm = seastar::metrics;
static const sm::label class_label("class");

reader_concurrency_semaphore::reader_concurrency_semaphore(
        utils::updateable_value<int> count,
        ssize_t memory,
        sstring name,
        size_t max_queue_length,
        utils::updateable_value<uint32_t> serialize_limit_multiplier,
        utils::updateable_value<uint32_t> kill_limit_multiplier,
        utils::updateable_value<uint32_t> cpu_concurrency,
        utils::updateable_value<float> preemptive_abort_factor,
        register_metrics metrics,
        reader_concurrency_semaphore_shared_pool& shared_pool)
    : _initial_resources(count, memory)
    , _resources(count, memory)
    , _shared_pool(shared_pool)
    , _count_observer(count.observe([this] (const int& new_count) { set_resources({new_count, _initial_resources.memory}); }))
    , _name(std::move(name))
    , _max_queue_length(max_queue_length)
    , _serialize_limit_multiplier(std::move(serialize_limit_multiplier))
    , _kill_limit_multiplier(std::move(kill_limit_multiplier))
    , _cpu_concurrency(cpu_concurrency)
    , _preemptive_abort_factor(preemptive_abort_factor)
    , _close_readers_gate(format("[reader_concurrency_semaphore {}] close_readers", _name))
    , _permit_gate(format("[reader_concurrency_semaphore {}] permit", _name))
{
    if (metrics == register_metrics::yes) {
        _metrics.emplace();
        _metrics->add_group("database", {
                sm::make_counter("sstable_read_queue_overloads", _stats.total_reads_shed_due_to_overload,
                               sm::description("Counts the number of times the sstable read queue was overloaded. "
                                               "A non-zero value indicates that we have to drop read requests because they arrive faster than we can serve them."),
                               {class_label(_name)}),

                sm::make_gauge("active_reads", [this] { return active_reads(); },
                               sm::description("Holds the number of currently active read operations. "),
                               {class_label(_name)}),

                sm::make_gauge("reads_memory_consumption", [this] { return consumed_resources().memory; },
                               sm::description("Holds the amount of memory consumed by current read operations. "),
                               {class_label(_name)}),

                sm::make_gauge("queued_reads", _stats.waiters,
                               sm::description("Holds the number of currently queued read operations."),
                               {class_label(_name)}),

                sm::make_gauge("paused_reads", _stats.inactive_reads,
                               sm::description("The number of currently active reads that are temporarily paused."),
                               {class_label(_name)}),

                sm::make_counter("paused_reads_permit_based_evictions", _stats.permit_based_evictions,
                               sm::description("The number of paused reads evicted to free up permits."
                                               " Permits are required for new reads to start, and the database will evict paused reads (if any)"
                                               " to be able to admit new ones, if there is a shortage of permits."),
                               {class_label(_name)}),

                sm::make_counter("reads_shed_due_to_overload", _stats.total_reads_shed_due_to_overload,
                               sm::description("The number of reads shed because the admission queue reached its max capacity."
                                               " When the queue is full, excessive reads are shed to avoid overload."),
                               {class_label(_name)}),

                sm::make_gauge("disk_reads", _stats.disk_reads,
                               sm::description("Holds the number of currently active disk read operations. "),
                               {class_label(_name)}),

                sm::make_gauge("sstables_read", _stats.sstables_read,
                               sm::description("Holds the number of currently read sstables. "),
                               {class_label(_name)}),

                sm::make_counter("total_reads", _stats.total_successful_reads,
                               sm::description("Counts the total number of successful user reads on this shard."),
                               {class_label(_name)}),

                sm::make_counter("total_reads_failed", _stats.total_failed_reads,
                               sm::description("Counts the total number of failed user read operations. "
                                               "Add the total_reads to this value to get the total amount of reads issued on this shard."),
                               {class_label(_name)}),

                sm::make_gauge("reads_memory_borrowed_from_shared_pool", [this] { return _stats.reads_memory_borrowed_from_shared_pool; },
                               sm::description("Holds the current amount of memory borrowed from the shared pool."),
                               {class_label(_name)}),
                });
    }
}

reader_concurrency_semaphore::reader_concurrency_semaphore(no_limits, sstring name, register_metrics metrics)
    : reader_concurrency_semaphore(
            utils::updateable_value(std::numeric_limits<int>::max()),
            std::numeric_limits<ssize_t>::max(),
            std::move(name),
            std::numeric_limits<size_t>::max(),
            utils::updateable_value(std::numeric_limits<uint32_t>::max()),
            utils::updateable_value(std::numeric_limits<uint32_t>::max()),
            utils::updateable_value(uint32_t(1)),
            utils::updateable_value(float(0.0)),
            metrics,
            reader_concurrency_semaphore_shared_pool::empty_pool()) {}

reader_concurrency_semaphore::~reader_concurrency_semaphore() {
    if (_on_shared_pool_notify_list) {
        _shared_pool.unregister_wakeup(*this);
    }
    SCYLLA_ASSERT(!_stats.waiters);
    if (!_stats.total_permits) {
        // We allow destroy without stop() when the semaphore wasn't used at all yet.
        return;
    }
    if (!_stopped) {
        on_internal_error_noexcept(rcslog, format("~reader_concurrency_semaphore(): semaphore {} not stopped before destruction", _name));
        // With the below conditions, we can get away with the semaphore being
        // unstopped. In this case don't force an abort.
        SCYLLA_ASSERT(_inactive_reads.empty() && _inactive_reads_to_evict.empty() && !_close_readers_gate.get_count() && !_permit_gate.get_count() && !_execution_loop_future);
        broken();
    }
}

reader_concurrency_semaphore::inactive_read_handle reader_concurrency_semaphore::register_inactive_read(mutation_reader reader,
        const dht::partition_range* range) noexcept {
    auto& permit = reader.permit();
    if (permit->aborted()) {
        permit->release_credited_resources();
        close_reader(std::move(reader));
        return inactive_read_handle();
    }
    if (permit->get_state() == reader_permit::state::waiting_for_memory) {
        // Kill all outstanding memory requests, the read is going to be evicted.
        permit->promise().set_exception(std::make_exception_ptr(std::bad_alloc{}));
        dequeue_permit(*permit);
    }
    permit->on_register_as_inactive();
    if (_blessed_permit == &*permit) {
        _blessed_permit = nullptr;
        maybe_wake_execution_loop();
    }
    if (!should_evict_inactive_read(*permit)) {
      try {
        permit->aux_data().ir.emplace(std::move(reader), range);
        permit->unlink();
        _inactive_reads.push_back(*permit);
        ++_stats.inactive_reads;
        return inactive_read_handle(permit);
      } catch (...) {
        // It is okay to swallow the exception since
        // we're allowed to drop the reader upon registration
        // due to lack of resources. Returning an empty
        // i_r_h here rather than throwing simplifies the caller's
        // error handling.
        rcslog.warn("Registering inactive read failed: {:t}. Ignored as if it was evicted.", std::current_exception());
      }
    } else {
        permit->on_evicted();
        ++_stats.permit_based_evictions;
    }
    close_reader(std::move(reader));
    return inactive_read_handle();
}

void reader_concurrency_semaphore::set_notify_handler(inactive_read_handle& irh, eviction_notify_handler&& notify_handler, std::optional<std::chrono::seconds> ttl_opt) {
    auto& ir = *(*irh._permit)->aux_data_ref().ir;
    ir.notify_handler = std::move(notify_handler);
    if (ttl_opt) {
        irh._permit->set_timeout(lowres_clock::now() + *ttl_opt);
        ir.ttl = true;
    }
}

mutation_reader_opt reader_concurrency_semaphore::unregister_inactive_read(inactive_read_handle irh) {
    if (!irh) {
        return {};
    }
    auto& permit = **irh._permit;
    auto irp = std::move(permit.aux_data().ir);

    if (&permit.semaphore() != this) {
        // unregister from the other semaphore
        // and close the reader, in case on_internal_error
        // doesn't abort.
        auto& sem = permit.semaphore();
        sem.close_reader(std::move(irp->reader));
        on_internal_error(rcslog, fmt::format(
                    "reader_concurrency_semaphore::unregister_inactive_read(): "
                    "attempted to unregister an inactive read with a handle belonging to another semaphore: "
                    "this is {} (0x{:x}) but the handle belongs to {} (0x{:x})",
                    name(),
                    reinterpret_cast<uintptr_t>(this),
                    sem.name(),
                    reinterpret_cast<uintptr_t>(&sem)));
    }

    dequeue_permit(permit);
    permit.on_unregister_as_inactive();
    return std::move(irp->reader);
}

future<bool> reader_concurrency_semaphore::try_evict_one_inactive_read(evict_reason reason) {
    if (_inactive_reads.empty() && _inactive_reads_to_evict.empty()) {
        co_return false;
    }
    auto reader = _inactive_reads_to_evict.empty()
            ? detach_inactive_reader(_inactive_reads.front(), reason)
            : detach_scheduled_inactive_reader(_inactive_reads_to_evict.front());
    co_await reader.close();
    co_return true;
}

void reader_concurrency_semaphore::clear_inactive_reads() {
    while (!_inactive_reads_to_evict.empty()) {
        close_reader(detach_scheduled_inactive_reader(_inactive_reads_to_evict.front()));
    }
    while (!_inactive_reads.empty()) {
        evict(_inactive_reads.front(), evict_reason::manual);
    }
}

future<> reader_concurrency_semaphore::evict_inactive_reads_for_table(table_id id, const dht::partition_range* range) noexcept {
    auto overlaps_with_range = [range] (const reader_concurrency_semaphore::inactive_read& ir) {
        if (!range || !ir.range) {
            return true;
        }
        return ir.range->overlaps(*range, dht::ring_position_comparator(*ir.reader.schema()));
    };

    permit_list_type evicted_readers;
    // Inactive reads scheduled for eviction are still registered, evict them too.
    for (auto* inactive_reads : {&_inactive_reads, &_inactive_reads_to_evict}) {
        auto it = inactive_reads->begin();
        while (it != inactive_reads->end()) {
            auto& permit = *it;
            auto& ir = *permit.aux_data_ref().ir;
            ++it;
            if (ir.reader.schema()->id() == id && overlaps_with_range(ir)) {
                do_detach_inactive_reader(permit, evict_reason::manual);
                permit.unlink();
                evicted_readers.push_back(permit);
            }
        }
    }
    while (!evicted_readers.empty()) {
        auto& permit = evicted_readers.front();
        auto irp = std::move(permit.aux_data().ir);
        permit.unlink();
        _permit_list.push_back(permit);
        // Closing the reader might destroy the last permit instance, killing the
        // permit itself, so this close has to be last in this scope.
        co_await irp->reader.close();
    }
}

std::runtime_error reader_concurrency_semaphore::stopped_exception() {
    return std::runtime_error(format("{} was stopped", _name));
}

future<> reader_concurrency_semaphore::stop() noexcept {
    SCYLLA_ASSERT(!_stopped);
    _stopped = true;
    clear_inactive_reads();
    // The eviction loop is kept alive while waiting for the permits, to evict
    // the inactive reads whose timer expires in the meanwhile.
    co_await _permit_gate.close();
    // No permits left, so no inactive reads either, the eviction loop is idle.
    // Stop it, it releases its _close_readers_gate holder on exit.
    _eviction_cv.broken(std::make_exception_ptr(stop_eviction_loop{}));
    // Gate for closing readers is only closed after waiting for all reads, as the evictable
    // readers might take the inactive registration path and find the gate closed.
    co_await _close_readers_gate.close();
    _ready_list_cv.broken(std::make_exception_ptr(stop_execution_loop{}));
    if (_execution_loop_future) {
        co_await std::move(*_execution_loop_future);
    }
    broken(std::make_exception_ptr(stopped_exception()));
    co_return;
}

void reader_concurrency_semaphore::do_detach_inactive_reader(reader_permit::impl& permit, evict_reason reason) noexcept {
    dequeue_permit(permit);
    auto& ir = *permit.aux_data_ref().ir;
    ir.detach();
    ir.reader.permit()->on_evicted();
    tracing::trace(permit.trace_state(), "[reader_concurrency_semaphore {}] evicted, reason: {}", _name, reason);
    try {
        if (ir.notify_handler) {
            ir.notify_handler(reason);
        }
    } catch (...) {
        rcslog.error("[semaphore {}] evict(): notify handler failed for inactive read evicted due to {}: {:t}", _name, static_cast<int>(reason), std::current_exception());
    }
    switch (reason) {
        case evict_reason::permit:
            ++_stats.permit_based_evictions;
            break;
        case evict_reason::time:
            ++_stats.time_based_evictions;
            break;
        case evict_reason::manual:
            break;
    }
}

mutation_reader reader_concurrency_semaphore::detach_inactive_reader(reader_permit::impl& permit, evict_reason reason) noexcept {
    do_detach_inactive_reader(permit, reason);
    auto irp = std::move(permit.aux_data().ir);
    return std::move(irp->reader);
}

void reader_concurrency_semaphore::evict(reader_permit::impl& permit, evict_reason reason) noexcept {
    close_reader(detach_inactive_reader(permit, reason));
}

void reader_concurrency_semaphore::schedule_eviction(reader_permit::impl& permit) noexcept {
    permit.unlink();
    _inactive_reads_to_evict.push_back(permit);
    _eviction_cv.signal();
}

mutation_reader reader_concurrency_semaphore::detach_scheduled_inactive_reader(reader_permit::impl& permit) noexcept {
    if (permit.aux_data_ref().ir->ttl) {
        // The TTL expired, mark the permit now. An expired timeout of the
        // read was marked by the timer already.
        permit.mark_timed_out();
    }
    return detach_inactive_reader(permit, evict_reason::time);
}

void reader_concurrency_semaphore::maybe_start_eviction_loop() {
    if (_eviction_loop_started) {
        return;
    }
    // The loop holds _close_readers_gate until it exits, stop() waits for it via the gate.
    (void)with_gate(_close_readers_gate, [this] { return eviction_loop(); });
    // Set only after with_gate() succeeded, so the loop can be started on a retry, if it throws.
    _eviction_loop_started = true;
}

future<> reader_concurrency_semaphore::eviction_loop() noexcept {
    const auto find_evictable = [this] {
        return std::ranges::find_if(_inactive_reads, [this] (const reader_permit::impl& permit) {
            return should_evict_inactive_read(permit);
        });
    };
    const auto has_work = [this, &find_evictable] {
        return !_inactive_reads_to_evict.empty() || find_evictable() != _inactive_reads.end();
    };
    while (true) {
        try {
            co_await _eviction_cv.when(has_work);
        } catch (stop_eviction_loop) {
            co_return;
        }

        while (has_work()) {
            // Evict the inactive reads whose timer expired first: they are
            // evicted anyway and closing them might free up enough resources
            // to spare evicting more inactive reads.
            auto reader = _inactive_reads_to_evict.empty()
                    ? detach_inactive_reader(*find_evictable(), evict_reason::permit)
                    : detach_scheduled_inactive_reader(_inactive_reads_to_evict.front());
            co_await close_evicted_reader(std::move(reader), _name);
            co_await coroutine::maybe_yield();
        }
    }
}

void reader_concurrency_semaphore::close_reader(mutation_reader reader) {
    // It is safe to discard the future since it is waited on indirectly
    // by closing the _close_readers_gate in stop().
    (void)with_gate(_close_readers_gate, [reader = std::move(reader)] () mutable {
        return reader.close();
    });
}

reader_concurrency_semaphore::reason reader_concurrency_semaphore::has_available_units(const resources& r) const {
    if (_resources.non_zero() && _resources.count >= r.count && _resources.memory >= r.memory) {
        return reason::all_ok;
    }

    // Special case: when there is no active reader (based on count) admit one
    // regardless of availability of memory.
    if (_resources.count == _initial_resources.count) {
        return reason::all_ok;
    }

    if (_resources.count < r.count) {
        return reason::count_resources;
    }

    {
        const ssize_t needed_from_shared = r.memory - _resources.memory;
        if (_shared_pool.available_memory() >= needed_from_shared) {
            return reason::all_ok;
        }
    }
    return reason::memory_resources;
}

bool reader_concurrency_semaphore::cpu_concurrency_limit_reached() const {
    return (_stats.need_cpu_permits - _stats.awaits_permits) >= _cpu_concurrency();
}

std::exception_ptr reader_concurrency_semaphore::check_queue_size(std::string_view queue_name) {
    if (_stats.waiters >= _max_queue_length) {
        _stats.total_reads_shed_due_to_overload++;
        maybe_dump_reader_permit_diagnostics(*this, fmt::format("{} queue overload", queue_name), nullptr);
        return std::make_exception_ptr(std::runtime_error(fmt::format("{}: {} queue overload", _name, queue_name)));
    }
    return {};
}

future<> reader_concurrency_semaphore::enqueue_waiter(reader_permit::impl& permit, wait_on wait) {
    if (auto ex = check_queue_size("wait")) {
        return make_exception_future<>(std::move(ex));
    }
    permit.promise() = {};
    auto fut = permit.promise().get_future();
    if (wait == wait_on::admission) {
        permit.on_waiting_for_admission();
        _wait_list.push_to_admission_queue(permit);
        ++_stats.reads_enqueued_for_admission;
    } else {
        permit.on_waiting_for_memory();
        auto& ad = permit.aux_data();
        ad.fut.emplace(std::move(fut));
        fut = ad.fut->get_future();
        _wait_list.push_to_memory_queue(permit);
        ++_stats.reads_enqueued_for_memory;
    }
    ++_stats.waiters;
    return fut;
}

void reader_concurrency_semaphore::evict_readers_in_background() noexcept {
    // The eviction loop evicts inactive reads while should_evict_inactive_read() is true for any of them.
    _eviction_cv.signal();
}

reader_concurrency_semaphore::reason
reader_concurrency_semaphore::can_admit_read(const reader_permit::impl& permit) const noexcept {
    if (_resources.memory < 0) [[unlikely]] {
        const auto consumed_memory = oom_protection_consumed_memory();
        if (std::cmp_greater_equal(consumed_memory, get_kill_limit())) {
            return reason::memory_resources;
        }
        if (std::cmp_greater_equal(consumed_memory, get_serialize_limit())) {
            if (_blessed_permit) {
                // blessed permit is never in the wait list
                return reason::memory_resources;
            } else {
                if (permit.get_state() == reader_permit::state::waiting_for_memory) {
                    return reason::all_ok;
                } else {
                    return reason::memory_resources;
                }
            }
        }
    }

    if (permit.get_state() == reader_permit::state::waiting_for_memory) {
        return reason::all_ok;
    }

    if (!_ready_list.empty()) {
        return reason::ready_list;
    }

    if (cpu_concurrency_limit_reached()) {
        return reason::need_cpu_permits;
    }

    return has_available_units(permit.admission_credit());
}

bool reader_concurrency_semaphore::should_evict_inactive_read(const reader_permit::impl& permit) const noexcept {
    if (_resources.memory < 0 && permit.resources().memory) {
        return true;
    }
    if (_resources.count < 0 && permit.resources().count) {
        return true;
    }
    if (!_wait_list.empty()) {
        const auto r = can_admit_read(_wait_list.front());
        if (r == reason::memory_resources && permit.resources().memory) {
            return true;
        }
        if (r == reason::count_resources && permit.resources().count) {
            return true;
        }
    }
    return false;
}

future<> reader_concurrency_semaphore::do_wait_admission(reader_permit::impl& permit) {
    if (!_execution_loop_future) {
        _execution_loop_future.emplace(execution_loop());
    }

    static uint64_t stats::*stats_table[] = {
        &stats::reads_admitted_immediately,
        &stats::reads_queued_because_ready_list,
        &stats::reads_queued_because_need_cpu_permits,
        &stats::reads_queued_because_memory_resources,
        &stats::reads_queued_because_count_resources
    };

    static const char* result_as_string[] = {
        "admitted immediately",
        "queued because of non-empty ready list",
        "queued because of need_cpu permits",
        "queued because of memory resources",
        "queued because of count resources"
    };

    const auto why = can_admit_read(permit);
    ++(_stats.*stats_table[static_cast<int>(why)]);
    tracing::trace(permit.trace_state(), "[reader concurrency semaphore {}] {}", _name, result_as_string[static_cast<int>(why)]);
    if (why != reason::all_ok || !_wait_list.empty()) {
        auto fut = enqueue_waiter(permit, wait_on::admission);
        if (why == reason::all_ok && !_wait_list.empty()) {
            // Enters the case where the semaphore can admit waiters yet it has waiters.
            // Hence, wake the execution loop to process the waiters. Since readers are
            // no longer admitted as soon as they can, the resource release could be delayed
            // as well.
            maybe_wake_execution_loop();
        } else if ((why == reason::memory_resources || why == reason::count_resources)
                && (!_inactive_reads.empty() || !_inactive_reads_to_evict.empty())) {
            // Admission might be possible after evicting some inactive reads.
            tracing::trace(permit.trace_state(), "[reader concurrency semaphore {}] evicting inactive reads in the background to free up resources", _name);
            evict_readers_in_background();
        }
        return fut;
    }

    permit.on_admission();
    ++_stats.reads_admitted;
    if (permit.func()) {
        return with_ready_permit(permit);
    }
    return make_ready_future<>();
}

void reader_concurrency_semaphore::maybe_admit_waiters() noexcept {
    const auto borrowed_before = _stats.reads_memory_borrowed_from_shared_pool;
    auto why = reason::all_ok;
    while (!_wait_list.empty() && (why = can_admit_read(_wait_list.front())) == reason::all_ok) {
        auto& permit = _wait_list.front();
        dequeue_permit(permit);
        try {
            // Do not admit the read as it is unlikely to finish before its timeout. The condition is:
            // permit's remaining time <= preemptive_abort_factor * permit's time budget
            //
            // The additional checks are needed:
            // + remaining_time > 0 -- to avoid preemptive aborting reads that already timed out but are still
            //                         in the wait list due to scheduling delays. It also effectively disables
            //                         preemptive aborting when the factor is set to 0
            // + permit.timeout() < db::no_timeout -- to avoid preemptively aborting reads without timeout.
            //                                        Useful is tests when _preemptive_abort_factor is set to 1.0
            //                                        to avoid additional sleeps to wait for the read to be shed.
            //
            // Only apply to permits waiting for admission -- permits waiting for memory are already
            // executing reads and should not be preemptively aborted.
            if (permit.get_state() == reader_permit::state::waiting_for_admission) {
                const auto time_budget = permit.timeout() - permit.created();
                const auto remaining_time = permit.timeout() - db::timeout_clock::now();
                if (remaining_time > db::timeout_clock::duration::zero() &&
                        permit.timeout() < db::no_timeout &&
                        remaining_time <= _preemptive_abort_factor() * time_budget) {
                    permit.on_preemptive_aborted();
                    using ms = std::chrono::milliseconds;
                    tracing::trace(permit.trace_state(), "[reader concurrency semaphore {}] read shed as unlikely to finish (elapsed: {}, timeout: {}, preemptive_factor: {})",
                                   _name,
                                   std::chrono::duration_cast<ms>(time_budget - remaining_time),
                                   std::chrono::duration_cast<ms>(time_budget),
                                   _preemptive_abort_factor());
                    continue;
                }
            }

            if (permit.get_state() == reader_permit::state::waiting_for_memory) {
                _blessed_permit = &permit;
                permit.on_granted_memory();
            } else {
                permit.on_admission();
                ++_stats.reads_admitted;
            }
            if (permit.func()) {
                permit.unlink();
                _ready_list.push_back(permit);
                wake_execution_loop();
                permit.on_waiting_for_execution();
                ++_stats.waiters;
            } else {
                permit.promise().set_value();
            }
        } catch (...) {
            permit.promise().set_exception(std::current_exception());
        }
    }
    if (_stats.reads_memory_borrowed_from_shared_pool > borrowed_before) {
        // We took some memory from the shared pool while admitting. If memory
        // still remains in the pool, hand the wakeup off to the next waiting
        // semaphore so a single large return can satisfy several waiters in
        // order, instead of stalling them until the next return to the pool.
        // Done before re-registering ourselves below so we offer the memory to
        // a different semaphore rather than waking ourselves again.
        _shared_pool.maybe_wake_next_waiter();
    }
    if (!_wait_list.empty()) {
        if (why == reason::memory_resources || why == reason::count_resources) {
            // Evicting readers will trigger another call to `maybe_admit_waiters()` from `signal()`.
            evict_readers_in_background();
        }
        // We have waiters that could not be admitted.  If the shared pool
        // has memory returned by another semaphore, we want to be woken up
        // to re-evaluate admission.
        // Eviction may not free anything (no inactive read may hold the
        // resource the waiter needs), so register for the wakeup regardless.
        _shared_pool.request_wakeup(*this);
    }
}

void reader_concurrency_semaphore::wake_execution_loop() noexcept {
    _execution_loop_woken = true;
    _ready_list_cv.signal();
}

void reader_concurrency_semaphore::maybe_wake_execution_loop() noexcept {
    if (!_wait_list.empty()) {
        wake_execution_loop();
    }
}

future<> reader_concurrency_semaphore::request_memory(reader_permit::impl& permit, size_t memory) {
    // Already blocked on memory?
    if (permit.get_state() == reader_permit::state::waiting_for_memory) {
        return permit.aux_data_ref().fut->get_future();
    }

    if (_resources.memory > 0 || std::cmp_less(oom_protection_consumed_memory() + ssize_t(memory), get_serialize_limit())) {
        permit.on_granted_memory();
        return make_ready_future<>();
    }

    if (!_blessed_permit) {
        _blessed_permit = &permit;
    }

    if (_blessed_permit == &permit) {
        permit.on_granted_memory();
        return make_ready_future<>();
    }

    return enqueue_waiter(permit, wait_on::memory);
}

void reader_concurrency_semaphore::dequeue_permit(reader_permit::impl& permit) {
    switch (permit.get_state()) {
        case reader_permit::state::waiting_for_admission:
        case reader_permit::state::waiting_for_memory:
        case reader_permit::state::waiting_for_execution:
            if (_stats.waiters > 0) {
                --_stats.waiters;
            } else {
                on_internal_error_noexcept(rcslog, "reader_concurrency_semaphore::dequeue_permit(): invalid state: no waiters yet dequeueing a waiting permit");
            }
            break;
        case reader_permit::state::inactive:
        case reader_permit::state::evicted:
            --_stats.inactive_reads;
            break;
        case reader_permit::state::active:
        case reader_permit::state::active_need_cpu:
        case reader_permit::state::active_await:
        case reader_permit::state::preemptive_aborted:
            on_internal_error_noexcept(rcslog, format("reader_concurrency_semaphore::dequeue_permit(): unrecognized queued state: {}", permit.get_state()));
    }
    permit.unlink();
    _permit_list.push_back(permit);
}

void reader_concurrency_semaphore::on_permit_preemptive_aborted() noexcept {
    ++_stats.total_reads_shed_due_to_overload;
}

void reader_concurrency_semaphore::on_permit_created(reader_permit::impl& permit) {
    // Readers (and so inactive reads) cannot exist
    // without a permit, so the eviction loop is guaranteed to be running by
    // the time it is needed. Failing to start it fails the permit creation.
    maybe_start_eviction_loop();
    _permit_gate.enter();
    _permit_list.push_back(permit);
    ++_stats.total_permits;
    ++_stats.current_permits;
}

void reader_concurrency_semaphore::on_permit_destroyed(reader_permit::impl& permit) noexcept {
    permit.unlink();
    _permit_gate.leave();
    --_stats.current_permits;
    if (_blessed_permit == &permit) {
        _blessed_permit = nullptr;
        maybe_wake_execution_loop();
    }
}

void reader_concurrency_semaphore::on_permit_need_cpu() noexcept {
    ++_stats.need_cpu_permits;
}

void reader_concurrency_semaphore::on_permit_not_need_cpu() noexcept {
    SCYLLA_ASSERT(_stats.need_cpu_permits);
    --_stats.need_cpu_permits;
    SCYLLA_ASSERT(_stats.need_cpu_permits >= _stats.awaits_permits);
    maybe_wake_execution_loop();
}

void reader_concurrency_semaphore::on_permit_awaits() noexcept {
    ++_stats.awaits_permits;
    SCYLLA_ASSERT(_stats.need_cpu_permits >= _stats.awaits_permits);
    maybe_wake_execution_loop();
}

void reader_concurrency_semaphore::on_permit_not_awaits() noexcept {
    SCYLLA_ASSERT(_stats.awaits_permits);
    --_stats.awaits_permits;
}

future<reader_permit> reader_concurrency_semaphore::obtain_permit(schema_ptr schema, const char* const op_name, size_t memory_credit,
        db::timeout_clock::time_point timeout, tracing::trace_state_ptr trace_ptr) {
    auto permit = reader_permit(*this, std::move(schema), std::string_view(op_name), {1, static_cast<ssize_t>(memory_credit)}, timeout, std::move(trace_ptr));
    return do_wait_admission(*permit).then([permit] () mutable {
        return std::move(permit);
    });
}

future<reader_permit> reader_concurrency_semaphore::obtain_permit(schema_ptr schema, sstring&& op_name, size_t memory_credit,
        db::timeout_clock::time_point timeout, tracing::trace_state_ptr trace_ptr) {
    auto permit = reader_permit(*this, std::move(schema), std::move(op_name), {1, static_cast<ssize_t>(memory_credit)}, timeout, std::move(trace_ptr));
    return do_wait_admission(*permit).then([permit] () mutable {
        return std::move(permit);
    });
}

reader_permit reader_concurrency_semaphore::make_tracking_only_permit(schema_ptr schema, const char* const op_name,
        db::timeout_clock::time_point timeout, tracing::trace_state_ptr trace_ptr) {
    return reader_permit(*this, std::move(schema), std::string_view(op_name), {}, timeout, std::move(trace_ptr));
}

reader_permit reader_concurrency_semaphore::make_tracking_only_permit(schema_ptr schema, sstring&& op_name,
        db::timeout_clock::time_point timeout, tracing::trace_state_ptr trace_ptr) {
    return reader_permit(*this, std::move(schema), std::move(op_name), {}, timeout, std::move(trace_ptr));
}

future<> reader_concurrency_semaphore::with_permit(schema_ptr schema, const char* const op_name, size_t memory_credit,
        db::timeout_clock::time_point timeout, tracing::trace_state_ptr trace_ptr, reader_permit_opt& permit_holder, read_func func) {
    permit_holder = reader_permit(*this, std::move(schema), std::string_view(op_name), {1, static_cast<ssize_t>(memory_credit)}, timeout, std::move(trace_ptr));
    auto permit = *permit_holder;
    permit->func() = std::move(func);
    return do_wait_admission(*permit);
}

future<> reader_concurrency_semaphore::with_ready_permit(reader_permit::impl& permit) {
    if (auto ex = check_queue_size("ready")) {
        return make_exception_future<>(std::move(ex));
    }
    permit.promise() = {};
    auto fut = permit.promise().get_future();
    permit.unlink();
    _ready_list.push_back(permit);
    permit.on_waiting_for_execution();
    ++_stats.waiters;
    wake_execution_loop();
    return fut;
}

future<> reader_concurrency_semaphore::with_ready_permit(reader_permit permit, read_func func) {
    permit->func() = std::move(func);
    return with_ready_permit(*permit);
}

void reader_concurrency_semaphore::set_resources(resources r, size_t unreduced_memory) {
    _unreduced_memory = unreduced_memory;
    auto delta = r - _initial_resources;
    _initial_resources = r;
    _resources += delta;
    maybe_wake_execution_loop();
}

void reader_concurrency_semaphore::broken(std::exception_ptr ex) {
    if (!ex) {
        ex = std::make_exception_ptr(broken_semaphore{});
    }
    while (!_wait_list.empty()) {
        auto& permit = _wait_list.front();
        permit.promise().set_exception(ex);
        dequeue_permit(permit);
    }
}

std::string reader_concurrency_semaphore::dump_diagnostics(unsigned max_lines) const {
    std::ostringstream os;
    do_dump_reader_permit_diagnostics(os, *this, "user request", nullptr, max_lines);
    return std::move(os).str();
}

void reader_concurrency_semaphore::foreach_permit(noncopyable_function<void(const reader_permit::impl&)> func) const {
    std::ranges::for_each(_permit_list, std::ref(func));
    std::ranges::for_each(_wait_list._admission_queue, std::ref(func));
    std::ranges::for_each(_wait_list._memory_queue, std::ref(func));
    std::ranges::for_each(_ready_list, std::ref(func));
    std::ranges::for_each(_inactive_reads, std::ref(func));
    std::ranges::for_each(_inactive_reads_to_evict, std::ref(func));
}

void reader_concurrency_semaphore::foreach_permit(noncopyable_function<void(const reader_permit&)> func) const {
    foreach_permit([func = std::move(func)] (const reader_permit::impl& p) {
        // We cast away const to construct a reader_permit but the resulting
        // object is passed as const& so there is no const violation here.
        func(reader_permit(const_cast<reader_permit::impl&>(p).shared_from_this()));
    });
}

// A file that tracks the memory usage of buffers resulting from read
// operations.
class tracking_file_impl : public file_impl {
    file _tracked_file;
    reader_permit _permit;

public:
    tracking_file_impl(file file, reader_permit permit)
        : file_impl(*get_file_impl(file))
        , _tracked_file(std::move(file))
        , _permit(std::move(permit)) {
    }

    tracking_file_impl(const tracking_file_impl&) = delete;
    tracking_file_impl& operator=(const tracking_file_impl&) = delete;
    tracking_file_impl(tracking_file_impl&&) = default;
    tracking_file_impl& operator=(tracking_file_impl&&) = default;

    virtual future<size_t> write_dma(uint64_t pos, const void* buffer, size_t len, io_intent* intent) override {
        return get_file_impl(_tracked_file)->write_dma(pos, buffer, len, intent);
    }

    virtual future<size_t> write_dma(uint64_t pos, std::vector<iovec> iov, io_intent* intent) override {
        return get_file_impl(_tracked_file)->write_dma(pos, std::move(iov), intent);
    }

    virtual future<size_t> read_dma(uint64_t pos, void* buffer, size_t len, io_intent* intent) override {
        return get_file_impl(_tracked_file)->read_dma(pos, buffer, len, intent);
    }

    virtual future<size_t> read_dma(uint64_t pos, std::vector<iovec> iov, io_intent* intent) override {
        return get_file_impl(_tracked_file)->read_dma(pos, iov, intent);
    }

    virtual future<> flush(void) override {
        return get_file_impl(_tracked_file)->flush();
    }

    virtual future<struct stat> stat(void) override {
        return get_file_impl(_tracked_file)->stat();
    }

    virtual future<> truncate(uint64_t length) override {
        return get_file_impl(_tracked_file)->truncate(length);
    }

    virtual future<> discard(uint64_t offset, uint64_t length) override {
        return get_file_impl(_tracked_file)->discard(offset, length);
    }

    virtual future<> allocate(uint64_t position, uint64_t length) override {
        return get_file_impl(_tracked_file)->allocate(position, length);
    }

    virtual future<uint64_t> size(void) override {
        return get_file_impl(_tracked_file)->size();
    }

    virtual future<> close() override {
        return get_file_impl(_tracked_file)->close();
    }

    virtual std::unique_ptr<file_handle_impl> dup() override {
        return get_file_impl(_tracked_file)->dup();
    }

    virtual subscription<directory_entry> list_directory(std::function<future<> (directory_entry de)> next) override {
        return get_file_impl(_tracked_file)->list_directory(std::move(next));
    }

    virtual future<temporary_buffer<uint8_t>> dma_read_bulk(uint64_t offset, size_t range_size, io_intent* intent) override {
        return _permit.request_memory(range_size).then([this, offset, range_size, intent] (reader_permit::resource_units units) {
            return get_file_impl(_tracked_file)->dma_read_bulk(offset, range_size, intent).then([units = std::move(units)] (temporary_buffer<uint8_t> buf) mutable {
                return make_ready_future<temporary_buffer<uint8_t>>(make_tracked_temporary_buffer(std::move(buf), std::move(units)));
            });
        });
    }
};

file make_tracked_file(file f, reader_permit p) {
    return file(make_shared<tracking_file_impl>(f, std::move(p)));
}
