/*
 * Copyright (C) 2017-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once
#include <seastar/core/scheduling.hh>
#include <seastar/core/timer.hh>
#include <seastar/core/lowres_clock.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/file.hh>
#include <seastar/util/bool_class.hh>
#include <seastar/util/log.hh>
#include <chrono>
#include <optional>
#include <cmath>

#include "utils/updateable_value.hh"
#include "seastarx.hh"
#include "backlog_controller_fwd.hh"
#include "compaction/compaction_backlog_manager.hh"

// Simple proportional controller to adjust shares for processes for which a backlog can be clearly
// defined.
//
// Goal is to consume the backlog as fast as we can, but not so fast that we steal all the CPU from
// incoming requests, and at the same time minimize user-visible fluctuations in the quota.
//
// What that translates to is we'll try to keep the backlog's first derivative at 0 (IOW, we keep
// backlog constant). As the backlog grows we increase CPU usage, decreasing CPU usage as the
// backlog diminishes.
//
// The exact point at which the controller stops determines the desired CPU usage. As the backlog
// grows and approach a maximum desired, we need to be more aggressive. We will therefore define two
// thresholds, and increase the constant as we cross them.
//
// Doing that divides the range in three (before the first, between first and second, and after
// second threshold), and we'll be slow to grow in the first region, grow normally in the second
// region, and aggressively in the third region.
//
// The constants q1 and q2 are used to determine the proportional factor at each stage.
class backlog_controller {
public:
    using scheduling_group = seastar::scheduling_group;

    future<> shutdown() {
        _update_timer.cancel();
        return std::move(_inflight_update);
    }

    future<> update_static_shares(float static_shares) {
        _static_shares = static_shares;
        return make_ready_future<>();
    }

protected:
    struct control_point {
        float input;
        float output;
    };

    scheduling_group _scheduling_group;

    std::vector<control_point> _control_points;

    std::function<float()> _current_backlog;
    timer<> _update_timer;
    // updating shares for an I/O class may contact another shard and returns a future.
    future<> _inflight_update;

    // Used when the controllers are disabled and a static share is used
    // When that option is deprecated we should remove this.
    float _static_shares;

    virtual void update_controller(float quota);

    bool controller_disabled() const noexcept {
        return _static_shares > 0;
    }

    void adjust();

    backlog_controller(scheduling_group sg, std::chrono::milliseconds interval,
                       std::vector<control_point> control_points, std::function<float()> backlog,
                       float static_shares = 0)
        : _scheduling_group(std::move(sg))
        , _control_points()
        , _current_backlog(std::move(backlog))
        , _update_timer([this] { adjust(); })
        , _inflight_update(make_ready_future<>())
        , _static_shares(static_shares)
    {
        _control_points.insert(_control_points.end(), control_points.begin(), control_points.end());
        _update_timer.arm_periodic(interval);
    }

    virtual ~backlog_controller() {}
public:
    backlog_controller(backlog_controller&&) = default;
    float backlog_of_shares(float shares) const;
    float current_backlog() const { return _current_backlog(); }
};

// memtable flush CPU controller.
//
// - First threshold is the soft limit line,
// - Maximum is the point in which we'd stop consuming request,
// - Second threshold is halfway between them.
//
// Below the soft limit, we are in no particular hurry to flush, since it means we're set to
// complete flushing before we a new memtable is ready. The quota is dirty * q1, and q1 is set to a
// low number.
//
// The first half of the virtual dirty region is where we expect to be usually, so we have a low
// slope corresponding to a sluggish response between q1 * soft_limit and q2.
//
// In the second half, we're getting close to the hard dirty limit so we increase the slope and
// become more responsive, up to a maximum quota of qmax.
class flush_controller : public backlog_controller {
    static constexpr float hard_dirty_limit = 1.0f;
public:
    flush_controller(backlog_controller::scheduling_group sg, float static_shares, std::chrono::milliseconds interval, float soft_limit, std::function<float()> current_dirty)
        : backlog_controller(std::move(sg), std::move(interval),
          std::vector<backlog_controller::control_point>({{0.0, 0.0}, {soft_limit, 10}, {soft_limit + (hard_dirty_limit - soft_limit) / 2, 200} , {hard_dirty_limit, 1000}}),
          std::move(current_dirty),
          static_shares
        )
    {}
};

// Sets the shares of the compaction scheduling group.
class compaction_controller {
public:
    // The backlog a tracker reports when it can't compute one, e.g. for a strategy
    // without a backlog model. A controller then gives compaction its maximum shares.
    static constexpr float disable_backlog = std::numeric_limits<double>::infinity();
    static constexpr float backlog_disabled(float backlog) { return std::isinf(backlog); }

    virtual ~compaction_controller() = default;
    virtual future<> shutdown() = 0;
    // Static shares, when positive, replace the controller's own.
    virtual future<> update_static_shares(float static_shares) = 0;
    // Caps the shares the controller gives compaction.
    virtual void set_max_shares(float max_shares) = 0;
};

// Sets the shares from the backlog, normalized by the available memory, through a
// piecewise-linear curve.
class backlog_proportional_compaction_controller final : public compaction_controller, public backlog_controller {
public:
    static constexpr unsigned normalization_factor = 30;
    static inline const std::vector<backlog_controller::control_point> default_control_points = {
            backlog_controller::control_point{0.0, 50}, {1.5, 100}, {normalization_factor, default_compaction_maximum_shares}};
    // Whether the normalization factor, the input of the last control point, is finite and
    // greater than the input of the one before it.
    static bool valid_normalization_factor(float normalization_factor) noexcept;
    // Throws std::invalid_argument unless the normalization factor is valid.
    static void validate_normalization_factor(float normalization_factor);
    backlog_proportional_compaction_controller(backlog_controller::scheduling_group sg, float static_shares, std::optional<float> max_shares,
        float normalization_factor, std::chrono::milliseconds interval, std::function<float()> current_backlog)
        : backlog_controller(std::move(sg), std::move(interval),
          default_control_points,
          std::move(current_backlog),
          static_shares
        )
    {
        _control_points.back().input = normalization_factor;
        if (max_shares) {
            set_max_shares(*max_shares);
        }
    }

    future<> shutdown() override {
        return backlog_controller::shutdown();
    }
    future<> update_static_shares(float static_shares) override {
        return backlog_controller::update_static_shares(static_shares);
    }
    // Updates the maximum output value for control points.
    void set_max_shares(float max_shares) override;
    // Moves the last control point to a new, valid, normalization factor.
    void set_normalization_factor(float normalization_factor) noexcept {
        _control_points.back().input = normalization_factor;
    }
};

// Sets the shares so that compaction keeps up with the work ingestion creates, by
// comparing how fast compaction must run, the target, with how fast it runs, both
// summed over all compaction groups:
//
//   shares = shares * (target / achieved)^gain
//
// The gain, below 1, and the step limit make each update move only part of the way,
// since the rates are averaged over minutes and react to the shares slowly. The lower
// the gain, the smaller the part.
//
// What compaction achieves is measured over two windows: a short one, what it does
// now, and the long one the target is computed over. The shares go up only while
// compaction is behind over both, and down only while it is ahead over both. When the
// two disagree, the shares stay: a pause in compaction after keeping up over the long
// window isn't falling behind, and catching up for a few minutes doesn't make up for
// falling behind over the long window.
class rate_matching_compaction_controller final : public compaction_controller {
public:
    using scheduling_group = seastar::scheduling_group;
    // In a dry run, the controller computes the shares, and logs them and what led to
    // them, but doesn't set them: another controller does.
    using dry_run = seastar::bool_class<struct dry_run_tag>;

    static constexpr float min_shares = 50;
    struct config {
        // The window the rates are averaged over. It sets how quickly the controller
        // follows a change in the workload: the rates show a new ingestion rate only once
        // the window covers it, so the shares settle within about a window.
        std::chrono::seconds rate_window{1800};
        // The window the achieved rate is averaged over. Shorter than rate_window, because
        // the comparison needs what compaction does now, not half an hour ago. Compaction
        // progress is counted at every update, so a few updates are enough. With both
        // windows equal, a burst of compaction kept showing for a whole window after it
        // ended, the shares fell to the minimum meanwhile, and the next burst followed.
        std::chrono::seconds achieved_window{300};
        // The gain, in (0, 1]: how strongly an update moves the shares toward the target. The
        // compaction_rate_matching_controller_responsiveness option. gain and max_step can
        // change at runtime: the controller uses their current values at every update.
        utils::updateable_value<double> gain = utils::updateable_value<double>(0.3);
        // An update changes the shares by up to this factor, either way.
        utils::updateable_value<double> max_step = utils::updateable_value<double>(2);

        // Throws std::invalid_argument if a setting is out of its range.
        void validate() const;
    };

private:
    config _config;
    scheduling_group _scheduling_group;
    std::function<compaction::compaction_rates()> _current_rates;
    float _static_shares;
    // FIXME: the maximum is the backlog controller's by default, but this one doesn't
    // have to stop there. Lift the default once tested; compaction_max_shares can raise
    // it meanwhile.
    float _max_shares = default_compaction_maximum_shares;
    // Start at the minimum and rise as compaction falls behind, rather than from the
    // scheduling group's shares: until a controller sets them, they are the group's
    // default, the maximum, e.g. when the controller is created early at startup, or in
    // shadow mode.
    float _shares = min_shares;
    // The rates at the last update.
    compaction::compaction_rates _last_rates;
    dry_run _dry_run;
    // A dry run logs its updates at most this often, so as not to flood the logs.
    seastar::logger::rate_limit _dry_run_log_limit{std::chrono::seconds(30)};
    timer<> _update_timer;

    void adjust();
public:
    rate_matching_compaction_controller(config cfg, scheduling_group sg, float static_shares, std::optional<float> max_shares, std::chrono::milliseconds interval,
            std::function<compaction::compaction_rates()> current_rates, dry_run dry_run = dry_run::no);

    future<> shutdown() override;
    future<> update_static_shares(float static_shares) override;
    void set_max_shares(float max_shares) override;

    // The shares the controller set, or would set in a dry run.
    float shares() const noexcept {
        return _shares;
    }
    // The rates at the last update.
    const compaction::compaction_rates& last_rates() const noexcept {
        return _last_rates;
    }

    // The shares after an update from `shares`, given the rates. A target above what
    // compaction achieves over both windows raises them, by the step towards the nearer
    // of the two. A target below both lowers them, the same way. With no target, i.e.
    // nothing pending, they go down whatever compaction achieved lately. With nothing
    // compacted in the short window, i.e. nothing running, they stay. The shares only
    // matter for compaction that competes for CPU.
    static float next_shares(const config& cfg, float shares, const compaction::compaction_rates& rates, float max_shares);
};
