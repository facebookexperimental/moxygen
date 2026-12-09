/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "moxygen/lane_manager/SwitchExecutor.h"

#include <algorithm>
#include <stdexcept>

namespace moxygen::lane_manager {

namespace {

std::string_view family(std::string_view codec) {
  return codec.substr(0, 4);
}

} // namespace

SwitchExecutor::SwitchExecutor(
    std::string liveLane,
    std::chrono::milliseconds defaultMaxWait,
    bool hardSwitching)
    : live_(std::move(liveLane)),
      defaultMaxWait_(defaultMaxWait),
      hardSwitching_(hardSwitching) {
  if (defaultMaxWait_.count() < 0) {
    throw std::invalid_argument("negative default switch wait");
  }
}

std::optional<Clock::time_point> SwitchExecutor::deadline() const {
  if (pending_ && pending_->held) {
    return pending_->deadline;
  }
  return std::nullopt;
}

bool SwitchExecutor::canSwitch(
    const SwitchingSet& set,
    std::string_view targetLane) const {
  const auto* live = set.find(live_);
  const auto* target = set.find(targetLane);
  return live && target && target != live &&
      family(target->codec) == family(live->codec);
}

bool SwitchExecutor::plan(
    const SwitchingSet& set,
    const SwitchPlan& plan,
    uint64_t group) {
  if (pending_ || !canSwitch(set, plan.targetLane) ||
      (plan.maxWait && plan.maxWait->count() < 0)) {
    return false;
  }
  const auto after = std::max(group, lastSent_.value_or(group));
  pending_ = Pending{plan, after, std::nullopt, Clock::time_point{}};
  return true;
}

SwitchExecutor::Action SwitchExecutor::onGroup(
    std::string_view lane,
    uint64_t group,
    Clock::time_point now,
    bool groupAvailable) {
  onDeadline(now);
  if ((lastSent_ && group < *lastSent_) || (lane == live_ && !groupAvailable)) {
    return Action::Drop;
  }
  if (!pending_ || group <= pending_->after) {
    return lane == live_ ? forward(group) : Action::Drop;
  }
  auto& pending = *pending_;
  if (hardSwitching_) {
    return lane == pending.plan.targetLane && groupAvailable
        ? commit(lane, group, now)
        : Action::Drop;
  }
  if (lane == live_) {
    if (pending.held == group) {
      return Action::Hold;
    }
    if (pending.held) {
      expire(now, SwitchOutcome::CancelReason::SourceGroupChanged);
      return forward(group);
    }
    pending.held = group;
    const auto wait = pending.plan.maxWait.value_or(defaultMaxWait_);
    if (wait.count() == 0) {
      expire(now);
      return forward(group);
    }
    pending.deadline = now + wait;
    return Action::Hold;
  }
  if (lane != pending.plan.targetLane ||
      (pending.held && *pending.held > group)) {
    return Action::Drop;
  }
  if (!groupAvailable || (pending.held && *pending.held < group)) {
    expire(
        now,
        !groupAvailable ? SwitchOutcome::CancelReason::IncompleteGroup
                        : SwitchOutcome::CancelReason::TargetAhead);
    return onGroup(lane, group, now, groupAvailable);
  }
  return commit(lane, group, now);
}

SwitchExecutor::Action SwitchExecutor::commit(
    std::string_view lane,
    uint64_t group,
    Clock::time_point now) {
  outcomes_.push_back(
      SwitchOutcome{
          SwitchOutcome::Kind::Committed,
          live_,
          std::string(lane),
          group,
          now});
  live_ = std::string(lane);
  pending_.reset();
  return forward(group);
}

SwitchExecutor::Action SwitchExecutor::forward(uint64_t group) {
  lastSent_ = std::max(group, lastSent_.value_or(group));
  return Action::Forward;
}

void SwitchExecutor::onDeadline(Clock::time_point now) {
  if (pending_ && pending_->held && now >= pending_->deadline) {
    expire(now);
  }
}

std::optional<SwitchOutcome> SwitchExecutor::pendingCancellation(
    Clock::time_point now) const {
  if (!pending_) {
    return std::nullopt;
  }
  return SwitchOutcome{
      SwitchOutcome::Kind::Cancelled,
      live_,
      pending_->plan.targetLane,
      pending_->held.value_or(pending_->after),
      now,
      SwitchOutcome::CancelReason::ExplicitCancel};
}

void SwitchExecutor::cancel(
    Clock::time_point now,
    SwitchOutcome::CancelReason reason) {
  auto outcome = pendingCancellation(now);
  if (!outcome) {
    return;
  }
  if (pending_->held) {
    forward(*pending_->held);
  }
  outcome->cancelReason = reason;
  outcomes_.push_back(std::move(*outcome));
  pending_.reset();
}

void SwitchExecutor::onLaneUnavailable(
    std::string_view lane,
    Clock::time_point now) {
  if (pending_ && pending_->plan.targetLane == lane) {
    cancel(now, SwitchOutcome::CancelReason::TargetUnavailable);
  }
}

void SwitchExecutor::onLaneEnded(std::string_view lane, Clock::time_point now) {
  if (pending_ && pending_->plan.targetLane == lane) {
    cancel(now, SwitchOutcome::CancelReason::TargetEnded);
  }
}

std::vector<SwitchOutcome> SwitchExecutor::takeOutcomes() {
  return std::exchange(outcomes_, {});
}

void SwitchExecutor::expire(
    Clock::time_point now,
    SwitchOutcome::CancelReason reason) {
  cancel(now, reason);
}

} // namespace moxygen::lane_manager
