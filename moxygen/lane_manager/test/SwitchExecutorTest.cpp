/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "moxygen/lane_manager/SwitchExecutor.h"

#include <folly/portability/GTest.h>

#include <stdexcept>

namespace moxygen::lane_manager { namespace {

using namespace std::chrono_literals;
using Action = SwitchExecutor::Action;
using Kind = SwitchOutcome::Kind;
using CancelReason = SwitchOutcome::CancelReason;
using Outcomes = std::vector<std::pair<Kind, uint64_t>>;

const Clock::time_point kNow{};

LaneInfo lane(std::string name, std::string codec) {
  LaneInfo info;
  info.trackName = std::move(name);
  info.codec = std::move(codec);
  return info;
}

const SwitchingSet kSet{
    .id = 0,
    .lanes =
        {lane("low", "avc1.4d401f"),
         lane("high", "avc1.640028"),
         lane("hevc", "hvc1.1.6.L93.B0")},
    .audioAllowanceBps = std::nullopt};

SwitchPlan to(
    std::string lane,
    std::optional<std::chrono::milliseconds> maxWait = std::nullopt) {
  SwitchPlan plan;
  plan.targetLane = std::move(lane);
  plan.maxWait = maxWait;
  return plan;
}

Outcomes outcomes(
    SwitchExecutor& executor,
    std::optional<CancelReason> reason = std::nullopt) {
  Outcomes result;
  for (const auto& outcome : executor.takeOutcomes()) {
    result.emplace_back(outcome.kind, outcome.group);
    if (reason) {
      EXPECT_EQ(outcome.cancelReason, *reason);
    }
  }
  return result;
}

TEST(SwitchExecutorTest, CommitsWhenTheTargetGroupComesFirst) {
  SwitchExecutor executor("low", 100ms);
  ASSERT_TRUE(executor.plan(kSet, to("high"), 10));

  EXPECT_EQ(executor.onGroup("high", 10, kNow), Action::Drop);
  // Group IDs need not be consecutive.
  EXPECT_EQ(executor.onGroup("high", 13, kNow), Action::Forward);
  EXPECT_EQ(executor.onGroup("low", 13, kNow), Action::Drop);
  EXPECT_EQ(executor.liveLane(), "high");
  EXPECT_EQ(outcomes(executor), (Outcomes{{Kind::Committed, 13}}));
}

TEST(SwitchExecutorTest, HoldsTheLiveGroupUntilTheTargetArrives) {
  SwitchExecutor executor("low", 100ms);
  ASSERT_TRUE(executor.plan(kSet, to("high"), 10));

  EXPECT_EQ(executor.onGroup("low", 11, kNow), Action::Hold);
  EXPECT_EQ(executor.deadline(), kNow + 100ms);
  EXPECT_EQ(executor.onGroup("high", 11, kNow + 30ms), Action::Forward);
  EXPECT_EQ(executor.deadline(), std::nullopt);
  EXPECT_EQ(outcomes(executor), (Outcomes{{Kind::Committed, 11}}));
}

TEST(SwitchExecutorTest, CancelsWhenTheWaitRunsOut) {
  SwitchExecutor executor("low", 100ms);
  ASSERT_TRUE(executor.plan(kSet, to("high", 50ms), 10));
  EXPECT_EQ(executor.onGroup("low", 11, kNow), Action::Hold);

  executor.onDeadline(kNow + 50ms);
  EXPECT_EQ(
      outcomes(executor, CancelReason::Deadline),
      (Outcomes{{Kind::Cancelled, 11}}));
  EXPECT_EQ(executor.onGroup("low", 11, kNow + 50ms), Action::Forward);
  EXPECT_EQ(executor.onGroup("high", 11, kNow + 60ms), Action::Drop);
  EXPECT_EQ(executor.liveLane(), "low");
}

TEST(SwitchExecutorTest, TimeoutRequiresAFreshPlan) {
  SwitchExecutor executor("low", 100ms);
  ASSERT_TRUE(executor.plan(kSet, to("high", 50ms), 10));
  EXPECT_EQ(executor.onGroup("low", 11, kNow), Action::Hold);

  executor.onDeadline(kNow + 50ms);
  EXPECT_FALSE(executor.pending());
  EXPECT_EQ(executor.onGroup("low", 11, kNow + 50ms), Action::Forward);
  EXPECT_EQ(executor.onGroup("high", 12, kNow + 60ms), Action::Drop);
  ASSERT_TRUE(executor.plan(kSet, to("high"), 11));
  EXPECT_EQ(executor.onGroup("high", 13, kNow + 70ms), Action::Forward);
  EXPECT_EQ(
      outcomes(executor),
      (Outcomes{{Kind::Cancelled, 11}, {Kind::Committed, 13}}));
}

TEST(SwitchExecutorTest, ZeroWaitNeverHolds) {
  SwitchExecutor executor("low", 100ms);
  ASSERT_TRUE(executor.plan(kSet, to("high", 0ms), 10));

  EXPECT_EQ(executor.onGroup("low", 11, kNow), Action::Forward);
  EXPECT_EQ(
      outcomes(executor, CancelReason::Deadline),
      (Outcomes{{Kind::Cancelled, 11}}));
}

TEST(SwitchExecutorTest, HardSwitchWaitsBeyondTheFixedCutoffWithoutADeadline) {
  SwitchExecutor executor("low", 100ms, true);
  ASSERT_EQ(executor.onGroup("low", 41, kNow), Action::Forward);
  ASSERT_TRUE(executor.plan(kSet, to("high", 0ms), 41));

  EXPECT_EQ(executor.onGroup("low", 42, kNow), Action::Drop);
  EXPECT_EQ(executor.onGroup("low", 43, kNow), Action::Drop);
  EXPECT_EQ(executor.onGroup("high", 40, kNow), Action::Drop);
  EXPECT_EQ(executor.onGroup("high", 41, kNow), Action::Drop);
  executor.onDeadline(kNow + 1h);
  EXPECT_TRUE(executor.pending());
  EXPECT_EQ(executor.deadline(), std::nullopt);
  EXPECT_TRUE(outcomes(executor).empty());

  EXPECT_EQ(executor.onGroup("high", 42, kNow + 1h), Action::Forward);
  EXPECT_EQ(outcomes(executor), (Outcomes{{Kind::Committed, 42}}));
}

TEST(SwitchExecutorTest, HardSwitchSkipsAnIncompleteTargetGroupAndSourceGap) {
  SwitchExecutor executor("low", 100ms, true);
  ASSERT_EQ(executor.onGroup("low", 41, kNow), Action::Forward);
  ASSERT_TRUE(executor.plan(kSet, to("high"), 41));

  EXPECT_EQ(executor.onGroup("low", 42, kNow), Action::Drop);
  EXPECT_EQ(executor.onGroup("high", 44, kNow, false), Action::Drop);
  EXPECT_TRUE(executor.pending());
  EXPECT_EQ(executor.onGroup("high", 45, kNow), Action::Forward);
  EXPECT_EQ(executor.onGroup("low", 43, kNow), Action::Drop);
  EXPECT_EQ(executor.onGroup("low", 46, kNow), Action::Drop);

  ASSERT_TRUE(executor.plan(kSet, to("low"), 41));
  EXPECT_EQ(executor.onGroup("low", 45, kNow), Action::Drop);
  EXPECT_EQ(executor.onGroup("low", 47, kNow), Action::Forward);
  EXPECT_EQ(
      outcomes(executor),
      (Outcomes{{Kind::Committed, 45}, {Kind::Committed, 47}}));
}

TEST(
    SwitchExecutorTest,
    HardSwitchStillCancelsWhenTheTargetBecomesUnavailable) {
  for (const bool ended : {false, true}) {
    SCOPED_TRACE(ended);
    SwitchExecutor executor("low", 100ms, true);
    ASSERT_TRUE(executor.plan(kSet, to("high"), 41));
    EXPECT_EQ(executor.onGroup("low", 42, kNow), Action::Drop);
    if (ended) {
      executor.onLaneEnded("high", kNow);
    } else {
      executor.onLaneUnavailable("high", kNow);
    }
    EXPECT_FALSE(executor.pending());
    EXPECT_EQ(
        outcomes(
            executor,
            ended ? CancelReason::TargetEnded
                  : CancelReason::TargetUnavailable),
        (Outcomes{{Kind::Cancelled, 41}}));
    EXPECT_EQ(executor.onGroup("low", 43, kNow), Action::Forward);
    EXPECT_EQ(executor.onGroup("high", 44, kNow), Action::Drop);
  }
}

TEST(SwitchExecutorTest, RejectsPlansItCannotApply) {
  SwitchExecutor executor("low", 100ms);

  EXPECT_FALSE(executor.plan(kSet, to("low"), 10));
  EXPECT_FALSE(executor.plan(kSet, to("hevc"), 10));
  EXPECT_FALSE(executor.plan(kSet, to("gone"), 10));
  EXPECT_TRUE(executor.plan(kSet, to("high"), 10));
}

TEST(SwitchExecutorTest, CompatibilityIsIndependentOfThePendingPlan) {
  SwitchExecutor executor("low", 100ms);
  EXPECT_TRUE(executor.canSwitch(kSet, "high"));
  EXPECT_FALSE(executor.canSwitch(kSet, "low"));
  EXPECT_FALSE(executor.canSwitch(kSet, "hevc"));
  EXPECT_FALSE(executor.canSwitch(kSet, "gone"));
  const SwitchExecutor missing("gone", 100ms);
  EXPECT_FALSE(missing.canSwitch(kSet, "high"));

  const auto plan = to("high", 50ms);
  ASSERT_TRUE(executor.plan(kSet, plan, 10));
  EXPECT_TRUE(executor.canSwitch(kSet, "high"));
  EXPECT_FALSE(executor.plan(kSet, plan, 10));
}

TEST(SwitchExecutorTest, RejectsANegativeDefaultWait) {
  EXPECT_THROW(SwitchExecutor("low", -1ms), std::invalid_argument);
}

TEST(SwitchExecutorTest, ExpiresByTimeWhenTheTargetComesLate) {
  SwitchExecutor executor("low", 100ms);
  ASSERT_TRUE(executor.plan(kSet, to("high", 50ms), 10));
  EXPECT_EQ(executor.onGroup("low", 11, kNow), Action::Hold);

  // The hold timer has not run yet.
  EXPECT_EQ(executor.onGroup("high", 11, kNow + 60ms), Action::Drop);
  EXPECT_EQ(executor.liveLane(), "low");
  EXPECT_EQ(outcomes(executor), (Outcomes{{Kind::Cancelled, 11}}));
}

TEST(SwitchExecutorTest, DropsAGroupOlderThanOneAlreadySent) {
  SwitchExecutor executor("low", 100ms);
  ASSERT_TRUE(executor.plan(kSet, to("high", 50ms), 10));
  EXPECT_EQ(executor.onGroup("low", 11, kNow), Action::Hold);
  executor.onDeadline(kNow + 50ms);
  ASSERT_TRUE(executor.plan(kSet, to("high"), 11));
  EXPECT_EQ(executor.onGroup("high", 12, kNow + 60ms), Action::Forward);

  // Group 11 went out from "low"; a late "high" 11 must not reopen it.
  EXPECT_EQ(executor.onGroup("high", 11, kNow + 70ms), Action::Drop);
  EXPECT_EQ(executor.onGroup("high", 12, kNow + 70ms), Action::Forward);
}

TEST(SwitchExecutorTest, StaleReversePlanCannotReopenTheCommittedGroup) {
  SwitchExecutor executor("low", 100ms);
  ASSERT_TRUE(executor.plan(kSet, to("high"), 10));
  EXPECT_EQ(executor.onGroup("high", 13, kNow), Action::Forward);
  ASSERT_TRUE(executor.plan(kSet, to("low"), 10));

  EXPECT_EQ(executor.onGroup("low", 12, kNow), Action::Drop);
  EXPECT_EQ(executor.onGroup("low", 13, kNow), Action::Drop);
  EXPECT_EQ(executor.onGroup("high", 13, kNow), Action::Forward);
  EXPECT_EQ(executor.onGroup("low", 14, kNow), Action::Forward);
  EXPECT_EQ(executor.onGroup("high", 14, kNow), Action::Drop);
  EXPECT_EQ(
      outcomes(executor),
      (Outcomes{{Kind::Committed, 13}, {Kind::Committed, 14}}));
}

TEST(SwitchExecutorTest, CancelSendsTheHeldGroup) {
  SwitchExecutor executor("low", 100ms);
  ASSERT_TRUE(executor.plan(kSet, to("high"), 10));
  EXPECT_EQ(executor.onGroup("low", 11, kNow), Action::Hold);

  executor.cancel(kNow + 10ms);
  EXPECT_FALSE(executor.pending());
  EXPECT_EQ(executor.deadline(), std::nullopt);
  EXPECT_EQ(outcomes(executor), (Outcomes{{Kind::Cancelled, 11}}));
  EXPECT_EQ(executor.onGroup("low", 11, kNow + 10ms), Action::Forward);
  EXPECT_EQ(executor.onGroup("high", 11, kNow + 20ms), Action::Drop);
}

TEST(SwitchExecutorTest, CancelBeforeTheNextGroupReportsThePlannedGroup) {
  SwitchExecutor executor("low", 100ms);
  ASSERT_TRUE(executor.plan(kSet, to("high"), 10));

  const auto pending = executor.pendingCancellation(kNow);
  ASSERT_TRUE(pending);
  EXPECT_EQ(pending->targetLane, "high");
  EXPECT_EQ(pending->group, 10);
  EXPECT_TRUE(executor.pending());
  EXPECT_TRUE(executor.takeOutcomes().empty());
  executor.cancel(kNow);
  EXPECT_EQ(
      outcomes(executor, CancelReason::ExplicitCancel),
      (Outcomes{{Kind::Cancelled, 10}}));
  EXPECT_EQ(executor.onGroup("high", 11, kNow), Action::Drop);
}

TEST(SwitchExecutorTest, AnEndedTargetDropsThePlan) {
  SwitchExecutor executor("low", 100ms);
  ASSERT_TRUE(executor.plan(kSet, to("high"), 10));

  executor.onLaneEnded("hevc", kNow);
  EXPECT_TRUE(executor.pending());
  executor.onLaneEnded("high", kNow);
  EXPECT_FALSE(executor.pending());
  EXPECT_EQ(
      outcomes(executor, CancelReason::TargetEnded),
      (Outcomes{{Kind::Cancelled, 10}}));
}

TEST(SwitchExecutorTest, CancellationReasonsDescribeTheTrigger) {
  for (const auto reason :
       {CancelReason::SourceGroupChanged,
        CancelReason::TargetAhead,
        CancelReason::IncompleteGroup,
        CancelReason::TargetUnavailable}) {
    SCOPED_TRACE(static_cast<int>(reason));
    SwitchExecutor executor("low", 100ms);
    ASSERT_TRUE(executor.plan(kSet, to("high"), 10));
    EXPECT_EQ(executor.onGroup("low", 11, kNow), Action::Hold);
    switch (reason) {
      case CancelReason::SourceGroupChanged:
        EXPECT_EQ(executor.onGroup("low", 12, kNow), Action::Forward);
        break;
      case CancelReason::TargetAhead:
        EXPECT_EQ(executor.onGroup("high", 12, kNow), Action::Drop);
        break;
      case CancelReason::IncompleteGroup:
        EXPECT_EQ(executor.onGroup("high", 11, kNow, false), Action::Drop);
        break;
      case CancelReason::TargetUnavailable:
        executor.onLaneUnavailable("high", kNow);
        break;
      case CancelReason::None:
      case CancelReason::Deadline:
      case CancelReason::TargetEnded:
      case CancelReason::ExplicitCancel:
        FAIL() << "unexpected test case";
    }
    EXPECT_FALSE(executor.pending());
    EXPECT_EQ(outcomes(executor, reason), (Outcomes{{Kind::Cancelled, 11}}));
    executor.cancel(kNow);
    EXPECT_TRUE(executor.takeOutcomes().empty());
  }
}

}} // namespace moxygen::lane_manager
