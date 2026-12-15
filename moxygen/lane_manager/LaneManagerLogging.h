/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include "moxygen/MoQTypes.h"
#include "moxygen/lane_manager/SwitchingPolicy.h"

#include <chrono>
#include <cstdint>
#include <optional>

namespace moxygen::lane_manager {

// The initial SUBSCRIBE succeeded; this does not imply media delivery.
struct StartupObservation {
  RequestID requestID;
  const FullTrackName& track;
  const LaneInfo& lane;
  bool hardSwitching{false};
};

struct SwitchObservation {
  RequestID requestID;
  const FullTrackName& track;
  const SwitchOutcome& outcome;
  bool hardSwitching{false};
  std::optional<std::chrono::milliseconds> effectiveMaxWait{};
  // Execution metadata at Prepared; absent for other outcomes.
  std::optional<uint64_t> fromLaneBitrateBps{};
  std::optional<uint64_t> targetLaneBitrateBps{};
  std::optional<uint64_t> hardSwitchSkippedGroups{};
  std::optional<uint64_t> hardSwitchLaggingGroups{};
  std::optional<std::chrono::milliseconds> hardSwitchWait{};
};

} // namespace moxygen::lane_manager
