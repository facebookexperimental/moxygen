/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include "moxygen/stats/ManagedSubscriptionStats.h"

#include <memory>

namespace moxygen {

namespace lane_manager {
enum class SwitchCancelReason;
}

// Callbacks run on the subscription's executor and must not block or mutate
// the subscription. A holder shared across executors must be thread-safe.
class LaneManagerStatsCallback {
 public:
  virtual ~LaneManagerStatsCallback() = default;

  virtual void onVirtualSubscribe() noexcept = 0;
  virtual void onVirtualStarted() noexcept = 0;
  virtual void onVirtualClosed() noexcept = 0;
  virtual void onStartupFailed() noexcept = 0;
  virtual void onStartupTimeout() noexcept = 0;
  virtual void onDrainStarted() noexcept = 0;
  virtual void onDrainCompleted() noexcept = 0;
  virtual void onDrainTimeout() noexcept = 0;
  virtual void onReplacementWaitStarted() noexcept = 0;
  virtual void onReplacementWaitRecovered() noexcept = 0;
  virtual void onReplacementWaitTimeout() noexcept = 0;
  // One acquisition attempt, including waiting for its catalog subscription.
  virtual void onCatalogFetchAttempt() noexcept = 0;
  virtual void onCatalogFetchError() noexcept = 0;
  virtual void onCatalogFetchRetry() noexcept = 0;
  virtual void onCatalogReady() noexcept = 0;
  virtual void onSwitchPrepared() noexcept = 0;
  virtual void onSwitchCommitted() noexcept = 0;
  virtual void onSwitchCancelled(
      lane_manager::SwitchCancelReason reason) noexcept = 0;

  virtual std::shared_ptr<ManagedSubscriptionStatsCallback>
  getLaneSubscriptionStatsCallback() const {
    return nullptr;
  }
  virtual std::shared_ptr<ManagedSubscriptionStatsCallback>
  getCatalogSubscriptionStatsCallback() const {
    return nullptr;
  }
};

} // namespace moxygen
