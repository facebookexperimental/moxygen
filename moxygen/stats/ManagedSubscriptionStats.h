/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

namespace moxygen {

// Callbacks run on the subscription's executor and must not block or mutate
// the subscription. An implementation shared across executors must be
// thread-safe.
class ManagedSubscriptionStatsCallback {
 public:
  virtual ~ManagedSubscriptionStatsCallback() = default;

  virtual void onSubscribeAttempt() noexcept = 0;
  virtual void onRetryScheduled() noexcept = 0;
  virtual void onRetryAttempt() noexcept = 0;

  // Entering and leaving the Active state, with one End for each Begin.
  virtual void onSubscriptionBegin() noexcept = 0;
  virtual void onSubscriptionEnd() noexcept = 0;

  // A successful attempt after a retry, including initial acquisition retries.
  virtual void onSubscriptionRecovered() noexcept = 0;
  virtual void onTrackEnded() noexcept = 0;
  virtual void onTerminalError() noexcept = 0;

  // A local stop; excludes cleanup after a terminal end or error.
  virtual void onSubscriptionStopped() noexcept = 0;
};

} // namespace moxygen
