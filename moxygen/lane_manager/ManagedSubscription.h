/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include "moxygen/MoQConsumers.h"
#include "moxygen/Publisher.h"
#include "moxygen/events/MoQExecutor.h"
#include "moxygen/lane_manager/SubscriptionRetryBackoff.h"
#include "moxygen/stats/ManagedSubscriptionStats.h"

#include <folly/CancellationToken.h>
#include <folly/ExceptionWrapper.h>
#include <folly/coro/SharedPromise.h>
#include <folly/coro/Task.h>

#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>

namespace moxygen {
class MoQSession;
}

namespace moxygen::lane_manager {

class ManagedSubscription final
    : public TrackConsumer,
      public std::enable_shared_from_this<ManagedSubscription> {
 public:
  using SubscribeResult = folly::Expected<SubscribeOk, SubscribeError>;

  enum class State { Idle, Pending, Active, RetryWaiting, Ended, Stopped };

  ManagedSubscription(
      std::shared_ptr<Publisher> upstream,
      SubscribeRequest request,
      std::shared_ptr<TrackConsumer> downstreamLaneConsumer,
      MoQExecutor& executor,
      std::shared_ptr<ManagedSubscriptionStatsCallback> stats = nullptr);
  ~ManagedSubscription() override;

  ManagedSubscription(const ManagedSubscription&) = delete;
  ManagedSubscription& operator=(const ManagedSubscription&) = delete;
  ManagedSubscription(ManagedSubscription&&) = delete;
  ManagedSubscription& operator=(ManagedSubscription&&) = delete;

  folly::coro::movable_task<SubscribeResult> subscribe();
  folly::coro::movable_task<Publisher::FetchResult> subscribeWithJoiningFetch(
      RequestID downstreamRequestID,
      std::shared_ptr<FetchConsumer> consumer,
      FetchType fetchType);
  folly::coro::movable_task<Publisher::FetchResult> subscribeWithJoiningFetch(
      Fetch fetch,
      std::shared_ptr<FetchConsumer> consumer);
  void unsubscribe();
  // An active subscription keeps flowing when retries are disabled. Ended
  // and stopped subscriptions cannot be re-enabled.
  void setRetryEnabled(bool enabled);
  // With draining enabled, the caller must unsubscribe after accepted
  // subgroups finish.
  void setDrainOnTrackEnd(bool enabled);
  void setReadyCallback(std::function<void()> callback);

  State state() const {
    return state_;
  }

  bool ready() const {
    return state_ == State::Active;
  }

  bool ended() const {
    return state_ == State::Ended;
  }

  std::optional<SubscribeError> terminalError() const {
    if (state_ != State::Ended) {
      return std::nullopt;
    }
    return lastError_;
  }

  bool trackEnded() const {
    return trackEnded_;
  }

  folly::Expected<folly::Unit, MoQPublishError> setTrackAlias(
      TrackAlias alias) override;
  folly::Expected<std::shared_ptr<SubgroupConsumer>, MoQPublishError>
  beginSubgroup(
      uint64_t groupID,
      uint64_t subgroupID,
      Priority priority,
      BeginSubgroupOptions options = {}) override;
  folly::Expected<folly::SemiFuture<folly::Unit>, MoQPublishError>
  awaitStreamCredit() override;
  folly::Expected<folly::Unit, MoQPublishError> objectStream(
      const ObjectHeader& header,
      Payload payload,
      bool lastInGroup = false) override;
  folly::Expected<folly::Unit, MoQPublishError> datagram(
      const ObjectHeader& header,
      Payload payload,
      bool lastInGroup = false) override;
  folly::Expected<folly::Unit, MoQPublishError> publishDone(
      PublishDone pubDone) override;
  void setDeliveryCallback(std::shared_ptr<DeliveryCallback> callback) override;

 private:
  void setState(State state);
  void startAttempts(std::chrono::milliseconds delay);
  std::chrono::milliseconds nextRetryDelay(
      std::optional<std::chrono::milliseconds> retryInterval = std::nullopt);
  folly::coro::movable_task<std::optional<GroupOrder>> waitUntilFetchable();
  folly::coro::movable_task<Publisher::FetchResult> fetchWhenReady(
      Fetch fetch,
      std::shared_ptr<FetchConsumer> consumer,
      bool useSubscriptionGroupOrder);
  folly::coro::movable_task<Publisher::FetchResult> issueJoiningFetch(
      Fetch fetch,
      std::shared_ptr<FetchConsumer> consumer);
  static folly::coro::movable_task<void> runAttempts(
      std::shared_ptr<ManagedSubscription> self,
      std::chrono::milliseconds delay);

  std::shared_ptr<Publisher> upstream_;
  SubscribeRequest requestTemplate_;
  std::shared_ptr<TrackConsumer> downstreamLaneConsumer_;
  std::function<void()> readyCallback_;
  MoQExecutor& executor_;
  std::shared_ptr<ManagedSubscriptionStatsCallback> stats_;
  std::weak_ptr<MoQSession> requestSession_;
  std::shared_ptr<Publisher::SubscriptionHandle> subscription_;
  std::shared_ptr<folly::coro::SharedPromise<void>> stateChanged_;
  std::shared_ptr<folly::coro::SharedPromise<bool>> attemptRegistered_;
  folly::CancellationSource stopSource_;
  std::optional<SubscribeError> lastError_;
  folly::exception_wrapper attemptException_;
  detail::SubscriptionRetryBackoff retryBackoff_;
  State state_{State::Idle};
  uint64_t attemptNumber_{0};
  bool attemptInFlight_{false};
  bool wasActive_{false};
  bool retryEnabled_{true};
  bool trackEnded_{false};
  bool drainOnTrackEnd_{false};
};

} // namespace moxygen::lane_manager
