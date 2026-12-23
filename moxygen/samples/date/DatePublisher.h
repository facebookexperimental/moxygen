/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <folly/CancellationToken.h>
#include <folly/coro/Task.h>
#include <moxygen/FillFetch.h>
#include <moxygen/relay/MoQSubscriptionForwarder.h>
#include <chrono>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <utility>

namespace moxygen {

class MoQRelayClient;

// DatePublisher - Publisher logic with no server dependencies
class DatePublisher : public Publisher,
                      public std::enable_shared_from_this<DatePublisher> {
 public:
  enum class Mode { STREAM_PER_GROUP, STREAM_PER_OBJECT, DATAGRAM };

  explicit DatePublisher(
      Mode mode,
      std::string ns = "moq-date",
      std::function<std::chrono::system_clock::time_point()> clock =
          [] { return std::chrono::system_clock::now(); },
      std::chrono::milliseconds interval = std::chrono::seconds(1));

  folly::coro::movable_task<PublishRequest> callPublish(
      MoQRelayClient* relayClient,
      TrackNamespace ns,
      uint64_t requestId,
      std::shared_ptr<MoQExecutor> executor);

  void removeSubscriber(
      SessionId sessionId,
      std::optional<PublishDone> pubDone,
      const std::string& reason);

  std::pair<uint64_t, uint64_t> now();

  AbsoluteLocation nowLocation();

  folly::coro::movable_task<TrackStatusResult> trackStatus(
      TrackStatus trackStatus) override;

  folly::coro::movable_task<SubscribeResult> subscribe(
      SubscribeRequest subReq,
      std::shared_ptr<TrackConsumer> consumer) override;

  class FetchHandle : public Publisher::FetchHandle {
   public:
    explicit FetchHandle(FetchOk ok) : Publisher::FetchHandle(std::move(ok)) {}
    void fetchCancel(
        ResetStreamErrorCode /*code*/ =
            ResetStreamErrorCode::CANCELLED) override {
      cancelSource.requestCancellation();
    }
    folly::coro::movable_task<RequestUpdateResult> requestUpdate(
        RequestUpdate reqUpdate) override {
      co_return folly::makeUnexpected(
          RequestError{
              reqUpdate.requestID,
              RequestErrorCode::NOT_SUPPORTED,
              "Request update not implemented"});
    }
    folly::CancellationSource cancelSource;
  };

  folly::coro::movable_task<FetchResult> fetch(
      Fetch fetch,
      std::shared_ptr<FetchConsumer> consumer) override;

  void goaway(Goaway goaway) override;

  Payload minutePayload(uint64_t group);

  Payload secondPayload(uint64_t object);

  folly::coro::movable_task<void> catchup(
      std::shared_ptr<FetchConsumer> fetchPub,
      SubscribeRange range);

  // Called each interval from the clock loop running on the main evb.
  // Fires publishOnce on publisherEvb_ and returns immediately.
  void tick();

  // Runs on publisherEvb_. Publishes every tick since the last one to all
  // subscribers.
  folly::coro::movable_task<void> publishOnce();

  // Publishes ticks first through last of group, in order.
  void publishTicks(uint64_t group, uint64_t first, uint64_t last);

  std::shared_ptr<SubgroupConsumer> publishDate(
      std::shared_ptr<SubgroupConsumer> subgroupPublisher,
      uint64_t group,
      uint64_t second);

  void publishDate(uint64_t group, uint64_t second);

  void publishDategram(uint64_t group, uint64_t second);

 private:
  FullTrackName dateTrackName() const {
    return FullTrackName({TrackNamespace({ns_}), "date"});
  }

  // The first tick that goes out is the one after largest.
  void startPublishing(folly::Executor* executor, AbsoluteLocation largest);

  // Serves fills from this publisher's own fetch(). The publisher owns the
  // forwarder that owns this callback, so the pointer outlives it.
  struct FillCallback : public MoQSubscriptionForwarder::Callback {
    DatePublisher* publisher{nullptr};

    void onEmpty(MoQSubscriptionForwarder*) override {}

    void fillRequested(
        MoQSubscriptionForwarder* /*forwarder*/,
        std::shared_ptr<TrackConsumer> consumer,
        Fetch fetch) override {
      serveFillFromFetch(
          publisher->publisherEvb_,
          publisher->shared_from_this(),
          std::move(consumer),
          std::move(fetch));
    }
  };

  Mode mode_{Mode::STREAM_PER_GROUP};
  std::string ns_;
  MoQSubscriptionForwarder forwarder_;
  folly::Executor* publisherEvb_{nullptr};
  std::shared_ptr<SubgroupConsumer> subgroupPub_;
  uint64_t currentMinute_{0};
  std::optional<uint64_t> lastSecond_;
  std::chrono::milliseconds interval_;
  uint64_t ticksPerMinute_;
  // The wall clock that now() reads.
  std::function<std::chrono::system_clock::time_point()> clock_;
};

} // namespace moxygen
