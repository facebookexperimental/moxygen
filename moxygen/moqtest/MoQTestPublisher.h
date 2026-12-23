/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <atomic>

#include <folly/CancellationToken.h>
#include <folly/container/F14Map.h>
#include <folly/coro/SharedPromise.h>
#include <folly/futures/HeapTimekeeper.h>
#include "moxygen/Publisher.h"
#include "moxygen/moqtest/Types.h"
#include "moxygen/moqtest/Utils.h"
#include "moxygen/relay/MoQSubscriptionForwarder.h"

namespace moxygen {

class MoQTestFetchHandle : public Publisher::FetchHandle {
 public:
  MoQTestFetchHandle(
      const FetchOk& ok,
      std::shared_ptr<folly::CancellationSource> cancellationSource)
      : Publisher::FetchHandle(ok),
        fetchOk_(ok),
        cancelSource_(std::move(cancellationSource)) {}

  virtual void fetchCancel(
      ResetStreamErrorCode /*code*/ = ResetStreamErrorCode::CANCELLED) override;
  using RequestUpdateResult = folly::Expected<RequestOk, RequestError>;
  virtual folly::coro::movable_task<RequestUpdateResult> requestUpdate(
      RequestUpdate reqUpdate) override;

 private:
  FetchOk fetchOk_;
  std::shared_ptr<folly::CancellationSource> cancelSource_;
};

// Generates moq-test track data for SUBSCRIBE and FETCH. Transport-agnostic:
// it holds no listener and no relay connection, so it can be used by the
// moqtest server, the QMUX server, the client's publisher session, and unit
// tests alike.
class MoQTestPublisher : public Publisher,
                         public std::enable_shared_from_this<MoQTestPublisher> {
 public:
  // What the paced generators handed to their consumers; FETCH is not counted.
  // Readable from any thread.
  struct SendStats {
    std::atomic<uint64_t> objects{0};
    std::atomic<uint64_t> bytes{0};
    // Sends made without sleeping, because the generator was already past the
    // next deadline.
    std::atomic<uint64_t> behind{0};
  };

  // An Object on a Mapping track carries a timestamp only when it misses its
  // paced send time.
  enum class TimestampMode { None, Explicit, Mapping };

  // How a track's Objects are stamped. The pacer's deadlines are the mapped
  // times from `scheduleStart`. A correction then measures only lateness.
  struct TrackTiming {
    std::optional<TrackTimestampInfo> info;
    std::optional<std::chrono::steady_clock::time_point> scheduleStart;
  };

  void setTimestampMode(TimestampMode mode) {
    timestampMode_ = mode;
  }

  void setIncludeTimestampExtension(bool include) {
    timestampMode_ = include ? TimestampMode::Explicit : TimestampMode::None;
  }

  const SendStats& datagramStats() const {
    return datagramStats_;
  }
  const SendStats& subgroupStats() const {
    return subgroupStats_;
  }

  // Cancels in-flight send and fetch coroutines so they stop co_await'ing on
  // the timekeeper, which would otherwise crash if recreated during teardown,
  // and releases any publishTrack that is still paused waiting for the peer to
  // ask for data -- otherwise it would hold the session open forever.
  void cancelAll();

  // Answers with what a SUBSCRIBE_OK for the track would carry, without
  // starting it.  A track that is not being generated has no largest location.
  virtual folly::coro::movable_task<TrackStatusResult> trackStatus(
      TrackStatus trackStatus) override;

  // Subscribing Methods.  Subscribers to the same track share one forwarder
  // and one generator, so a late subscriber joins the track in progress.
  virtual folly::coro::movable_task<SubscribeResult> subscribe(
      SubscribeRequest sub,
      std::shared_ptr<TrackConsumer> callback) override;

  // Emits the track according to the forwarding preference, then publishDone.
  // Shared by the SUBSCRIBE path and by callers that drive a server-initiated
  // PUBLISH.
  folly::coro::movable_task<void> sendTrackData(
      MoQTestParameters params,
      RequestID requestID,
      std::shared_ptr<TrackConsumer> callback,
      TrackTiming timing);

  // Sends PUBLISH for the track on the given session and waits for PUBLISH_OK.
  // The returned task streams the objects once the peer unpauses the track, so
  // a caller that must act after the peer has accepted the PUBLISH -- such as
  // sending the SUBSCRIBE_TRACKS that triggers the unpause -- can do so in
  // between. No prior PUBLISH_NAMESPACE is required. Throws on failure.
  folly::coro::movable_task<folly::coro::movable_task<void>> startPublishTrack(
      const std::shared_ptr<MoQSession>& session,
      FullTrackName ftn,
      MoQTestParameters params,
      RequestID requestID);

  // startPublishTrack for callers with nothing to do in between.
  folly::coro::movable_task<void> publishTrack(
      const std::shared_ptr<MoQSession>& session,
      FullTrackName ftn,
      MoQTestParameters params,
      RequestID requestID);

  folly::coro::movable_task<void> sendOneSubgroupPerGroup(
      MoQTestParameters params,
      std::shared_ptr<TrackConsumer> callback,
      TrackTiming timing);

  folly::coro::movable_task<void> sendOneSubgroupPerObject(
      MoQTestParameters params,
      std::shared_ptr<TrackConsumer> callback,
      TrackTiming timing);

  folly::coro::movable_task<void> sendTwoSubgroupsPerGroup(
      MoQTestParameters params,
      std::shared_ptr<TrackConsumer> callback,
      TrackTiming timing);

  folly::coro::movable_task<void> sendDatagram(
      RequestID requestID,
      MoQTestParameters params,
      std::shared_ptr<TrackConsumer> callback,
      TrackTiming timing);

  // Fetching Methods
  virtual folly::coro::movable_task<FetchResult> fetch(
      Fetch fetch,
      std::shared_ptr<FetchConsumer> fetchCallback) override;

  folly::coro::movable_task<void> onFetch(
      MoQTestParameters params,
      MoQTestFetchWindow window,
      std::shared_ptr<FetchConsumer> callback,
      std::optional<TrackTimestampInfo> timestampInfo);

  // Emits every object the window covers and then ends the fetch.  The
  // subgroup each object lands on follows the track's fetch forwarding
  // preference; see fetchSubgroupID.
  folly::coro::movable_task<void> fetchObjects(
      MoQTestParameters params,
      std::shared_ptr<FetchConsumer> callback,
      MoQTestFetchWindow window,
      std::optional<TrackTimestampInfo> timestampInfo);

 private:
  // One publishTrack, from the PUBLISH until its generator finishes. The
  // publish waits on `unpaused` until the peer turns forwarding on. cancelAll()
  // cancels both the wait and the generator.
  struct PublishedTrack : public MoQSubscriptionForwarder::Callback {
    folly::coro::SharedPromise<void> unpaused;
    folly::CancellationSource cancelSource;

    void onEmpty(MoQSubscriptionForwarder*) override {}

    // forwardChanged can fire more than once as the flag toggles; only the
    // first unpause matters here.
    void forwardChanged(MoQSubscriptionForwarder*, bool forward) override {
      if (forward && !unpaused.isFulfilled()) {
        unpaused.setValue();
      }
    }

    void cancel() {
      cancelSource.requestCancellation();
      if (!unpaused.isFulfilled()) {
        unpaused.setException(
            folly::make_exception_wrapper<folly::OperationCancelled>());
      }
    }
  };

  // Drops the track from tracks_ when its last subscriber leaves or its
  // generator finishes.
  struct TrackCallback : public MoQSubscriptionForwarder::Callback {
    std::weak_ptr<MoQTestPublisher> publisher;
    FullTrackName ftn;

    void onEmpty(MoQSubscriptionForwarder* forwarder) override {
      retire(forwarder);
    }

    void onPublishDone(MoQSubscriptionForwarder* forwarder) override {
      retire(forwarder);
    }

    void fillRequested(
        MoQSubscriptionForwarder* forwarder,
        std::shared_ptr<TrackConsumer> consumer,
        Fetch fetch) override;

   private:
    void retire(MoQSubscriptionForwarder* forwarder) {
      if (auto p = publisher.lock()) {
        p->retireTrack(ftn, forwarder);
      }
    }
  };

  // Second phase of startPublishTrack.
  folly::coro::movable_task<void> streamPublishedTrack(
      std::shared_ptr<PublishedTrack> published,
      std::shared_ptr<MoQSubscriptionForwarder> forwarder,
      MoQTestParameters params,
      RequestID requestID,
      TrackTiming timing);

  // The range a joining FETCH backfills: from the start it names up to where
  // the caller's subscription begins.  Empty when that subscription already
  // covers the track from the start.
  folly::Expected<StandaloneFetch, FetchError> resolveJoiningFetch(
      const Fetch& fetch,
      const JoiningFetch& joining,
      SessionId sessionId);

  // Runs onFetch and drops the fetch's cancellation source from
  // activeFetches_ however it ends.
  folly::coro::movable_task<void> runFetch(
      std::shared_ptr<folly::CancellationSource> cancelSource,
      MoQTestParameters params,
      MoQTestFetchWindow window,
      std::shared_ptr<FetchConsumer> callback,
      std::optional<TrackTimestampInfo> timestampInfo);

  // Sleeps to a deadline, not for a duration: sleeping objectFrequency after
  // each object would make the real period "frequency plus however long the
  // object took".
  class ObjectPacer {
   public:
    ObjectPacer(
        std::chrono::nanoseconds period,
        folly::Timekeeper* timekeeper,
        SendStats* stats,
        TrackTiming timing)
        : period_(period),
          timekeeper_(timekeeper),
          stats_(stats),
          nextObject_(
              timing.scheduleStart.value_or(std::chrono::steady_clock::now())),
          timestampInfo_(std::move(timing.info)) {}

    // Logs how often a mapped track needed a correction.
    ~ObjectPacer();

    void recordSent(uint64_t bytes) {
      stats_->objects.fetch_add(1, std::memory_order_relaxed);
      stats_->bytes.fetch_add(bytes, std::memory_order_relaxed);
    }

    void stampSendTime(
        std::vector<Extension>& extensions,
        AbsoluteLocation location);

    folly::coro::movable_task<void> awaitNextObject();

   private:
    std::chrono::nanoseconds period_;
    folly::Timekeeper* timekeeper_;
    SendStats* stats_;
    std::chrono::steady_clock::time_point nextObject_;
    std::optional<TrackTimestampInfo> timestampInfo_;
    uint64_t stamped_{0};
    uint64_t corrected_{0};
    uint64_t correctionSum_{0};
    uint64_t correctionMax_{0};
  };

  // Starts the clock, so make one immediately before the loop it paces.
  ObjectPacer makePacer(const MoQTestParameters& params, TrackTiming timing);

  // Call it when the track's schedule starts, because it reads the clocks.
  TrackTiming makeTrackTiming(const MoQTestParameters& params) const;

  // True when the test integer extension would reuse OBJECT_TIMESTAMP's type.
  bool collidesWithTimestamp(const MoQTestParameters& params) const;

  // The forwarder every subscriber to `ftn` attaches to.  Deliberately leaves
  // the track alias unset: addSubscriber then gives each subscriber its own
  // request ID as the alias, which is what keeps aliases unique per session.
  std::shared_ptr<MoQSubscriptionForwarder> makeForwarder(
      const FullTrackName& ftn,
      uint64_t version,
      const TrackTiming& timing);

  // Generates the track and retires it from tracks_ however it ends.
  folly::coro::movable_task<void> runTrack(
      FullTrackName ftn,
      std::shared_ptr<MoQSubscriptionForwarder> forwarder,
      MoQTestParameters params,
      RequestID requestID,
      TrackTiming timing);

  // Idempotent, and a no-op if the name now maps to a different forwarder.
  void retireTrack(
      const FullTrackName& ftn,
      const MoQSubscriptionForwarder* forwarder);

  struct TrackState {
    std::shared_ptr<MoQSubscriptionForwarder> forwarder;
    folly::CancellationSource cancelSource;
    TrackTiming timing;
  };

  // One entry per moq-test track being generated.  An entry exists only while
  // its runTrack coroutine is alive, and that coroutine holds the forwarder
  // alive, so retireTrack can release this reference from inside a forwarder
  // callback without destroying the forwarder underneath itself.
  folly::F14FastMap<FullTrackName, TrackState, FullTrackName::hash> tracks_;
  std::vector<std::shared_ptr<PublishedTrack>> publishedTracks_;
  // Cancellation sources for fetches that are still generating objects, so
  // cancelAll() reaches them the way it reaches subscriptions.
  std::vector<std::shared_ptr<folly::CancellationSource>> activeFetches_;
  // Not the global singleton, which can crash if used during teardown, and not
  // a wheel: wheels arm through libevent, whose timeouts are jiffy granular.
  folly::HeapTimekeeper timekeeper_;
  TimestampMode timestampMode_{TimestampMode::None};
  SendStats datagramStats_;
  SendStats subgroupStats_;
};

} // namespace moxygen
