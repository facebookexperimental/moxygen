/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "moxygen/proxy/MoQProxyTrack.h"

#include <fmt/core.h>
#include <folly/ScopeGuard.h>
#include <folly/coro/CurrentExecutor.h>
#include <folly/coro/Invoke.h>
#include <folly/coro/Result.h>
#include <folly/coro/Sleep.h>
#include <folly/coro/WithCancellation.h>
#include <folly/io/async/Request.h>
#include <folly/logging/xlog.h>
#include <algorithm>
#include <map>
#include <set>
#include <type_traits>
#include <utility>

#include "moxygen/MoQLocation.h"
#include "moxygen/MoQSession.h"
#include "moxygen/events/MoQExecutor.h"
#include "moxygen/proxy/MoQFetchCacheWriter.h"
#include "moxygen/proxy/MoQProxyFetchConsumer.h"
#include "moxygen/relay/MoQSubscriptionForwarder.h"

namespace moxygen {

MoQProxySwitchStats::MoQProxySwitchStats(
    std::shared_ptr<MoQProxyStatsCallback> statsCallback)
    : statsCallback_(std::move(statsCallback)) {}

void MoQProxySwitchStats::recordUpstreamGoaway() {
  ++counters_.upstreamGoaways;
  if (statsCallback_) {
    statsCallback_->onUpstreamGoaway();
  }
}

void MoQProxySwitchStats::recordSessionGoaway() {
  ++counters_.sessionGoaways;
  if (statsCallback_) {
    statsCallback_->onUpstreamSessionGoaway();
  }
}

void MoQProxySwitchStats::recordRequestStreamGoaway() {
  ++counters_.requestStreamGoaways;
  if (statsCallback_) {
    statsCallback_->onUpstreamRequestStreamGoaway();
  }
}

void MoQProxySwitchStats::recordUpstreamLost() {
  ++counters_.upstreamsLost;
  if (statsCallback_) {
    statsCallback_->onUpstreamLost();
  }
}

void MoQProxySwitchStats::recordLostSwitchStarted() {
  ++counters_.lostSwitches.started;
  if (statsCallback_) {
    statsCallback_->onLostSwitchStarted();
  }
}

void MoQProxySwitchStats::recordLostSwitchCompleted(
    std::chrono::milliseconds duration) {
  ++counters_.lostSwitches.completed;
  counters_.lostSwitches.duration += duration;
  if (statsCallback_) {
    statsCallback_->onLostSwitchCompleted(duration.count());
  }
}

void MoQProxySwitchStats::recordLostSwitchFailed() {
  ++counters_.lostSwitches.failed;
  if (statsCallback_) {
    statsCallback_->onLostSwitchFailed();
  }
}

void MoQProxySwitchStats::recordLostSwitchStopped() {
  ++counters_.lostSwitches.stopped;
  if (statsCallback_) {
    statsCallback_->onLostSwitchStopped();
  }
}

void MoQProxySwitchStats::recordGracefulSwitchStarted() {
  ++counters_.gracefulSwitches.started;
  if (statsCallback_) {
    statsCallback_->onGracefulSwitchStarted();
  }
}

void MoQProxySwitchStats::recordGracefulSwitchCompleted(
    std::chrono::milliseconds duration) {
  ++counters_.gracefulSwitches.completed;
  counters_.gracefulSwitches.duration += duration;
  if (statsCallback_) {
    statsCallback_->onGracefulSwitchCompleted(duration.count());
  }
}

void MoQProxySwitchStats::recordGracefulSwitchFailed() {
  ++counters_.gracefulSwitches.failed;
  if (statsCallback_) {
    statsCallback_->onGracefulSwitchFailed();
  }
}

void MoQProxySwitchStats::recordGracefulSwitchStopped() {
  ++counters_.gracefulSwitches.stopped;
  if (statsCallback_) {
    statsCallback_->onGracefulSwitchStopped();
  }
}

void MoQProxySwitchStats::recordHandoffBehind() {
  ++counters_.handoffs.behind;
  if (statsCallback_) {
    statsCallback_->onHandoffBehind();
  }
}

void MoQProxySwitchStats::recordHandoffEqual() {
  ++counters_.handoffs.equal;
  if (statsCallback_) {
    statsCallback_->onHandoffEqual();
  }
}

void MoQProxySwitchStats::recordHandoffAhead() {
  ++counters_.handoffs.ahead;
  if (statsCallback_) {
    statsCallback_->onHandoffAhead();
  }
}

void MoQProxySwitchStats::recordLostCutoff(uint64_t unfinishedGroups) {
  ++counters_.lostCutoffs.cutoffs;
  counters_.lostCutoffs.unfinishedGroups += unfinishedGroups;
  if (statsCallback_) {
    statsCallback_->onLostCutoff(unfinishedGroups);
  }
}

void MoQProxySwitchStats::recordTailCutoff(uint64_t unfinishedGroups) {
  ++counters_.tailCutoffs.cutoffs;
  counters_.tailCutoffs.unfinishedGroups += unfinishedGroups;
  if (statsCallback_) {
    statsCallback_->onTailCutoff(unfinishedGroups);
  }
}

void MoQProxySwitchStats::recordStreamRefused() {
  ++counters_.refusedStreams;
  if (statsCallback_) {
    statsCallback_->onStreamRefused();
  }
}

void MoQProxySwitchStats::recordDatagramRefused() {
  ++counters_.refusedDatagrams;
  if (statsCallback_) {
    statsCallback_->onDatagramRefused();
  }
}

void MoQProxySwitchStats::recordLateReplacementGap(uint64_t groups) {
  ++counters_.lateReplacementGaps.gaps;
  counters_.lateReplacementGaps.groups += groups;
  if (statsCallback_) {
    statsCallback_->onLateReplacementGap(groups);
  }
}

void MoQProxySwitchStats::recordLostGap(uint64_t groups) {
  ++counters_.lostGaps.gaps;
  counters_.lostGaps.groups += groups;
  if (statsCallback_) {
    statsCallback_->onLostGap(groups);
  }
}

void MoQProxySwitchStats::recordMidSubgroupGap() {
  ++counters_.midSubgroupGaps;
  if (statsCallback_) {
    statsCallback_->onMidSubgroupGap();
  }
}

void MoQProxySwitchStats::recordLostResumeTime(
    std::chrono::milliseconds duration) {
  counters_.lostResumeTime += duration;
  if (statsCallback_) {
    statsCallback_->recordLostResumeTime(duration.count());
  }
}

namespace {

folly::Unexpected<SubscribeError> makeUpstreamFailure(
    const SubscribeRequest& request,
    SubscribeErrorCode errorCode,
    std::string reasonPhrase) {
  return folly::makeUnexpected(
      SubscribeError{request.requestID, errorCode, std::move(reasonPhrase)});
}

folly::Unexpected<SubscribeError> makeUpstreamFailure(
    const SubscribeRequest& request,
    std::string reasonPhrase) {
  return makeUpstreamFailure(
      request, SubscribeErrorCode::INTERNAL_ERROR, std::move(reasonPhrase));
}

folly::Expected<MoQProxyTrack::JoiningRange, FetchError>
resolveJoiningFetchRange(
    const JoiningFetch& joining,
    const std::optional<AbsoluteLocation>& largest,
    AbsoluteLocation end) {
  if (!largest) {
    return folly::makeUnexpected(
        FetchError{
            RequestID(0),
            FetchErrorCode::INVALID_RANGE,
            "upstream subscription has no Joining Location"});
  }
  auto start = AbsoluteLocation{0, 0};
  if (joining.fetchType == FetchType::ABSOLUTE_JOINING) {
    start.group = joining.joiningStart;
  } else if (joining.joiningStart <= largest->group) {
    start.group = largest->group - joining.joiningStart;
  }
  auto expectedEnd = largest->next();
  if (start <= *largest && expectedEnd && !(end < start) &&
      !(*expectedEnd < end)) {
    return MoQProxyTrack::JoiningRange{start, end};
  }
  return folly::makeUnexpected(
      FetchError{
          RequestID(0),
          FetchErrorCode::INVALID_RANGE,
          "invalid upstream joining FETCH range"});
}

// Another upstream may still serve the track. A session that closes for any
// reason, including a crash, idle timeout or transport reset, ends its
// subscriptions with SESSION_CLOSED.
bool isUpstreamLoss(PublishDoneStatusCode statusCode) {
  return statusCode == PublishDoneStatusCode::GOING_AWAY ||
      statusCode == PublishDoneStatusCode::SESSION_CLOSED;
}

std::chrono::milliseconds millisecondsSince(
    std::chrono::steady_clock::time_point start) {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::steady_clock::now() - start);
}

// From draft 18 a stream says whether it starts with its subgroup's first
// object.
bool marksFirstObject(const MoQSession& session) {
  return getDraftMajorVersion(session.getNegotiatedVersion()) >= 18;
}

// Far longer than any switch, and short enough to add to a clock's time.
constexpr std::chrono::milliseconds kLongestGoawayTimeout{
    std::chrono::hours(24)};

std::optional<std::chrono::milliseconds> goawayTimeout(const Goaway& goaway) {
  if (goaway.timeout == 0) {
    return std::nullopt;
  }
  return std::chrono::milliseconds(
      std::min<uint64_t>(goaway.timeout, kLongestGoawayTimeout.count()));
}

struct ReceivedGoaway {
  Goaway goaway;
  std::chrono::steady_clock::time_point receivedAt;
};

// A GOAWAY without a timeout never expires.
bool expiresBefore(const ReceivedGoaway& a, const ReceivedGoaway& b) {
  const auto aTimeout = goawayTimeout(a.goaway);
  const auto bTimeout = goawayTimeout(b.goaway);
  return aTimeout &&
      (!bTimeout || a.receivedAt + *aTimeout < b.receivedAt + *bTimeout);
}

} // namespace

struct MoQProxyTrack::TrackEndDrain {
  std::vector<std::weak_ptr<MoQSubscriptionForwarder::Subscriber>> subscribers;
};

class MoQProxyTrack::DownstreamSubscriptionHandle final
    : public SubscriptionHandle {
 public:
  explicit DownstreamSubscriptionHandle(
      std::shared_ptr<MoQSubscriptionForwarder::Subscriber> subscriber,
      std::weak_ptr<MoQProxyTrack> track)
      : SubscriptionHandle(subscriber->subscribeOk()),
        subscriber_(std::move(subscriber)),
        track_(std::move(track)) {}

  ~DownstreamSubscriptionHandle() override {
    if (auto track = track_.lock();
        subscriber_ && track && track->trackEndDrain_) {
      track->trackEndDrain_->subscribers.emplace_back(subscriber_);
      return;
    }
    unsubscribe();
  }

  void unsubscribe(
      ResetStreamErrorCode code = ResetStreamErrorCode::CANCELLED) override {
    if (auto subscriber = std::exchange(subscriber_, nullptr)) {
      subscriber->unsubscribe(code);
    }
  }

  folly::coro::movable_task<RequestUpdateResult> requestUpdate(
      RequestUpdate requestUpdate) override {
    co_return folly::makeUnexpected(
        RequestError{
            requestUpdate.requestID,
            RequestErrorCode::NOT_SUPPORTED,
            "request updates are not supported"});
  }

  // Saves the upstream SUBSCRIBE_OK's Largest Object for a pending subscriber.
  void setLargestObject(std::optional<AbsoluteLocation> largest) {
    if (!subscriber_) {
      return;
    }
    if (largest) {
      subscriber_->updateLargest(*largest);
    }
    subscriber_->range = toSubscribeRange(subscriber_->filter, largest);
  }

  // Copies the finalized subscriber state into the returned SUBSCRIBE_OK.
  void finalizeSubscribeOk() {
    if (subscriber_) {
      setSubscribeOk(subscriber_->subscribeOk());
    }
  }

 private:
  std::shared_ptr<MoQSubscriptionForwarder::Subscriber> subscriber_;
  std::weak_ptr<MoQProxyTrack> track_;
};

class MoQProxyTrack::ForwarderCallback final
    : public MoQSubscriptionForwarder::Callback {
 public:
  explicit ForwarderCallback(std::weak_ptr<MoQProxyTrack> track)
      : track_(std::move(track)) {}

  void onEmpty(MoQSubscriptionForwarder*) override {
    if (auto track = track_.lock()) {
      track->onForwarderEmpty();
    }
  }

  void onPublishDone(MoQSubscriptionForwarder*) override {
    if (auto track = track_.lock()) {
      track->onUpstreamPublishDone();
    }
  }

 private:
  std::weak_ptr<MoQProxyTrack> track_;
};

// Records one subgroup of the upstream subscription into the group cache,
// then forwards it. The forwarding leg keeps cache interest while the group
// stays cached, so it consumes the subgroup even with no eligible viewer.
// Once its upstream attempt is abandoned, it neither records nor forwards.
// Tells its attempt's Recorder when the subgroup ends, however it does.
class MoQProxyTrack::SubgroupRecorder final : public SubgroupConsumer {
 public:
  // cachedLeg is null when the group is not cached; leg then only forwards.
  SubgroupRecorder(
      std::shared_ptr<const bool> attemptActive,
      std::shared_ptr<uint64_t> attemptObjects,
      std::weak_ptr<Recorder> recorder,
      std::weak_ptr<MoQGroupCache> cache,
      uint64_t group,
      uint64_t subgroup,
      std::shared_ptr<SubgroupConsumer> leg,
      std::shared_ptr<MoQSubscriptionForwarder::SubgroupForwarder> cachedLeg,
      std::shared_ptr<MoQProxyObjectTap> objectTap)
      : attemptActive_(std::move(attemptActive)),
        attemptObjects_(std::move(attemptObjects)),
        recorder_(std::move(recorder)),
        cache_(std::move(cache)),
        group_(group),
        subgroup_(subgroup),
        leg_(std::move(leg)),
        cachedLeg_(std::move(cachedLeg)),
        objectTap_(std::move(objectTap)),
        caching_(cachedLeg_ != nullptr) {}

  // A session that drops a stream after an error calls nothing else.
  ~SubgroupRecorder() override {
    ended(/*finished=*/false);
  }

  folly::Expected<folly::Unit, MoQPublishError> object(
      uint64_t objectID,
      Payload payload,
      Extensions extensions,
      bool finSubgroup) override {
    if (abandoned()) {
      return abandonedError();
    }
    recordFirstObject();
    ++*attemptObjects_;
    if (!record([&](MoQGroupCache& cache) {
          return cache.subgroupObject(
              group_,
              subgroup_,
              objectID,
              ObjectStatus::NORMAL,
              payload,
              extensions);
        }) ||
        (finSubgroup && !recordEnd(/*cleanFin=*/true))) {
      return malformed();
    }
    resume();
    auto forward = [&] {
      return leg_->object(
          objectID, std::move(payload), std::move(extensions), finSubgroup);
    };
    auto forwarded = objectTap_ ? observeChunk(
                                      MoQProxyObjectChunk{
                                          .id = {group_, subgroup_, objectID},
                                          .extensions = &extensions,
                                          .payload = payload.get(),
                                          .first = true,
                                          .complete = true},
                                      forward)
                                : forward();
    if (finSubgroup) {
      ended(/*finished=*/true);
    }
    return forwarded;
  }

  void checkpoint() override {
    if (!abandoned()) {
      leg_->checkpoint();
    }
  }

  folly::Expected<folly::Unit, MoQPublishError> beginObject(
      uint64_t objectID,
      uint64_t length,
      Payload initialPayload,
      Extensions extensions) override {
    if (abandoned()) {
      return abandonedError();
    }
    recordFirstObject();
    ++*attemptObjects_;
    if (!record([&](MoQGroupCache& cache) {
          return cache.beginObject(
              group_, subgroup_, objectID, length, initialPayload, extensions);
        })) {
      return malformed();
    }
    resume();
    auto forward = [&] {
      return leg_->beginObject(
          objectID, length, std::move(initialPayload), std::move(extensions));
    };
    if (!objectTap_) {
      return forward();
    }
    objectId_ = {group_, subgroup_, objectID};
    objectRemaining_ = length;
    return observeChunk(
        MoQProxyObjectChunk{
            .id = objectId_,
            .extensions = &extensions,
            .payload = initialPayload.get(),
            .first = true},
        forward);
  }

  folly::Expected<ObjectPublishStatus, MoQPublishError> objectPayload(
      Payload payload,
      bool finSubgroup) override {
    if (abandoned()) {
      return abandonedError();
    }
    ++*attemptObjects_;
    if (!record([&](MoQGroupCache& cache) {
          return cache.objectPayload(group_, subgroup_, payload);
        }) ||
        (finSubgroup && !recordEnd(/*cleanFin=*/true))) {
      return malformed();
    }
    // The forwarder tracks the declared length, so its IN_PROGRESS/DONE is
    // correct even when only the cache is consuming.
    auto forward = [&] {
      return leg_->objectPayload(std::move(payload), finSubgroup);
    };
    auto forwarded = objectTap_
        ? observeChunk(
              MoQProxyObjectChunk{.id = objectId_, .payload = payload.get()},
              forward)
        : forward();
    if (finSubgroup) {
      ended(/*finished=*/true);
    }
    return forwarded;
  }

  folly::Expected<folly::Unit, MoQPublishError> endOfGroup(
      uint64_t endOfGroupObjectID) override {
    if (abandoned()) {
      return abandonedError();
    }
    ++*attemptObjects_;
    if (!recordStatus(endOfGroupObjectID, ObjectStatus::END_OF_GROUP)) {
      return malformed();
    }
    resume();
    auto forwarded = leg_->endOfGroup(endOfGroupObjectID);
    ended(/*finished=*/true);
    return forwarded;
  }

  folly::Expected<folly::Unit, MoQPublishError> endOfTrackAndGroup(
      uint64_t endOfTrackObjectID) override {
    if (abandoned()) {
      return abandonedError();
    }
    ++*attemptObjects_;
    if (!recordStatus(endOfTrackObjectID, ObjectStatus::END_OF_TRACK)) {
      return malformed();
    }
    resume();
    auto forwarded = leg_->endOfTrackAndGroup(endOfTrackObjectID);
    ended(/*finished=*/true);
    return forwarded;
  }

  folly::Expected<folly::Unit, MoQPublishError> endOfSubgroup() override {
    if (abandoned()) {
      return abandonedError();
    }
    if (!recordEnd(/*cleanFin=*/true)) {
      return malformed();
    }
    auto forwarded = leg_->endOfSubgroup();
    ended(/*finished=*/true);
    return forwarded;
  }

  void reset(ResetStreamErrorCode error) override {
    if (abandoned()) {
      return;
    }
    recordEnd(/*cleanFin=*/false);
    leg_->reset(error);
    ended(/*finished=*/false);
  }

  // Cancels the viewers' copy of the stream, which then ignores every later
  // callback.
  void endLeg() {
    if (!leg_) {
      return;
    }
    recordEnd(/*cleanFin=*/false);
    stopCaching();
    std::exchange(leg_, nullptr)->reset(ResetStreamErrorCode::CANCELLED);
    cachedLeg_.reset();
    ended(/*finished=*/false);
  }

 private:
  // True once the leg has ended. On the first callback after the attempt was
  // abandoned, ends it.
  bool abandoned() {
    if (!*attemptActive_) {
      endLeg();
    }
    return !leg_;
  }

  static folly::Unexpected<MoQPublishError> abandonedError() {
    return folly::makeUnexpected(MoQPublishError(
        MoQPublishError::CANCELLED, "upstream attempt was abandoned"));
  }

  void recordFirstObject();
  void resume();
  // Only the first call counts. finished: it reached its end, rather than
  // being reset or dropped.
  void ended(bool finished);

  // Reports the chunk, which completes its object once the bytes declared for
  // it have arrived, and forwards it.
  template <typename Forward>
  std::invoke_result_t<Forward> observeChunk(
      MoQProxyObjectChunk chunk,
      Forward&& forward) {
    if (!chunk.complete) {
      const uint64_t bytes =
          chunk.payload ? chunk.payload->computeChainDataLength() : 0;
      objectRemaining_ -= std::min(bytes, objectRemaining_);
      chunk.complete = objectRemaining_ == 0;
    }
    objectTap_->onChunk(chunk);
    return chunk.complete
        ? objectTap_->forwardLastByte(chunk.id, std::forward<Forward>(forward))
        : forward();
  }

  // Cache consistency failures disable caching without interrupting delivery.
  template <typename Fn>
  bool record(Fn&& fn) {
    if (!caching_) {
      return true;
    }
    auto cache = cache_.lock();
    if (!cache) {
      stopCaching();
      return true;
    }
    auto result = fn(*cache);
    if (result == MoQGroupCache::Result::Malformed) {
      stopCaching();
      return true;
    }
    if (result == MoQGroupCache::Result::NotCached &&
        !cache->isCaching(group_)) {
      stopCaching();
    }
    return true;
  }

  bool recordStatus(uint64_t objectID, ObjectStatus status) {
    return record([&](MoQGroupCache& cache) {
             return cache.subgroupObject(
                 group_, subgroup_, objectID, status, nullptr, noExtensions());
           }) &&
        recordEnd(/*cleanFin=*/true);
  }

  bool recordEnd(bool cleanFin) {
    return record([&](MoQGroupCache& cache) {
      return cache.endSubgroup(group_, subgroup_, cleanFin);
    });
  }

  void stopCaching() {
    caching_ = false;
    if (cachedLeg_) {
      cachedLeg_->setCacheInterest(false);
    }
  }

  folly::Unexpected<MoQPublishError> malformed() {
    leg_->reset(ResetStreamErrorCode::MALFORMED_TRACK);
    ended(/*finished=*/false);
    return folly::makeUnexpected(MoQPublishError(
        MoQPublishError::MALFORMED_TRACK, "malformed subgroup data"));
  }

  std::shared_ptr<const bool> attemptActive_;
  std::shared_ptr<uint64_t> attemptObjects_;
  std::weak_ptr<Recorder> recorder_;
  std::weak_ptr<MoQGroupCache> cache_;
  uint64_t group_;
  uint64_t subgroup_;
  std::shared_ptr<SubgroupConsumer> leg_;
  std::shared_ptr<MoQSubscriptionForwarder::SubgroupForwarder> cachedLeg_;
  std::shared_ptr<MoQProxyObjectTap> objectTap_;
  // The object being streamed, while an observer watches.
  MoQProxyObjectId objectId_;
  uint64_t objectRemaining_{0};
  bool caching_;
  bool firstObjectRecorded_{false};
  bool resumed_{false};
  bool ended_{false};
};

// The consumer for one upstream establishment attempt. It records into the
// group cache before forwarding; once disabled, late callbacks from a failed
// attempt, including on subgroups it already opened, neither record nor
// forward. Once the track takes over its upstream's loss, it refuses new data,
// while subgroups it already opened finish. It keeps what it has open, which a
// switch on a GOAWAY starts from.
class MoQProxyTrack::Recorder final
    : public TrackConsumer,
      public std::enable_shared_from_this<Recorder> {
 public:
  Recorder(
      std::shared_ptr<MoQSubscriptionForwarder> forwarder,
      std::weak_ptr<MoQGroupCache> cache,
      std::weak_ptr<MoQProxyTrack> track,
      std::shared_ptr<MoQProxyObjectTap> objectTap)
      : forwarder_(std::move(forwarder)),
        cache_(std::move(cache)),
        track_(std::move(track)),
        objectTap_(std::move(objectTap)) {}

  void startTimeToFirstObject() {
    if (auto track = track_.lock(); track && track->statsCallback_) {
      subscribeStartedAt_ = track->clock_();
    }
  }

  void recordFirstObject() {
    if (disabled_ || lost_) {
      return;
    }
    if (auto startedAt = std::exchange(subscribeStartedAt_, std::nullopt)) {
      if (auto track = track_.lock()) {
        const auto duration =
            std::chrono::duration_cast<std::chrono::milliseconds>(
                track->clock_() - *startedAt);
        track->statsCallback_->recordUpstreamTimeToFirstSubscribeObject(
            duration.count());
      }
    }
  }

  void disable() {
    disabled_ = true;
    *active_ = false;
    cache_.reset();
    handover_.reset();
  }

  void markLost() {
    lost_ = true;
  }

  bool lost() const {
    return lost_;
  }

  // Its upstream sent a GOAWAY, on the session or on this subscription's
  // request stream.
  bool wentAway() const {
    return goaway_.has_value();
  }

  // The GOAWAY that expires first, and when it arrived.
  const std::optional<ReceivedGoaway>& receivedGoaway() const {
    return goaway_;
  }

  void noteGoaway(const ReceivedGoaway& received) {
    if (!goaway_ || expiresBefore(received, *goaway_)) {
      goaway_ = received;
    }
  }

  // Some of its data reached the forwarder.
  bool forwarded() const {
    return forwarded_;
  }

  uint64_t objects() const {
    return *objects_;
  }

  // As a replacement, some of its objects reached the forwarder.
  bool resumed() const {
    return resumed_;
  }

  // A replacement's first object that reaches the forwarder resumes the
  // viewers; a stream header alone doesn't.
  void resume(uint64_t group) {
    if (!arbiter_ || std::exchange(resumed_, true)) {
      return;
    }
    if (auto track = track_.lock()) {
      track->onReplacementResumed(*this, group);
    }
  }

  const std::shared_ptr<MoQUpstreamHandoffArbiter>& arbiter() const {
    return arbiter_;
  }

  // Cancels the viewers' copies of the subgroups it still has open, so their
  // PUBLISH_DONE doesn't count streams that will never reach them.
  void endOpenSubgroups() {
    for (const auto& [_, open] : std::exchange(openSubgroups_, {})) {
      if (auto subgroup = open.subgroup.lock()) {
        subgroup->endLeg();
      }
    }
  }

  // A stream that reopened the same subgroup replaced the one that ended,
  // unless it is still the one kept.
  void onSubgroupEnded(
      const SubgroupRecorder& ended,
      uint64_t group,
      uint64_t subgroup,
      bool finished) {
    auto open = openSubgroups_.find({group, subgroup});
    if (open == openSubgroups_.end() || open->second.stream != &ended) {
      return;
    }
    openSubgroups_.erase(open);
    if (handover_ && !finished) {
      cutGroups_.insert(group);
    }
    handOverSubgroupEnd(group, subgroup);
  }

  // As the old upstream of a switch on a GOAWAY, the groups whose subgroups
  // were reset or dropped since.
  const std::set<uint64_t>& cutGroups() const {
    return cutGroups_;
  }

  // What it has open, and the highest group the track opened, which the
  // caller gives.
  MoQUpstreamHandoffArbiter::OldProgress progress(
      std::optional<uint64_t> highestForwardedGroup) const {
    MoQUpstreamHandoffArbiter::OldProgress progress{
        .highestGroup = highestForwardedGroup};
    for (const auto& [subgroup, _] : openSubgroups_) {
      progress.openSubgroups.insert(subgroup);
    }
    if (datagramGroup_ && datagramGroup_->open) {
      progress.openDatagramGroup = datagramGroup_->group;
    }
    return progress;
  }

  // Makes this a replacement: it admits data through arbiter, as the
  // replacement. It stays for the attempt's life: a later stream that starts
  // mid-subgroup is refused too. Below draft 18 an upstream can't mark a
  // subgroup as starting mid-subgroup.
  void replaceUpstream(
      std::shared_ptr<MoQUpstreamHandoffArbiter> arbiter,
      bool upstreamMarksFirstObject) {
    arbiter_ = std::move(arbiter);
    upstreamMarksFirstObject_ = upstreamMarksFirstObject;
  }

  // Makes this the old upstream of a switch on a GOAWAY: its data also goes
  // through arbiter, which hands the groups after the split to the
  // replacement.
  void handOver(std::shared_ptr<MoQUpstreamHandoffArbiter> arbiter) {
    handover_ = std::move(arbiter);
  }

  // The upstream's alias is local to the upstream session.
  folly::Expected<folly::Unit, MoQPublishError> setTrackAlias(
      TrackAlias) override {
    return folly::unit;
  }

  folly::Expected<std::shared_ptr<SubgroupConsumer>, MoQPublishError>
  beginSubgroup(
      uint64_t groupID,
      uint64_t subgroupID,
      Priority priority,
      BeginSubgroupOptions options) override {
    if (disabled_ || lost_) {
      return folly::makeUnexpected(endedError());
    }
    if (arbiter_ &&
        !admit(
            arbiter_->onBeginSubgroup(
                MoQUpstreamHandoffArbiter::Source::Replacement,
                groupID,
                subgroupID,
                upstreamMarksFirstObject_ && !options.beginsWithFirstObject),
            /*datagram=*/false)) {
      return folly::makeUnexpected(refusedError());
    }
    if (handover_ &&
        !handedOver(handover_->onBeginSubgroup(
            MoQUpstreamHandoffArbiter::Source::Old, groupID, subgroupID))) {
      return folly::makeUnexpected(handedOverError());
    }
    forwarded_ = true;
    auto subgroup = openSubgroup(groupID, subgroupID, priority, options);
    if (subgroup.hasError() &&
        !openSubgroups_.contains({groupID, subgroupID})) {
      handOverSubgroupEnd(groupID, subgroupID);
    }
    return subgroup;
  }

  folly::Expected<folly::SemiFuture<folly::Unit>, MoQPublishError>
  awaitStreamCredit() override {
    if (disabled_) {
      return folly::makeUnexpected(endedError());
    }
    return forwarder_->awaitStreamCredit();
  }

  folly::Expected<folly::Unit, MoQPublishError> objectStream(
      const ObjectHeader& header,
      Payload payload,
      bool lastInGroup) override {
    if (disabled_ || lost_) {
      return folly::makeUnexpected(endedError());
    }
    if (header.status == ObjectStatus::NORMAL) {
      recordFirstObject();
    }
    // An object stream is a subgroup of its own, which starts with its object.
    if (arbiter_ &&
        !admit(
            arbiter_->onBeginSubgroup(
                MoQUpstreamHandoffArbiter::Source::Replacement,
                header.group,
                header.subgroup),
            /*datagram=*/false)) {
      return folly::makeUnexpected(refusedError());
    }
    if (handover_ && !handOverObjectStream(header)) {
      return folly::makeUnexpected(handedOverError());
    }
    forwarded_ = true;
    if (!recordStandalone(header, payload, /*datagram=*/false)) {
      return folly::makeUnexpected(malformedError());
    }
    ++*objects_;
    noteGroup(header.group);
    auto forwarded = forwardWholeObject(header, payload, [&] {
      return forwarder_->objectStream(header, std::move(payload), lastInGroup);
    });
    resume(header.group);
    if (handover_) {
      // It moved the track's Largest, which a quiet handoff goes by.
      reportHandover();
    }
    return forwarded;
  }

  folly::Expected<folly::Unit, MoQPublishError> datagram(
      const ObjectHeader& header,
      Payload payload,
      bool lastInGroup) override {
    if (disabled_ || lost_) {
      return folly::makeUnexpected(endedError());
    }
    if (header.status == ObjectStatus::NORMAL) {
      recordFirstObject();
    }
    if (arbiter_ &&
        !admit(
            arbiter_->onDatagram(
                MoQUpstreamHandoffArbiter::Source::Replacement,
                header.group,
                lastInGroup),
            /*datagram=*/true)) {
      return folly::makeUnexpected(refusedError());
    }
    if (handover_ &&
        !handedOver(handover_->onDatagram(
            MoQUpstreamHandoffArbiter::Source::Old,
            header.group,
            lastInGroup))) {
      return folly::makeUnexpected(handedOverError());
    }
    forwarded_ = true;
    noteDatagram(header.group, lastInGroup);
    if (!recordStandalone(header, payload, /*datagram=*/true)) {
      return folly::makeUnexpected(malformedError());
    }
    ++*objects_;
    noteGroup(header.group);
    auto forwarded = forwardWholeObject(header, payload, [&] {
      return forwarder_->datagram(header, std::move(payload), lastInGroup);
    });
    resume(header.group);
    if (handover_) {
      // It moved the track's Largest, which a quiet handoff goes by.
      reportHandover();
    }
    return forwarded;
  }

  folly::Expected<folly::Unit, MoQPublishError> publishDone(
      PublishDone pubDone) override {
    if (disabled_ || lost_) {
      return folly::unit;
    }
    auto track = track_.lock();
    if (track && track->takeOverUpstreamEnd(*this, pubDone)) {
      return folly::unit;
    }
    // SESSION_CLOSED is MoQSession's local marker for a closed session.
    // Forwarded, it would tell a moxygen viewer that its own session closed,
    // and other peers don't know the code.
    if (pubDone.statusCode == PublishDoneStatusCode::SESSION_CLOSED) {
      pubDone.statusCode = PublishDoneStatusCode::GOING_AWAY;
    }
    return track ? track->forwardPublishDone(std::move(pubDone))
                 : forwarder_->publishDone(std::move(pubDone));
  }

  // A request-stream GOAWAY for this subscription (draft 18+).
  void goaway(Goaway goaway) override {
    if (auto track = track_.lock()) {
      track->switchStats_->recordRequestStreamGoaway();
    }
    receiveGoaway(goaway);
  }

  void receiveGoaway(const Goaway& goaway) {
    if (disabled_ || lost_) {
      return;
    }
    noteGoaway(
        ReceivedGoaway{
            .goaway = goaway, .receivedAt = std::chrono::steady_clock::now()});
    if (auto track = track_.lock()) {
      track->onUpstreamGoaway(*this, goaway);
    }
  }

 private:
  folly::Expected<std::shared_ptr<SubgroupConsumer>, MoQPublishError>
  openSubgroup(
      uint64_t groupID,
      uint64_t subgroupID,
      Priority priority,
      BeginSubgroupOptions options) {
    noteGroup(groupID);
    auto cache = cache_.lock();
    if (!cache ||
        !cache->openSubgroup(
            groupID, subgroupID, options.containsLastInGroup)) {
      auto leg =
          forwarder_->beginSubgroup(groupID, subgroupID, priority, options);
      if (leg.hasError()) {
        return leg;
      }
      return keep(
          std::make_shared<SubgroupRecorder>(
              active_,
              objects_,
              weak_from_this(),
              std::weak_ptr<MoQGroupCache>(),
              groupID,
              subgroupID,
              std::move(leg.value()),
              nullptr,
              objectTap_),
          groupID,
          subgroupID);
    }
    auto leg = forwarder_->beginSubgroupWithCacheInterest(
        groupID, subgroupID, priority, options);
    if (leg.hasError()) {
      cache->endSubgroup(groupID, subgroupID, /*cleanFin=*/false);
      return folly::makeUnexpected(leg.error());
    }
    return keep(
        std::make_shared<SubgroupRecorder>(
            active_,
            objects_,
            weak_from_this(),
            cache_,
            groupID,
            subgroupID,
            leg.value(),
            leg.value(),
            objectTap_),
        groupID,
        subgroupID);
  }

  // Reports an object stream's or a datagram's object to the observer.
  template <typename Forward>
  folly::Expected<folly::Unit, MoQPublishError> forwardWholeObject(
      const ObjectHeader& header,
      const Payload& payload,
      Forward&& forward) {
    if (!objectTap_ || header.status != ObjectStatus::NORMAL) {
      return forward();
    }
    const MoQProxyObjectId id{header.group, header.subgroup, header.id};
    objectTap_->onChunk(
        MoQProxyObjectChunk{
            .id = id,
            .extensions = &header.extensions,
            .payload = payload.get(),
            .first = true,
            .complete = true});
    return objectTap_->forwardLastByte(id, std::forward<Forward>(forward));
  }

  // Counts what a replacement refuses.
  bool admit(MoQUpstreamHandoffArbiter::Admit admitted, bool datagram) {
    if (admitted == MoQUpstreamHandoffArbiter::Admit::Accept) {
      return true;
    }
    if (auto track = track_.lock()) {
      track->onReplacementRefused(admitted, datagram);
    }
    return false;
  }

  // Before the forwarder has its data: a group later than any it has starts.
  void noteGroup(uint64_t group) {
    const auto largest = forwarder_->largest();
    if (largest && group <= largest->group) {
      return;
    }
    if (auto track = track_.lock()) {
      track->onGroupStarted();
    }
  }

  // As the old upstream of a switch on a GOAWAY, whether it still owns the
  // group. Either way the track checks whether it has caught up.
  bool handedOver(MoQUpstreamHandoffArbiter::Admit admitted) {
    reportHandover();
    return admitted == MoQUpstreamHandoffArbiter::Admit::Accept;
  }

  // An object stream is a subgroup that ends with its one object.
  bool handOverObjectStream(const ObjectHeader& header) {
    const auto admitted = handover_->onBeginSubgroup(
        MoQUpstreamHandoffArbiter::Source::Old, header.group, header.subgroup);
    handover_->onSubgroupEnded(
        MoQUpstreamHandoffArbiter::Source::Old, header.group, header.subgroup);
    return handedOver(admitted);
  }

  void reportHandover() {
    if (auto track = track_.lock()) {
      track->onHandoverProgress(*this);
    }
  }

  void handOverSubgroupEnd(uint64_t group, uint64_t subgroup) {
    if (handover_) {
      handover_->onSubgroupEnded(
          MoQUpstreamHandoffArbiter::Source::Old, group, subgroup);
      reportHandover();
    }
  }

  std::shared_ptr<SubgroupConsumer> keep(
      std::shared_ptr<SubgroupRecorder> subgroup,
      uint64_t group,
      uint64_t subgroupID) {
    openSubgroups_[{group, subgroupID}] =
        OpenSubgroup{.stream = subgroup.get(), .subgroup = subgroup};
    return subgroup;
  }

  // A datagram group is open until its last datagram, or until a later group
  // starts.
  void noteDatagram(uint64_t group, bool lastInGroup) {
    if (datagramGroup_ && group < datagramGroup_->group) {
      return;
    }
    if (!datagramGroup_ || group > datagramGroup_->group) {
      datagramGroup_ = DatagramGroup{.group = group, .open = !lastInGroup};
    } else if (lastInGroup) {
      datagramGroup_->open = false;
    }
  }

  bool recordStandalone(
      const ObjectHeader& header,
      const Payload& payload,
      bool datagram) {
    auto cache = cache_.lock();
    if (cache) {
      (void)cache->standaloneObject(header, payload, datagram);
    }
    return true;
  }

  MoQPublishError endedError() const {
    return MoQPublishError(
        MoQPublishError::CANCELLED,
        lost_ ? "upstream went away" : "upstream attempt was abandoned");
  }

  static MoQPublishError malformedError() {
    return MoQPublishError(
        MoQPublishError::MALFORMED_TRACK, "malformed object data");
  }

  static MoQPublishError refusedError() {
    return MoQPublishError(
        MoQPublishError::CANCELLED, "group belongs to the previous upstream");
  }

  static MoQPublishError handedOverError() {
    return MoQPublishError(
        MoQPublishError::CANCELLED,
        "group belongs to the replacement upstream");
  }

  struct DatagramGroup {
    uint64_t group;
    bool open;
  };

  struct OpenSubgroup {
    // Tells it from a later stream for the same subgroup, also once it is
    // being destroyed.
    const SubgroupRecorder* stream;
    std::weak_ptr<SubgroupRecorder> subgroup;
  };

  std::shared_ptr<MoQSubscriptionForwarder> forwarder_;
  std::weak_ptr<MoQGroupCache> cache_;
  std::weak_ptr<MoQProxyTrack> track_;
  std::shared_ptr<MoQProxyObjectTap> objectTap_;
  std::optional<std::chrono::steady_clock::time_point> subscribeStartedAt_;
  bool disabled_{false};
  bool lost_{false};
  std::optional<ReceivedGoaway> goaway_;
  bool forwarded_{false};
  // Shared with this attempt's subgroups.
  std::shared_ptr<bool> active_{std::make_shared<bool>(true)};
  // The objects, and parts of objects, it received; shared with its
  // subgroups.
  std::shared_ptr<uint64_t> objects_{std::make_shared<uint64_t>(0)};
  std::shared_ptr<MoQUpstreamHandoffArbiter> arbiter_;
  std::shared_ptr<MoQUpstreamHandoffArbiter> handover_;
  bool upstreamMarksFirstObject_{true};
  bool resumed_{false};
  // Its subgroups, which the session holds while they are open.
  std::map<std::pair<uint64_t, uint64_t>, OpenSubgroup> openSubgroups_;
  // The latest group it forwarded datagrams for.
  std::optional<DatagramGroup> datagramGroup_;
  std::set<uint64_t> cutGroups_;
};

void MoQGroupDurationEstimate::onGroupStart(
    std::chrono::steady_clock::time_point at) {
  if (lastStart_) {
    const auto spacing =
        std::chrono::duration_cast<std::chrono::milliseconds>(at - *lastStart_);
    duration_ = duration_ ? (*duration_ * 7 + spacing) / 8 : spacing;
  }
  lastStart_ = at;
}

void MoQProxyTrack::SubgroupRecorder::recordFirstObject() {
  if (std::exchange(firstObjectRecorded_, true)) {
    return;
  }
  if (auto recorder = recorder_.lock()) {
    recorder->recordFirstObject();
  }
}

void MoQProxyTrack::SubgroupRecorder::resume() {
  if (std::exchange(resumed_, true)) {
    return;
  }
  if (auto recorder = recorder_.lock()) {
    recorder->resume(group_);
  }
}

void MoQProxyTrack::SubgroupRecorder::ended(bool finished) {
  if (std::exchange(ended_, true)) {
    return;
  }
  if (auto recorder = recorder_.lock()) {
    recorder->onSubgroupEnded(*this, group_, subgroup_, finished);
  }
}

std::shared_ptr<MoQProxyTrack> MoQProxyTrack::create(
    FullTrackName fullTrackName,
    std::vector<std::shared_ptr<MoQUpstreamProvider>> upstreamProviders,
    CacheConfig cacheConfig,
    UpstreamConfig upstreamConfig,
    std::shared_ptr<MoQProxyTrackObserver> observer) {
  auto track = std::shared_ptr<MoQProxyTrack>(new MoQProxyTrack(
      std::move(fullTrackName),
      std::move(upstreamProviders),
      std::move(cacheConfig),
      std::move(upstreamConfig),
      std::move(observer)));
  track->forwarder_->setCallback(std::make_shared<ForwarderCallback>(track));
  return track;
}

MoQProxyTrack::MoQProxyTrack(
    FullTrackName fullTrackName,
    std::vector<std::shared_ptr<MoQUpstreamProvider>> upstreamProviders,
    CacheConfig cacheConfig,
    UpstreamConfig upstreamConfig,
    std::shared_ptr<MoQProxyTrackObserver> observer)
    : fullTrackName_(std::move(fullTrackName)),
      upstreamProviders_(std::move(upstreamProviders)),
      forwarder_(std::make_shared<MoQSubscriptionForwarder>(fullTrackName_)),
      cache_(
          cacheConfig.maxGroups > 0 && cacheConfig.budget
              ? std::make_shared<MoQGroupCache>(
                    cacheConfig.maxGroups,
                    std::move(cacheConfig.budget))
              : nullptr),
      cancelReplayOnUnauthorized_(
          std::move(cacheConfig.cancelReplayOnUnauthorized)),
      goaways_(
          upstreamConfig.goaways ? std::move(upstreamConfig.goaways)
                                 : std::make_shared<MoQUpstreamGoaways>()),
      switchStats_(
          upstreamConfig.switchStats ? std::move(upstreamConfig.switchStats)
                                     : std::make_shared<MoQProxySwitchStats>()),
      statsCallback_(std::move(upstreamConfig.statsCallback)),
      switchOptions_(upstreamConfig.switchOptions),
      timekeeper_(std::move(upstreamConfig.timekeeper)),
      clock_(
          upstreamConfig.clock
              ? std::move(upstreamConfig.clock)
              : [] { return std::chrono::steady_clock::now(); }),
      random_(
          upstreamConfig.random
              ? std::move(upstreamConfig.random)
              : std::make_shared<std::mt19937_64>(
                    upstreamConfig.switchOptions.randomSeed != 0
                        ? upstreamConfig.switchOptions.randomSeed
                        : std::random_device{}())),
      objectTap_(
          observer
              ? std::make_shared<MoQProxyObjectTap>(std::move(observer), clock_)
              : nullptr) {
  XCHECK(!upstreamProviders_.empty())
      << "MoQProxyTrack requires upstream providers";
  for (const auto& provider : upstreamProviders_) {
    XCHECK(provider) << "MoQProxyTrack requires non-null upstream providers";
  }
}

MoQProxyTrack::~MoQProxyTrack() {
  forwarder_->setCallback(nullptr);
  endGracefulSwitch();
  stopCaching();
  if (auto handle = std::move(upstream_.handle)) {
    handle->unsubscribe();
  }
  upstream_.session.reset();
  if (!viewersEnded_ && !forwarder_->empty()) {
    forwarder_->publishDone(
        PublishDone{
            RequestID(0),
            PublishDoneStatusCode::GOING_AWAY,
            0,
            "proxy track destroyed"});
  }
}

folly::coro::movable_task<Publisher::SubscribeResult> MoQProxyTrack::subscribe(
    SubscribeRequest subscribeRequest,
    std::shared_ptr<TrackConsumer> consumer,
    DownstreamPeer downstream) {
  auto self = shared_from_this();
  if (subscribeRequest.fullTrackName != fullTrackName_) {
    co_return folly::makeUnexpected(
        SubscribeError{
            subscribeRequest.requestID,
            SubscribeErrorCode::DOES_NOT_EXIST,
            "track name does not match proxy track"});
  }
  // Subscribers are keyed on the downstream id, so an unset one would collide
  // with every other unset peer instead of naming this subscription.
  if (!consumer || downstream.sessionId == kUnsetSessionId) {
    co_return folly::makeUnexpected(
        SubscribeError{
            subscribeRequest.requestID,
            SubscribeErrorCode::INTERNAL_ERROR,
            "subscriber session and consumer are required"});
  }
  if (state_ == State::IDLE) {
    co_return co_await handleFirstSubscription(
        std::move(subscribeRequest), std::move(consumer), downstream);
  }

  if (state_ == State::CONNECTING) {
    const bool rangePending = !forwarder_->largest();
    auto subscriber =
        addSubscriber(subscribeRequest, std::move(consumer), downstream);
    if (subscriber.hasError()) {
      co_return subscriber;
    }
    auto downstreamHandle =
        std::static_pointer_cast<DownstreamSubscriptionHandle>(
            subscriber.value());
    if (rangePending) {
      pendingSubscribers_.push_back(downstreamHandle);
    }
    co_await upstreamSubscriptionReadyPromise_.getFuture();
    if (upstreamSubscriptionFailure_) {
      co_return folly::makeUnexpected(makeSubscribeError(
          subscribeRequest.requestID, *upstreamSubscriptionFailure_));
    }
    if (state_ != State::READY && state_ != State::SWITCHING) {
      co_return folly::makeUnexpected(
          SubscribeError{
              subscribeRequest.requestID,
              SubscribeErrorCode::DOES_NOT_EXIST,
              "upstream subscription is no longer available"});
    }
    // Copy the finalized subscriber state into the downstream response.
    downstreamHandle->finalizeSubscribeOk();
    co_return subscriber;
  }

  if (upstreamSubscriptionFailure_) {
    co_return folly::makeUnexpected(makeSubscribeError(
        subscribeRequest.requestID, *upstreamSubscriptionFailure_));
  }
  // A viewer that arrives while the track switches upstreams sees what the
  // others see.
  if (state_ != State::READY && state_ != State::SWITCHING) {
    co_return folly::makeUnexpected(
        SubscribeError{
            subscribeRequest.requestID,
            SubscribeErrorCode::DOES_NOT_EXIST,
            "upstream subscription is no longer available"});
  }

  co_return addSubscriber(subscribeRequest, std::move(consumer), downstream);
}

folly::coro::movable_task<Publisher::SubscribeResult>
MoQProxyTrack::handleFirstSubscription(
    SubscribeRequest subscribeRequest,
    std::shared_ptr<TrackConsumer> consumer,
    DownstreamPeer downstream) {
  state_ = State::CONNECTING;
  auto subscriberResult =
      addSubscriber(subscribeRequest, std::move(consumer), downstream);
  if (subscriberResult.hasError()) {
    // If the first subscriber failed, set the state to CLOSED and notify
    // the parent so that it can clean up this MoQProxyTrack (and potentially
    // create a new one if and when another subscription to this track is
    // made)
    state_ = State::CLOSED;
    completeUpstreamEstablishment(
        UpstreamEstablishmentFailure{
            subscriberResult.error().errorCode,
            subscriberResult.error().reasonPhrase,
            subscriberResult.error().retryInterval});
    notifyNoSubscribers();
    co_return subscriberResult;
  }

  auto subscriber = subscriberResult.value();
  auto downstreamHandle =
      std::static_pointer_cast<DownstreamSubscriptionHandle>(subscriber);
  pendingSubscribers_.push_back(downstreamHandle);
  executor_ = co_await folly::coro::co_current_executor;
  upstreamRequest_ = subscribeRequest;
  upstreamPeer_ = downstream;
  auto upstream = co_await establishUpstream(
      subscribeRequest, downstream, establishing_.getToken());
  if (upstream.hasError()) {
    auto& failure = upstream.error();
    if (!upstreamSubscriptionFailure_) {
      completeUpstreamEstablishment(
          UpstreamEstablishmentFailure{
              failure.errorCode,
              failure.reasonPhrase,
              failure.retryInterval,
          });
    }
    auto returnedFailure = upstreamSubscriptionFailure_
        ? makeSubscribeError(
              subscribeRequest.requestID, *upstreamSubscriptionFailure_)
        : std::move(failure);
    // Roll back the subscriber registered before upstream establishment.
    subscriber->unsubscribe();
    co_return folly::makeUnexpected(std::move(returnedFailure));
  }
  adoptFirstUpstream(std::move(upstream.value()));
  downstreamHandle->finalizeSubscribeOk();
  switchIfGoingAway();
  co_return subscriber;
}

Publisher::SubscribeResult MoQProxyTrack::addSubscriber(
    const SubscribeRequest& subscribeRequest,
    std::shared_ptr<TrackConsumer> consumer,
    DownstreamPeer downstream) {
  // The forwarder holds one subscription per session; a second one would
  // alias the first handle.
  if (forwarder_->findSubscriber(downstream.sessionId)) {
    return folly::makeUnexpected(
        SubscribeError{
            subscribeRequest.requestID,
            SubscribeErrorCode::DUPLICATE_SUBSCRIPTION,
            "session already subscribes to this track"});
  }
  auto subEndGroup = subscribeRequest.filter.legacyEndGroup();
  if (forwarder_->largest() && subEndGroup &&
      *subEndGroup < forwarder_->largest()->group) {
    return folly::makeUnexpected(
        SubscribeError{
            subscribeRequest.requestID,
            SubscribeErrorCode::INVALID_RANGE,
            "range is no longer available"});
  }

  auto subscriber = forwarder_->addSubscriber(
      downstream.sessionId,
      subscribeRequest,
      objectTap_ ? objectTap_->wrap(std::move(consumer)) : std::move(consumer));
  if (!subscriber) {
    return folly::makeUnexpected(
        SubscribeError{
            subscribeRequest.requestID,
            SubscribeErrorCode::INTERNAL_ERROR,
            "failed to add subscriber"});
  }
  return std::make_shared<DownstreamSubscriptionHandle>(
      std::move(subscriber), weak_from_this());
}

folly::coro::movable_task<folly::Unit>
MoQProxyTrack::awaitUpstreamSubscription() {
  auto self = shared_from_this();
  co_return co_await upstreamSubscriptionReadyPromise_.getFuture();
}

std::shared_ptr<MoQProxyTrack::SharedFetchState>
MoQProxyTrack::saveJoiningFetchForUpstream(
    Fetch upstreamFetch,
    std::shared_ptr<FetchConsumer> consumer) {
  if (joiningFetchRequest_) {
    return nullptr;
  }
  joiningFetchRequest_ = std::move(upstreamFetch);
  joiningFetchConsumer_ = std::move(consumer);
  joiningFetchExposed_ = false;
  joiningFetchStatus_ = std::make_shared<SharedFetchState>();
  return joiningFetchStatus_;
}

void MoQProxyTrack::trySendJoiningFetchToCurrentUpstream() {
  if (!joiningFetchRequest_ || !upstream_.session ||
      (joiningFetchStatus_ && joiningFetchStatus_->accepted.isFulfilled()) ||
      (joiningFetchAttempt_ && joiningFetchAttempt_->id == upstreamAttempt_)) {
    return;
  }
  auto version = upstream_.session->getNegotiatedVersion();
  if (useFillFetch(version)) {
    return;
  }
  joiningFetchAttempt_.emplace(UpstreamJoiningFetchAttempt{});
  joiningFetchAttempt_->id = upstreamAttempt_;
  auto attempt = upstreamAttempt_;
  auto session = upstream_.session;
  auto cancellation = joiningFetchAttempt_->cancellation.getToken();
  auto fetch = *joiningFetchRequest_;
  joiningFetchAttempt_->writer = std::make_shared<MoQFetchCacheWriter>(
      cache_, [](bool) {}, fetch.groupOrder);
  auto writer = joiningFetchAttempt_->writer;
  auto consumer = std::make_shared<MoQFetchCacheTee>(
      writer,
      joiningFetchConsumer_,
      [weak = weak_from_this(), attempt] {
        if (auto self = weak.lock()) {
          self->joiningFetchFinished(attempt);
        }
      },
      [weak = weak_from_this(), attempt](bool exposesResponse) {
        auto self = weak.lock();
        if (!self || !self->joiningFetchAttempt_ ||
            self->joiningFetchAttempt_->id != attempt ||
            self->joiningFetchAttempt_->finished) {
          return false;
        }
        self->joiningFetchExposed_ |= exposesResponse;
        return true;
      });
  auto timing = std::make_shared<MoQProxyFetchConsumer>(
      std::move(consumer), statsCallback_, clock_);
  joiningFetchAttempt_->consumer = timing;
  auto executor = session->getExecutor();
  auto fetchTask = [](std::shared_ptr<MoQProxyTrack> self,
                      uint64_t attempt,
                      std::shared_ptr<MoQSession> session,
                      Fetch fetch,
                      std::shared_ptr<MoQProxyFetchConsumer> timing)
      -> folly::coro::movable_task<void> {
    timing->startTimeToFirstObject();
    auto result = co_await folly::coro::co_awaitTry(
        session->fetch(std::move(fetch), timing));
    if (result.hasException()) {
      timing->detach();
      self->joiningFetchFailed(
          attempt,
          FetchError{
              RequestID(0),
              FetchErrorCode::INTERNAL_ERROR,
              result.exception().what().toStdString()});
      co_return;
    }
    if (result->hasError()) {
      timing->detach();
      auto error = std::move(result->error());
      error.requestID = RequestID(0);
      self->joiningFetchFailed(attempt, std::move(error));
      co_return;
    }
    if (!result->value()) {
      timing->detach();
      self->joiningFetchFailed(
          attempt,
          FetchError{
              RequestID(0),
              FetchErrorCode::INTERNAL_ERROR,
              "upstream returned a null joining FETCH handle"});
      co_return;
    }
    self->joiningFetchAccepted(attempt, std::move(result->value()));
  }(shared_from_this(),
      attempt,
      std::move(session),
      std::move(fetch),
      std::move(timing));
  folly::coro::co_withExecutor(
      std::move(executor),
      folly::coro::co_withCancellation(cancellation, std::move(fetchTask)))
      .start();
}

void MoQProxyTrack::cancelJoiningFetch(
    const std::shared_ptr<SharedFetchState>& fetch) {
  if (fetch != joiningFetchStatus_) {
    return;
  }
  joiningFetchRequest_.reset();
  cancelJoiningFetchAttempt(upstreamAttempt_);
  joiningFetchConsumer_.reset();
  failJoiningFetch(
      FetchError{RequestID(0), FetchErrorCode::CANCELLED, "fetch cancelled"});
}

void MoQProxyTrack::joiningFetchAccepted(
    uint64_t attempt,
    std::shared_ptr<Publisher::FetchHandle> handle) {
  if (!joiningFetchAttempt_ || joiningFetchAttempt_->id != attempt) {
    handle->fetchCancel();
    return;
  }
  joiningFetchAttempt_->handle = std::move(handle);
  resolveJoiningFetchAttempt(attempt);
}

void MoQProxyTrack::joiningFetchFailed(uint64_t attempt, FetchError error) {
  if (!joiningFetchAttempt_ || joiningFetchAttempt_->id != attempt) {
    return;
  }
  joiningFetchAttempt_->error = std::move(error);
  joiningFetchAttempt_->finished = true;
  joiningFetchAttempt_->writer->invalidate();
  resolveJoiningFetchAttempt(attempt);
}

void MoQProxyTrack::joiningFetchFinished(uint64_t attempt) {
  if (!joiningFetchAttempt_ || joiningFetchAttempt_->id != attempt) {
    return;
  }
  joiningFetchAttempt_->finished = true;
  resolveJoiningFetchAttempt(attempt);
}

void MoQProxyTrack::resolveJoiningFetchAttempt(uint64_t attempt) {
  if (!joiningFetchStatus_ || !joiningFetchAttempt_ ||
      joiningFetchAttempt_->id != attempt ||
      !joiningFetchAttempt_->subscriptionAccepted) {
    return;
  }
  auto& status = *joiningFetchStatus_;
  auto& operation = *joiningFetchAttempt_;
  if (!status.accepted.isFulfilled()) {
    if (operation.error) {
      status.error = operation.error;
    } else if (operation.handle) {
      status.fetchOk = operation.handle->fetchOk();
      status.fetchHandle = operation.handle;
      status.session = upstream_.session;
      auto range = resolveJoiningFetchRange(
          std::get<moxygen::JoiningFetch>(joiningFetchRequest_->args),
          upstreamLargest_,
          operation.handle->fetchOk().endLocation);
      if (range.hasValue()) {
        status.range = std::move(range.value());
      } else {
        status.error = std::move(range.error());
      }
    } else {
      return;
    }
    status.accepted.setValue(folly::unit);
    if (status.range) {
      (void)operation.writer->setRange(status.range->start, status.range->end);
    }
    if (status.error) {
      if (auto consumer = operation.consumer.lock()) {
        consumer->detach();
      }
      if (auto handle = std::exchange(operation.handle, nullptr)) {
        handle->fetchCancel();
      }
      operation.writer->invalidate();
      operation.finished = true;
    }
  }
  if (status.finished.isFulfilled() || !operation.finished) {
    return;
  }
  status.finished.setValue(folly::unit);
  operation.handle.reset();
  joiningFetchConsumer_.reset();
}

void MoQProxyTrack::cancelJoiningFetchAttempt(uint64_t attempt) {
  if (!joiningFetchAttempt_ || joiningFetchAttempt_->id != attempt) {
    return;
  }
  if (auto consumer = joiningFetchAttempt_->consumer.lock()) {
    consumer->detach();
  }
  joiningFetchAttempt_->finished = true;
  joiningFetchAttempt_->cancellation.requestCancellation();
  if (auto handle = std::exchange(joiningFetchAttempt_->handle, nullptr)) {
    handle->fetchCancel();
  }
  joiningFetchAttempt_->writer->abort();
  joiningFetchAttempt_.reset();
}

void MoQProxyTrack::failJoiningFetch(FetchError error) {
  if (!joiningFetchStatus_) {
    return;
  }
  if (joiningFetchAttempt_) {
    if (auto consumer = joiningFetchAttempt_->consumer.lock()) {
      consumer->detach();
    }
    joiningFetchAttempt_->cancellation.requestCancellation();
    if (auto handle = std::exchange(joiningFetchAttempt_->handle, nullptr)) {
      handle->fetchCancel();
    }
    joiningFetchAttempt_->writer->abort();
  }
  if (!joiningFetchStatus_->accepted.isFulfilled()) {
    joiningFetchStatus_->error = std::move(error);
    joiningFetchStatus_->accepted.setValue(folly::unit);
  }
  if (!joiningFetchStatus_->finished.isFulfilled()) {
    joiningFetchStatus_->finished.setValue(folly::unit);
  }
}

folly::coro::now_task<MoQProxyTrack::UpstreamEstablishmentResult>
MoQProxyTrack::establishUpstream(
    const SubscribeRequest& subscribeRequest,
    DownstreamPeer downstream,
    folly::CancellationToken cancelled) {
  auto self = shared_from_this();
  cancelled = folly::cancellation_token_merge(
      cancelled, co_await folly::coro::co_current_cancellation_token);
  // What the SUBSCRIBE starts can last as long as the subscription, and would
  // keep the session of the request context it started in.
  folly::RequestContextScopeGuard fresh;
  std::optional<SubscribeError> lastFailure;
  for (size_t providerIndex = 0; providerIndex < upstreamProviders_.size();
       ++providerIndex) {
    const auto& upstreamProvider = upstreamProviders_[providerIndex];
    const bool hasFallbackProvider =
        providerIndex + 1 < upstreamProviders_.size();
    auto result = co_await establishWithProvider(
        upstreamProvider,
        subscribeRequest,
        downstream,
        hasFallbackProvider,
        cancelled,
        lostSessions_);
    if (result.hasValue() && result->recorder->lost()) {
      // Its upstream went away between its SUBSCRIBE_OK and here. What it
      // forwarded stays, so later attempts replace it.
      lostSessions_.push_back(result->session->sessionId());
      result = makeUpstreamFailure(
          subscribeRequest,
          SubscribeErrorCode::GOING_AWAY,
          "upstream went away while establishing the subscription");
    }
    if (result.hasValue() || cancelled.isCancellationRequested() ||
        (joiningFetchExposed_ && state_ == State::CONNECTING)) {
      co_return result;
    }
    lastFailure = std::move(result.error());
  }
  XCHECK(lastFailure) << "a proxy track has at least one upstream provider";
  co_return folly::makeUnexpected(std::move(*lastFailure));
}

void MoQProxyTrack::adoptFirstUpstream(UpstreamAttempt attempt) {
  XDCHECK(state_ == State::CONNECTING);
  const auto& subscribeOk = attempt.handle->subscribeOk();
  upstreamLargest_ = subscribeOk.largest;
  if (subscribeOk.largest) {
    forwarder_->updateLargest(
        subscribeOk.largest->group, subscribeOk.largest->object);
  }
  if (objectTap_) {
    objectTap_->onUpstreamExtensions(subscribeOk.extensions);
    forwarder_->setExtensions(
        objectTap_->downstreamExtensions(subscribeOk.extensions));
  } else {
    forwarder_->setExtensions(subscribeOk.extensions);
  }
  upstream_ = std::move(attempt);
  const bool joiningUnavailable = joiningFetchRequest_ && !joiningFetchAttempt_;
  setLargestObjectForPendingSubscribers();
  state_ = State::READY;
  if (joiningUnavailable) {
    joiningFetchRequest_.reset();
    failJoiningFetch(
        FetchError{
            RequestID(0),
            FetchErrorCode::NOT_SUPPORTED,
            "upstream does not support joining FETCH"});
  } else if (
      joiningFetchAttempt_ && joiningFetchAttempt_->id == upstreamAttempt_) {
    joiningFetchAttempt_->subscriptionAccepted = true;
    resolveJoiningFetchAttempt(upstreamAttempt_);
  }
  completeUpstreamEstablishment(std::nullopt);
}

folly::coro::now_task<MoQProxyTrack::UpstreamEstablishmentResult>
MoQProxyTrack::establishWithProvider(
    std::shared_ptr<MoQUpstreamProvider> upstreamProvider,
    const SubscribeRequest& subscribeRequest,
    DownstreamPeer downstream,
    bool hasFallbackProvider,
    folly::CancellationToken cancelled,
    std::vector<SessionId> lostSessions) {
  // The provider and the SUBSCRIBE stop early once the track stops waiting.
  const auto stopWaiting = folly::cancellation_token_merge(
      cancelled, co_await folly::coro::co_current_cancellation_token);
  auto sessionResult = co_await folly::coro::co_awaitTry(
      folly::coro::co_withCancellation(
          stopWaiting,
          upstreamProvider->getSession(
              fullTrackName_, subscribeRequest.params, hasFallbackProvider)));
  if (cancelled.isCancellationRequested()) {
    co_return makeUpstreamFailure(
        subscribeRequest,
        SubscribeErrorCode::CANCELLED,
        "proxy track closed while establishing the upstream");
  }
  if (sessionResult.hasException()) {
    co_return makeUpstreamFailure(
        subscribeRequest,
        SubscribeErrorCode::GOING_AWAY,
        fmt::format(
            "upstream session failed: {}",
            sessionResult.exception().what().toStdString()));
  }
  if (sessionResult->hasError()) {
    co_return makeUpstreamFailure(
        subscribeRequest,
        SubscribeErrorCode::GOING_AWAY,
        fmt::format(
            "upstream session failed: {}", sessionResult->error().message));
  }

  auto upstreamSession = std::move(sessionResult->value());
  if (!upstreamSession) {
    co_return makeUpstreamFailure(
        subscribeRequest, "upstream provider returned a null session");
  }
  if (upstreamSession->sessionId() == downstream.sessionId) {
    co_return makeUpstreamFailure(
        subscribeRequest, "upstream and downstream sessions are the same");
  }
  if (std::find(
          lostSessions.begin(),
          lostSessions.end(),
          upstreamSession->sessionId()) != lostSessions.end()) {
    co_return makeUpstreamFailure(
        subscribeRequest,
        "upstream provider returned the session of a lost upstream");
  }

  // One recorder per attempt, so a failed attempt's late callbacks can be
  // cut off without touching the next one.
  auto recorder = std::make_shared<Recorder>(
      forwarder_, cache_, weak_from_this(), objectTap_);
  // Watched before subscribing, so a GOAWAY that arrives while the SUBSCRIBE
  // is in flight still reaches the track.
  establishingGoawayWatch_ = goaways_->watch(
      *upstreamSession,
      [weakRecorder = std::weak_ptr<Recorder>(recorder)](const Goaway& goaway) {
        if (auto recorder = weakRecorder.lock()) {
          recorder->receiveGoaway(goaway);
        }
      });
  // Only the first subscription sends the joining FETCH saved for it, so only
  // it stands in as the upstream while it subscribes.
  const bool first = state_ == State::CONNECTING;
  uint64_t attempt = 0;
  if (first) {
    upstream_.session = upstreamSession;
    attempt = ++upstreamAttempt_;
  }

  auto upstreamRequest = subscribeRequest;
  upstreamRequest.priority = kDefaultPriority;
  upstreamRequest.groupOrder.reset();
  const bool replacement = !lostSessions.empty();
  upstreamRequest.filter = LocationFilter::nextObject();
  // The upstream subscription is shared, so the fill stays off it.
  upstreamRequest.fill.reset();
  upstreamRequest.forward = forwarder_->numForwardingSubscribers() > 0;

  const bool upstreamDraft18 = marksFirstObject(*upstreamSession);
  if (getDraftMajorVersion(downstream.version) >= 18 || upstreamDraft18) {
    // TrackRequestParamKey::RENDEZVOUS_TIMEOUT changes meaning across
    // versions. The rendezvous timeout was introduced in draft 18, and isn't
    // propagated end-to-end (it's one hop only). In versions below 18,
    // TrackRequestParamKey::RENDEZVOUS_TIMEOUT means MAX_CACHE_DURATION.
    upstreamRequest.params.eraseAllParamsOfType(
        TrackRequestParamKey::RENDEZVOUS_TIMEOUT);
  }

  if (graceful_) {
    XDCHECK(!graceful_->arbiter->split());
    recorder->replaceUpstream(graceful_->arbiter, upstreamDraft18);
  } else if (replacement) {
    recorder->replaceUpstream(arbiterAfterForwarded(), upstreamDraft18);
  }
  auto abandonAttempt =
      folly::makeGuard([this, recorder, replacement, first, attempt] {
        if (first) {
          cancelJoiningFetchAttempt(attempt);
        }
        establishingGoawayWatch_.reset();
        recorder->disable();
        if (first && upstreamAttempt_ == attempt) {
          upstream_.session.reset();
        }
        // A replacement adds to what the track already forwarded and cached.
        if (cache_ && !replacement) {
          cache_->clear();
        }
        onReplacementGone(*recorder);
      });
  recorder->startTimeToFirstObject();
  auto subscribeTask = folly::coro::co_withCancellation(
      stopWaiting,
      upstreamSession->subscribe(std::move(upstreamRequest), recorder));
  folly::Try<Publisher::SubscribeResult> subscribeResult;
  if (first && joiningFetchRequest_) {
    auto subscribeFuture =
        folly::coro::co_withExecutor(
            upstreamSession->getExecutor(), std::move(subscribeTask))
            .start();
    trySendJoiningFetchToCurrentUpstream();
    subscribeResult =
        co_await folly::coro::co_awaitTry(std::move(subscribeFuture));
  } else {
    subscribeResult =
        co_await folly::coro::co_awaitTry(std::move(subscribeTask));
  }
  if (cancelled.isCancellationRequested()) {
    if (subscribeResult.hasValue() && subscribeResult->hasValue()) {
      if (auto handle = std::move(subscribeResult->value())) {
        handle->unsubscribe();
      }
    }
    co_return makeUpstreamFailure(
        subscribeRequest,
        SubscribeErrorCode::CANCELLED,
        "proxy track closed while establishing the subscription");
  }
  if (subscribeResult.hasException()) {
    co_return makeUpstreamFailure(
        subscribeRequest,
        SubscribeErrorCode::GOING_AWAY,
        fmt::format(
            "upstream subscribe failed: {}",
            subscribeResult.exception().what().toStdString()));
  }
  if (subscribeResult->hasError()) {
    const auto& error = subscribeResult->error();
    co_return folly::makeUnexpected(
        SubscribeError{
            subscribeRequest.requestID,
            error.errorCode,
            fmt::format("upstream subscribe failed: {}", error.reasonPhrase),
            error.retryInterval});
  }

  auto upstreamHandle = std::move(subscribeResult->value());
  if (!upstreamHandle || !upstreamHandle->hasSubscribeOk()) {
    co_return makeUpstreamFailure(
        subscribeRequest, "upstream subscribe returned an invalid handle");
  }

  abandonAttempt.dismiss();
  co_return UpstreamAttempt{
      .session = std::move(upstreamSession),
      .handle = std::move(upstreamHandle),
      .recorder = std::move(recorder),
      .goawayWatch = std::move(establishingGoawayWatch_),
  };
}

void MoQProxyTrack::setLargestObjectForPendingSubscribers() {
  for (auto& pending : pendingSubscribers_) {
    if (auto handle = pending.lock()) {
      handle->setLargestObject(upstreamLargest_);
    }
  }
  pendingSubscribers_.clear();
}

SubscribeError MoQProxyTrack::makeSubscribeError(
    RequestID requestID,
    const UpstreamEstablishmentFailure& failure) const {
  return SubscribeError{
      requestID,
      failure.errorCode,
      failure.reasonPhrase,
      failure.retryInterval};
}

void MoQProxyTrack::completeUpstreamEstablishment(
    std::optional<UpstreamEstablishmentFailure> failure) {
  if (upstreamSubscriptionPromiseResolved_) {
    return;
  }
  if (failure) {
    joiningFetchRequest_.reset();
    failJoiningFetch(
        FetchError{
            RequestID(0),
            failure->errorCode,
            failure->reasonPhrase,
            failure->retryInterval});
    pendingSubscribers_.clear();
  }
  upstreamSubscriptionPromiseResolved_ = true;
  upstreamSubscriptionFailure_ = std::move(failure);
  upstreamSubscriptionReadyPromise_.setValue(folly::unit);
}

void MoQProxyTrack::onForwarderEmpty() {
  if (state_ == State::CONNECTING) {
    completeUpstreamEstablishment(
        UpstreamEstablishmentFailure{
            SubscribeErrorCode::CANCELLED,
            "proxy track became empty while establishing the upstream"});
  }
  state_ = State::CLOSED;
  cancelEstablishment();
  stopCaching();
  if (auto handle = std::move(upstream_.handle)) {
    handle->unsubscribe();
  }
  upstream_.goawayWatch.reset();
  upstream_.session.reset();
  notifyNoSubscribers();
}

void MoQProxyTrack::cancelEstablishment() {
  establishing_.requestCancellation();
  establishingGoawayWatch_.reset();
  switchDeadline_.requestCancellation();
  if (std::exchange(switchStartedAt_, std::nullopt)) {
    switchStats_->recordLostSwitchStopped();
  }
  endGracefulSwitch();
  onSwitchProgress();
}

void MoQProxyTrack::onUpstreamPublishDone() {
  viewersEnded_ = true;
  // Unless replay was cancelled, received data can still serve a joining
  // FETCH, and a miss still needs this upstream for history.
  upstream_.handle.reset();
  upstream_.goawayWatch.reset();
  lostUpstream_.reset();
  // An attempt being established ended the track, the switch gave up, or a
  // replacement ended the track before the switch completed.
  cancelEstablishment();
  if (state_ == State::CONNECTING) {
    // The upstream ended the attempt before the track resumed with its
    // SUBSCRIBE_OK.
    completeUpstreamEstablishment(
        UpstreamEstablishmentFailure{
            SubscribeErrorCode::DOES_NOT_EXIST,
            "upstream ended while establishing the subscription"});
  }
  if (state_ != State::CLOSED) {
    state_ = State::DRAINING;
  }
}

// Its Recorder remembers the GOAWAY, so an attempt the track hasn't adopted
// yet is switched from once it is.
void MoQProxyTrack::onUpstreamGoaway(
    const Recorder& recorder,
    const Goaway& goaway) {
  switchStats_->recordUpstreamGoaway();
  XLOG(DBG1) << "Upstream GOAWAY for " << fullTrackName_
             << " timeout=" << goaway.timeout << "ms"
             << (goaway.newSessionUri.empty()
                     ? ""
                     : ", ignoring newSessionUri=" + goaway.newSessionUri);
  if (&recorder == upstream_.recorder.get()) {
    switchIfGoingAway();
  }
}

void MoQProxyTrack::onUpstreamLost(const PublishDone& publishDone) {
  switchStats_->recordUpstreamLost();
  XLOG(DBG1) << "Upstream lost for " << fullTrackName_
             << " status=" << folly::to_underlying(publishDone.statusCode)
             << " reason=" << publishDone.reasonPhrase;
}

folly::Expected<folly::Unit, MoQPublishError> MoQProxyTrack::forwardPublishDone(
    PublishDone done) {
  if (done.statusCode == PublishDoneStatusCode::TRACK_ENDED &&
      (state_ == State::READY || state_ == State::SWITCHING)) {
    trackEndDrain_ = std::make_unique<TrackEndDrain>();
  }
  return forwarder_->publishDone(std::move(done));
}

bool MoQProxyTrack::takeOverUpstreamEnd(
    Recorder& recorder,
    const PublishDone& done) {
  const bool loss = isUpstreamLoss(done.statusCode);
  if (loss) {
    onUpstreamLost(done);
  }
  if (graceful_ && &recorder != upstream_.recorder.get()) {
    // A replacement that hasn't taken over; the old upstream still serves.
    dropReplacement(recorder);
    return true;
  }
  if (done.statusCode == PublishDoneStatusCode::UNAUTHORIZED &&
      cancelReplayOnUnauthorized_ && cancelReplayOnUnauthorized_()) {
    replayStopped_.requestCancellation();
    shutdownCache();
    return false;
  }
  if (!loss) {
    // Once the replacement's first data froze the split, even a stream header,
    // the replacement may own groups old won't deliver. It takes over from the
    // old upstream, delivers the rest of them and ends the track itself.
    if (graceful_ && graceful_->arbiter->split()) {
      if (graceful_->replacement) {
        releaseUpstream();
        promoteReplacement();
        return true;
      }
      // Its SUBSCRIBE is still in flight. Viewers get the old upstream's end
      // only if no replacement is adopted by the deadline.
      if (!graceful_->deadlinePassed) {
        graceful_->oldEnd = done;
        upstream_.handle.reset();
        return true;
      }
    }
    return false;
  }
  if (&recorder == upstream_.recorder.get()) {
    if (state_ != State::READY) {
      return false;
    }
    if (graceful_) {
      return takeOverOldUpstreamLoss(recorder);
    }
    recorder.markLost();
    startLostSwitch(recorder);
    return true;
  }
  if (state_ != State::CONNECTING && state_ != State::SWITCHING) {
    return false;
  }
  // An attempt the track hasn't adopted yet: establishUpstream moves on.
  // Viewers already wait on it once it forwarded data.
  recorder.markLost();
  if (recorder.forwarded()) {
    noteLostUpstream(recorder);
  }
  return true;
}

void MoQProxyTrack::startLostSwitch(const Recorder& lost) {
  state_ = State::SWITCHING;
  noteLostUpstream(lost);
  if (switchStartedAt_) {
    XLOG(DBG1) << "Replacement upstream lost for " << fullTrackName_
               << " before it forwarded data, switching again";
  } else {
    switchStats_->recordLostSwitchStarted();
    XLOG(DBG1) << "Upstream lost for " << fullTrackName_
               << ", switching to a replacement";
    switchStartedAt_ = std::chrono::steady_clock::now();
    lostSessions_.clear();
    switchDeadline_ = folly::CancellationSource();
    runDetached(enforceSwitchDeadline(
        switchOptions_.deadline, switchDeadline_.getToken()));
  }
  lostSessions_.push_back(upstream_.session->sessionId());
  releaseUpstream();
  establishing_ = folly::CancellationSource();
  runDetached(findReplacement(establishing_.getToken()));
}

// Lets go of upstream_, which ended. Subgroups it already opened still
// finish.
void MoQProxyTrack::releaseUpstream() {
  upstream_.recorder.reset();
  upstream_.handle.reset();
  upstream_.goawayWatch.reset();
  upstream_.session.reset();
}

// A gap still open keeps when and how it opened.
void MoQProxyTrack::noteLostUpstream(const Recorder& lost) {
  if (lostUpstream_) {
    return;
  }
  lostUpstream_ = LostUpstream{
      .lostAt = std::chrono::steady_clock::now(),
      .lastGroup = highestForwardedGroup(),
      .afterGoaway = lost.wentAway()};
}

// A MoQ executor's own keep-alive token doesn't keep it alive; the one it
// hands out can.
folly::Executor::KeepAlive<> MoQProxyTrack::switchExecutor() const {
  if (auto* moqExecutor = dynamic_cast<MoQExecutor*>(executor_)) {
    return moqExecutor->getKeepAlive();
  }
  return folly::getKeepAliveToken(executor_);
}

// A task holds the track only once it runs, so the wrapper holds it from now.
void MoQProxyTrack::runDetached(folly::coro::movable_task<void> task) {
  folly::coro::co_withExecutor(
      switchExecutor(),
      folly::coro::co_invoke(
          [self = shared_from_this(), task = std::move(task)]() mutable
              -> folly::coro::movable_task<void> { co_await std::move(task); }))
      .start();
}

// Runs until a replacement is adopted, or the switch stops.
folly::coro::movable_task<void> MoQProxyTrack::findReplacement(
    folly::CancellationToken cancelled) {
  for (auto backoff = switchOptions_.retryBackoff;;
       backoff = std::min(backoff * 2, switchOptions_.maxRetryBackoff)) {
    auto attempt =
        co_await establishUpstream(*upstreamRequest_, upstreamPeer_, cancelled);
    if (attempt.hasValue()) {
      adoptReplacement(std::move(attempt.value()));
      co_return;
    }
    co_await folly::coro::co_awaitTry(
        folly::coro::co_withCancellation(
            cancelled,
            folly::coro::sleep(jittered(backoff), timekeeper_.get())));
    if (cancelled.isCancellationRequested()) {
      co_return;
    }
  }
}

// Runs on the track's executor, like adoption, so a switch either completes
// or fails.
folly::coro::movable_task<void> MoQProxyTrack::enforceSwitchDeadline(
    std::chrono::milliseconds deadline,
    folly::CancellationToken stopped) {
  co_await folly::coro::co_awaitTry(
      folly::coro::co_withCancellation(
          stopped, folly::coro::sleep(deadline, timekeeper_.get())));
  if (stopped.isCancellationRequested()) {
    co_return;
  }
  if (graceful_) {
    onGracefulDeadline();
  } else if (state_ == State::READY && hasNothingNewer(upstream_)) {
    completeSwitch();
  } else {
    failSwitch();
  }
}

bool MoQProxyTrack::hasNothingNewer(const UpstreamAttempt& attempt) const {
  const auto& arbiter = attempt.recorder->arbiter();
  if (!attempt.handle || attempt.recorder->forwarded() ||
      (arbiter && arbiter->replacementRefused())) {
    return false;
  }
  if (forwarder_->numForwardingSubscribers() == 0) {
    return true;
  }
  const auto& largest = attempt.handle->subscribeOk().largest;
  const auto highest = highestForwardedGroup();
  return largest ? highest == largest->group : !highest;
}

// The observer learns what the upstream that replaced the first says about the
// track; downstream subscriptions keep what they were told.
void MoQProxyTrack::noteUpstreamExtensions() {
  if (objectTap_ && upstream_.handle) {
    objectTap_->onUpstreamExtensions(
        upstream_.handle->subscribeOk().extensions);
  }
}

void MoQProxyTrack::adoptReplacement(UpstreamAttempt attempt) {
  if (graceful_) {
    holdReplacement(std::move(attempt));
    return;
  }
  XDCHECK(state_ == State::SWITCHING);
  upstream_ = std::move(attempt);
  noteUpstreamExtensions();
  state_ = State::READY;
  onSwitchProgress();
  if (upstream_.recorder->resumed()) {
    // A gap noted after it resumed, once a graceful switch became a lost one,
    // can't be measured from its first group.
    lostUpstream_.reset();
    completeSwitch();
  }
}

void MoQProxyTrack::completeSwitch() {
  if (!switchStartedAt_) {
    return;
  }
  switchStats_->recordLostSwitchCompleted(
      millisecondsSince(*std::exchange(switchStartedAt_, std::nullopt)));
  switchDeadline_.requestCancellation();
  onSwitchProgress();
  switchIfGoingAway();
}

void MoQProxyTrack::failSwitch() {
  switchStats_->recordLostSwitchFailed();
  XLOG_EVERY_MS(WARN, 1000)
      << "No replacement upstream forwarded data for a track by the deadline";
  XLOG(DBG1) << "No replacement upstream forwarded data for " << fullTrackName_
             << " by the switch deadline";
  switchStartedAt_.reset();
  cancelEstablishment();
  // A replacement the track adopted that never forwarded anything.
  if (auto recorder = std::move(upstream_.recorder)) {
    recorder->disable();
  }
  if (auto handle = std::move(upstream_.handle)) {
    handle->unsubscribe();
  }
  upstream_.goawayWatch.reset();
  upstream_.session.reset();
  forwarder_->publishDone(
      PublishDone{
          RequestID(0),
          PublishDoneStatusCode::GOING_AWAY,
          0,
          "no replacement upstream"});
}

// For a replacement of an upstream that ended: it takes only the groups after
// the last the track forwarded.
std::shared_ptr<MoQUpstreamHandoffArbiter>
MoQProxyTrack::arbiterAfterForwarded() const {
  auto arbiter = std::make_shared<MoQUpstreamHandoffArbiter>(
      MoQUpstreamHandoffArbiter::OldProgress{
          .highestGroup = highestForwardedGroup()});
  arbiter->onOldEnded();
  return arbiter;
}

void MoQProxyTrack::unsubscribe(UpstreamAttempt attempt) {
  attempt.recorder->disable();
  if (attempt.handle) {
    attempt.handle->unsubscribe();
  }
}

// From an upstream that went away, also while its SUBSCRIBE was in flight,
// before the track adopted it. One switch per upstream, after any lost switch
// completes.
void MoQProxyTrack::switchIfGoingAway() {
  if (state_ != State::READY || graceful_ || switchStartedAt_ ||
      !upstream_.recorder) {
    return;
  }
  if (const auto& received = upstream_.recorder->receivedGoaway()) {
    startGracefulSwitch(received->goaway, received->receivedAt);
  }
}

// The start delay and deadline run from the GOAWAY's arrival. With no time
// left, the track waits for the upstream to go and switches from it then.
void MoQProxyTrack::startGracefulSwitch(
    const Goaway& goaway,
    std::chrono::steady_clock::time_point receivedAt) {
  const auto timeout = goawayTimeout(goaway);
  const auto elapsed = millisecondsSince(receivedAt);
  auto remaining = [elapsed](std::chrono::milliseconds wait) {
    return std::max(wait - elapsed, std::chrono::milliseconds(0));
  };
  const auto deadline = remaining(
      timeout ? std::min(switchOptions_.deadline, *timeout)
              : switchOptions_.deadline);
  if (deadline.count() == 0) {
    return;
  }
  const auto delay = remaining(startDelay(timeout));
  switchStats_->recordGracefulSwitchStarted();
  auto arbiter = std::make_shared<MoQUpstreamHandoffArbiter>(
      upstream_.recorder->progress(highestForwardedGroup()));
  upstream_.recorder->handOver(arbiter);
  graceful_ = GracefulSwitch{
      .arbiter = std::move(arbiter),
      .startedAt = std::chrono::steady_clock::now(),
      .expiresAt =
          timeout ? std::optional(receivedAt + *timeout) : std::nullopt};
  lostSessions_ = {upstream_.session->sessionId()};
  XLOG(DBG1) << "Upstream of " << fullTrackName_
             << " is going away, looking for a replacement in " << delay.count()
             << "ms, for " << deadline.count() << "ms";
  switchDeadline_ = folly::CancellationSource();
  runDetached(enforceSwitchDeadline(deadline, switchDeadline_.getToken()));
  establishing_ = folly::CancellationSource();
  startDelay_ = folly::CancellationSource();
  runDetached(findReplacementAfter(
      delay, establishing_.getToken(), startDelay_.getToken()));
}

// Up to a quarter of the GOAWAY's timeout, and at most maxStartDelay.
std::chrono::milliseconds MoQProxyTrack::startDelay(
    std::optional<std::chrono::milliseconds> timeout) {
  auto longest = switchOptions_.maxStartDelay;
  if (timeout) {
    longest = std::min(longest, *timeout / 4);
  }
  std::uniform_int_distribution<std::chrono::milliseconds::rep> delay(
      0, longest.count());
  return std::chrono::milliseconds(delay(*random_));
}

folly::coro::movable_task<void> MoQProxyTrack::findReplacementAfter(
    std::chrono::milliseconds delay,
    folly::CancellationToken cancelled,
    folly::CancellationToken skipDelay) {
  if (delay.count() > 0) {
    co_await folly::coro::co_awaitTry(
        folly::coro::co_withCancellation(
            folly::cancellation_token_merge(cancelled, skipDelay),
            folly::coro::sleep(delay, timekeeper_.get())));
  }
  if (cancelled.isCancellationRequested()) {
    co_return;
  }
  co_await findReplacement(std::move(cancelled));
}

void MoQProxyTrack::holdReplacement(UpstreamAttempt attempt) {
  graceful_->replacement = std::move(attempt);
  if (graceful_->oldEnd) {
    releaseUpstream();
    promoteReplacement();
    return;
  }
  onSwitchProgress();
  checkHandoff();
}

void MoQProxyTrack::onHandoverProgress(const Recorder& old) {
  if (graceful_ && &old == upstream_.recorder.get()) {
    checkHandoff();
  }
}

// The track lets the old upstream go once it has stayed caught up with the
// adopted replacement, which has forwarded an object, for the reorder grace,
// or once the tail timer that object starts runs out. On a quiet track neither
// sends anything, and old goes once that has lasted the reorder grace.
void MoQProxyTrack::checkHandoff() {
  bool caughtUp = false;
  if (replacementReady()) {
    startTail();
    caughtUp = graceful_->arbiter->oldCaughtUp();
  } else {
    caughtUp = quietHandoffReady();
  }
  auto& grace = graceful_->grace;
  if (!caughtUp) {
    if (grace) {
      grace->requestCancellation();
      grace.reset();
    }
    return;
  }
  if (grace) {
    return;
  }
  grace.emplace();
  runDetached(
      handOverAfterGrace(upstream_.recorder->objects(), grace->getToken()));
}

bool MoQProxyTrack::replacementReady() const {
  return graceful_->replacement && graceful_->replacement->recorder->resumed();
}

bool MoQProxyTrack::quietHandoffReady() const {
  // Refused replacement data leaves its group to old, which may still deliver
  // the rest of it.
  if (!graceful_->replacement || !hasNothingNewer(*graceful_->replacement) ||
      !graceful_->arbiter->oldUnfinishedGroups().empty()) {
    return false;
  }
  // The replacement then sends exactly what follows what viewers have.
  return graceful_->replacement->handle->subscribeOk().largest ==
      forwarder_->largest();
}

// On a quiet track, an object from the old upstream starts the grace afresh,
// since more of its group may follow.
folly::coro::movable_task<void> MoQProxyTrack::handOverAfterGrace(
    uint64_t seen,
    folly::CancellationToken stopped) {
  for (;;) {
    co_await folly::coro::co_awaitTry(
        folly::coro::co_withCancellation(
            stopped,
            folly::coro::sleep(
                switchOptions_.reorderGrace, timekeeper_.get())));
    if (stopped.isCancellationRequested()) {
      co_return;
    }
    const auto objects = upstream_.recorder->objects();
    if (replacementReady() || objects == seen) {
      break;
    }
    seen = objects;
  }
  // It has no group left open, so this resets none of the viewers' streams.
  // A quiet replacement goes on from the track's Largest, in its group.
  const bool quiet = !replacementReady();
  unsubscribe(std::exchange(upstream_, {}));
  promoteReplacement(quiet ? highestForwardedGroup() : std::nullopt);
}

// The old upstream is gone, so the replacement owns every group after it, and
// continuedGroup if given.
void MoQProxyTrack::promoteReplacement(std::optional<uint64_t> continuedGroup) {
  auto graceful = std::move(*std::exchange(graceful_, std::nullopt));
  if (graceful.grace) {
    graceful.grace->requestCancellation();
  }
  if (graceful.tail) {
    graceful.tail->requestCancellation();
  }
  graceful.arbiter->onOldEnded(continuedGroup);
  upstream_ = std::move(*graceful.replacement);
  noteUpstreamExtensions();
  switchStats_->recordGracefulSwitchCompleted(
      millisecondsSince(graceful.startedAt));
  countHandoff(*graceful.arbiter);
  lostSessions_.clear();
  switchDeadline_.requestCancellation();
  XLOG(DBG1) << "Upstream of " << fullTrackName_
             << " handed over to its replacement";
  onSwitchProgress();
  switchIfGoingAway();
}

void MoQProxyTrack::countHandoff(const MoQUpstreamHandoffArbiter& arbiter) {
  const auto& split = arbiter.split();
  if (!split) {
    return;
  }
  if (split->oldLastGroup &&
      split->replacementFirstGroup <= *split->oldLastGroup) {
    switchStats_->recordHandoffBehind();
  } else if (arbiter.highestOldGroup() != split->oldLastGroup) {
    switchStats_->recordHandoffAhead();
  } else {
    switchStats_->recordHandoffEqual();
  }
}

// Stops looking. The old upstream serves until it goes, and viewers then get
// GOING_AWAY, or they now get the end it already sent.
void MoQProxyTrack::onGracefulDeadline() {
  graceful_->deadlinePassed = true;
  onSwitchProgress();
  if (graceful_->replacement) {
    return;
  }
  switchStats_->recordGracefulSwitchFailed();
  graceful_->failed = true;
  XLOG_EVERY_MS(WARN, 1000)
      << "No replacement for a track's upstream going away by the deadline";
  XLOG(DBG1) << "No replacement upstream for " << fullTrackName_
             << " by the switch deadline, keeping the one going away";
  auto oldEnd = std::exchange(graceful_->oldEnd, std::nullopt);
  establishing_.requestCancellation();
  establishingGoawayWatch_.reset();
  if (oldEnd) {
    forwardPublishDone(std::move(*oldEnd));
  }
}

// The old upstream of a graceful switch was lost before it caught up. Unless
// an adopted replacement has forwarded an object, the switch carries on as a
// lost one, with the replacement or the attempt in flight, no start delay and
// the deadline it had, or a new one if that passed while a replacement waited.
bool MoQProxyTrack::takeOverOldUpstreamLoss(Recorder& old) {
  auto held = std::exchange(graceful_->replacement, std::nullopt);
  const bool deadlinePassed = graceful_->deadlinePassed;
  if (!held && deadlinePassed) {
    return false;
  }
  old.markLost();
  if (!graceful_->arbiter->oldCaughtUp()) {
    switchStats_->recordLostCutoff(unfinishedGroupCount());
  }
  graceful_->arbiter->onOldEnded();
  if (held && held->recorder->resumed()) {
    graceful_->replacement = std::move(held);
    releaseUpstream();
    promoteReplacement();
    return true;
  }
  endGracefulSwitch();
  state_ = State::SWITCHING;
  switchStats_->recordLostSwitchStarted();
  switchStartedAt_ = std::chrono::steady_clock::now();
  noteLostUpstream(old);
  releaseUpstream();
  startDelay_.requestCancellation();
  XLOG(DBG1) << "Upstream of " << fullTrackName_
             << " lost before a replacement took over";
  if (held) {
    if (deadlinePassed) {
      switchDeadline_ = folly::CancellationSource();
      runDetached(enforceSwitchDeadline(
          switchOptions_.deadline, switchDeadline_.getToken()));
    }
    adoptReplacement(std::move(*held));
  }
  return true;
}

// Its groups still open, or cut short since the switch started.
uint64_t MoQProxyTrack::unfinishedGroupCount() const {
  auto unfinished = graceful_->arbiter->oldUnfinishedGroups();
  const auto& cut = upstream_.recorder->cutGroups();
  unfinished.insert(cut.begin(), cut.end());
  return unfinished.size();
}

void MoQProxyTrack::onGroupStarted() {
  groupDuration_.onGroupStart(clock_());
}

void MoQProxyTrack::startTail() {
  if (graceful_->tail) {
    return;
  }
  graceful_->tail.emplace();
  runDetached(letGoOfOldAfterTail(tailDuration(), graceful_->tail->getToken()));
}

std::chrono::milliseconds MoQProxyTrack::tailDuration() const {
  auto tail = std::max(
      2 *
          groupDuration_.duration().value_or(
              switchOptions_.defaultGroupDuration),
      switchOptions_.minTail);
  if (graceful_->expiresAt) {
    const auto left = std::chrono::duration_cast<std::chrono::milliseconds>(
        *graceful_->expiresAt - std::chrono::steady_clock::now() -
        switchOptions_.tailMargin);
    tail = std::max(std::min(tail, left), std::chrono::milliseconds(0));
  }
  return tail;
}

// While the reorder grace runs, the old upstream has caught up and is about
// to be handed over; a late stream that stops the grace leaves it to the tail.
folly::coro::movable_task<void> MoQProxyTrack::letGoOfOldAfterTail(
    std::chrono::milliseconds tail,
    folly::CancellationToken stopped) {
  for (auto wait = tail;; wait = switchOptions_.reorderGrace) {
    co_await folly::coro::co_awaitTry(
        folly::coro::co_withCancellation(
            stopped, folly::coro::sleep(wait, timekeeper_.get())));
    if (stopped.isCancellationRequested()) {
      co_return;
    }
    if (!graceful_->grace) {
      break;
    }
  }
  onTailTimer();
}

// The old upstream hasn't caught up in time, so the replacement takes over and
// viewers get the old upstream's unfinished groups cut short. Resetting their
// last streams can end the track, so that comes last.
void MoQProxyTrack::onTailTimer() {
  XDCHECK(replacementReady());
  switchStats_->recordTailCutoff(unfinishedGroupCount());
  XLOG(DBG1) << "Upstream of " << fullTrackName_
             << " didn't catch up with its replacement in time, letting it go";
  auto old = std::exchange(upstream_, {});
  auto recorder = old.recorder;
  unsubscribe(std::move(old));
  promoteReplacement();
  recorder->endOpenSubgroups();
}

// A replacement that ended before it took over. The old upstream still
// serves, so the track looks for another until the deadline.
void MoQProxyTrack::dropReplacement(Recorder& replacement) {
  replacement.markLost();
  onReplacementGone(replacement);
  auto& held = graceful_->replacement;
  if (!held || held->recorder.get() != &replacement) {
    // Still establishing, so establishUpstream moves on.
    return;
  }
  lostSessions_.push_back(held->session->sessionId());
  held.reset();
  if (auto grace = std::exchange(graceful_->grace, std::nullopt)) {
    grace->requestCancellation();
  }
  if (graceful_->deadlinePassed) {
    switchStats_->recordGracefulSwitchFailed();
    graceful_->failed = true;
    return;
  }
  establishing_ = folly::CancellationSource();
  runDetached(findReplacement(establishing_.getToken()));
}

void MoQProxyTrack::onReplacementGone(const Recorder& replacement) {
  if (graceful_ && replacement.arbiter() == graceful_->arbiter &&
      graceful_->arbiter->split()) {
    renewHandoff();
  }
}

// The replacement that froze the split is gone. The old upstream keeps its
// groups and takes back the replacement's after the last group the track
// opened, and splits afresh with the next replacement.
void MoQProxyTrack::renewHandoff() {
  if (auto tail = std::exchange(graceful_->tail, std::nullopt)) {
    tail->requestCancellation();
  }
  auto& old = *upstream_.recorder;
  graceful_->arbiter = std::make_shared<MoQUpstreamHandoffArbiter>(
      graceful_->arbiter->afterReplacementEnded(
          old.progress(highestForwardedGroup())));
  old.handOver(graceful_->arbiter);
}

void MoQProxyTrack::endGracefulSwitch() {
  auto graceful = std::exchange(graceful_, std::nullopt);
  if (!graceful) {
    return;
  }
  if (!graceful->failed) {
    switchStats_->recordGracefulSwitchStopped();
  }
  if (graceful->grace) {
    graceful->grace->requestCancellation();
  }
  if (graceful->tail) {
    graceful->tail->requestCancellation();
  }
  if (graceful->replacement) {
    unsubscribe(std::move(*graceful->replacement));
  }
}

std::chrono::milliseconds MoQProxyTrack::jittered(
    std::chrono::milliseconds delay) {
  std::uniform_real_distribution<double> factor(0.8, 1.2);
  return std::chrono::duration_cast<std::chrono::milliseconds>(
      delay * factor(*random_));
}

std::optional<uint64_t> MoQProxyTrack::highestForwardedGroup() const {
  auto largest = forwarder_->largest();
  return largest ? std::optional<uint64_t>(largest->group) : std::nullopt;
}

void MoQProxyTrack::onReplacementRefused(
    MoQUpstreamHandoffArbiter::Admit admitted,
    bool datagram) {
  if (datagram) {
    switchStats_->recordDatagramRefused();
  } else {
    switchStats_->recordStreamRefused();
  }
  if (admitted == MoQUpstreamHandoffArbiter::Admit::RefuseWithGap) {
    switchStats_->recordMidSubgroupGap();
  }
  if (graceful_) {
    // The track isn't quiet.
    checkHandoff();
  }
}

void MoQProxyTrack::onReplacementResumed(
    const Recorder& recorder,
    uint64_t firstGroup) {
  if (auto lost = std::exchange(lostUpstream_, std::nullopt)) {
    switchStats_->recordLostResumeTime(millisecondsSince(lost->lostAt));
    // The replacement admits only groups after the lost upstream's last.
    const uint64_t groups = lost->lastGroup && firstGroup > *lost->lastGroup
        ? firstGroup - *lost->lastGroup
        : 0;
    if (lost->afterGoaway) {
      switchStats_->recordLateReplacementGap(groups);
    } else {
      switchStats_->recordLostGap(groups);
    }
  }
  if (&recorder == upstream_.recorder.get()) {
    completeSwitch();
  } else if (
      graceful_ && graceful_->replacement &&
      &recorder == graceful_->replacement->recorder.get()) {
    checkHandoff();
  }
}

void MoQProxyTrack::notifyNoSubscribers() {
  if (noSubscribersNotificationSent_) {
    return;
  }
  noSubscribersNotificationSent_ = true;
  if (auto callback = callback_.lock()) {
    callback->onNoSubscribers(this);
  }
}

void MoQProxyTrack::close() {
  if (state_ == State::CLOSED) {
    return;
  }
  auto self = shared_from_this();
  if (state_ == State::CONNECTING) {
    completeUpstreamEstablishment(
        UpstreamEstablishmentFailure{
            SubscribeErrorCode::GOING_AWAY, "proxy track closed"});
  }
  state_ = State::DRAINING;
  cancelEstablishment();
  if (auto drain = std::move(trackEndDrain_)) {
    for (const auto& pending : drain->subscribers) {
      if (auto subscriber = pending.lock()) {
        subscriber->unsubscribe();
      }
    }
  }
  stopCaching();
  if (auto handle = std::move(upstream_.handle)) {
    handle->unsubscribe();
  }
  upstream_.goawayWatch.reset();
  upstream_.session.reset();

  if (forwarder_->empty()) {
    state_ = State::CLOSED;
    notifyNoSubscribers();
    return;
  }
  if (!viewersEnded_) {
    viewersEnded_ = true;
    forwarder_->publishDone(
        PublishDone{
            RequestID(0),
            PublishDoneStatusCode::GOING_AWAY,
            0,
            "proxy track closed"});
  }
}

void MoQProxyTrack::stopCaching() {
  shutdownCache();
  if (auto recorder = std::move(upstream_.recorder)) {
    recorder->disable();
  }
}

void MoQProxyTrack::shutdownCache() {
  auto closed = FetchError{
      RequestID(0), FetchErrorCode::INTERNAL_ERROR, "proxy track closed"};
  joiningFetchRequest_.reset();
  if (auto consumer = std::exchange(joiningFetchConsumer_, nullptr)) {
    consumer->reset(ResetStreamErrorCode::CANCELLED);
  }
  joiningFetchExposed_ = false;
  cancelJoiningFetchAttempt(upstreamAttempt_);
  failJoiningFetch(closed);
  if (cache_) {
    cache_->shutdown();
  }
}

folly::coro::movable_task<std::shared_ptr<MoQSession>>
MoQProxyTrack::awaitUpstreamSession(
    std::vector<std::shared_ptr<MoQSession>> tried) {
  auto untried = [&](const std::shared_ptr<MoQSession>& session) {
    return session &&
        std::find(tried.begin(), tried.end(), session) == tried.end();
  };
  for (;;) {
    if (state_ == State::READY && untried(upstream_.session)) {
      co_return upstream_.session;
    }
    if (graceful_ && graceful_->replacement &&
        untried(graceful_->replacement->session)) {
      co_return graceful_->replacement->session;
    }
    if (!switchRuns()) {
      co_return nullptr;
    }
    co_await switchProgress_.getFuture();
  }
}

// A graceful switch looks for a replacement until its deadline; a lost one
// runs until its replacement forwards data, or it fails.
bool MoQProxyTrack::switchRuns() const {
  if (graceful_) {
    return !graceful_->deadlinePassed;
  }
  return switchStartedAt_.has_value();
}

void MoQProxyTrack::onSwitchProgress() {
  std::exchange(switchProgress_, {}).setValue(folly::unit);
}

folly::Expected<std::optional<MoQProxyTrack::JoiningRange>, FetchError>
MoQProxyTrack::resolveJoiningFetch(
    SessionId downstreamSessionId,
    RequestID fetchRequestID,
    const JoiningFetch& joining) const {
  auto subscriber = forwarder_->findSubscriber(downstreamSessionId);
  if (!subscriber || !joining.joiningRequestID ||
      subscriber->requestID != *joining.joiningRequestID) {
    return folly::makeUnexpected(
        FetchError{
            fetchRequestID,
            FetchErrorCode::INVALID_JOINING_REQUEST_ID,
            "no such subscription on this track"});
  }
  if (!subscriber->shouldForward) {
    return folly::makeUnexpected(
        FetchError{
            fetchRequestID,
            FetchErrorCode::INVALID_RANGE,
            "joining FETCH requires a forwarding subscription"});
  }
  // The saved Joining Location; never the track's current Largest.
  const auto& joiningLocation = subscriber->subscribeOk().largest;
  if (!joiningLocation) {
    if (!upstreamSubscriptionPromiseResolved_) {
      return std::optional<JoiningRange>{};
    }
    return folly::makeUnexpected(
        FetchError{
            fetchRequestID,
            FetchErrorCode::INVALID_RANGE,
            "no objects had been published"});
  }
  AbsoluteLocation start{0, 0};
  if (joining.fetchType == FetchType::ABSOLUTE_JOINING) {
    start.group = joining.joiningStart;
    if (*joiningLocation < start) {
      return folly::makeUnexpected(
          FetchError{
              fetchRequestID,
              FetchErrorCode::INVALID_RANGE,
              "joining start is past the Joining Location"});
    }
  } else {
    // The drafts leave a relative offset past group 0 unspecified; the proxy
    // starts at group 0.
    start.group = joining.joiningStart > joiningLocation->group
        ? 0
        : joiningLocation->group - joining.joiningStart;
  }
  auto end = joiningLocation->next();
  if (!end) {
    return folly::makeUnexpected(
        FetchError{
            fetchRequestID,
            FetchErrorCode::INVALID_RANGE,
            "Joining Location has no representable successor"});
  }
  return std::optional<JoiningRange>{JoiningRange{start, *end}};
}

bool MoQProxyTrack::hasEstablishedUpstream() const {
  return state_ == State::READY && upstream_.handle;
}

const Extensions& MoQProxyTrack::trackExtensions() const {
  return forwarder_->extensions();
}

} // namespace moxygen
