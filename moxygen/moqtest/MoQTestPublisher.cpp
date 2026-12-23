/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "moxygen/moqtest/MoQTestPublisher.h"
#include <folly/ScopeGuard.h>
#include <folly/coro/CurrentExecutor.h>
#include <folly/coro/Sleep.h>
#include <folly/logging/xlog.h>
#include <vector>
#include "moxygen/FillFetch.h"
#include "moxygen/moqtest/Utils.h"

namespace moxygen {

const std::string kDefaultPublishDoneReason = "Testing";

// A FETCH runs flat out, so it shares the executor on a count rather than by
// waiting on anything.
constexpr uint32_t kFetchObjectsPerYield = 32;

folly::coro::movable_task<MoQTestFetchHandle::RequestUpdateResult>
MoQTestFetchHandle::requestUpdate(RequestUpdate update) {
  XLOG(INFO) << "Received Request Update for Fetch";
  co_return folly::makeUnexpected(
      RequestError{
          update.requestID,
          RequestErrorCode::NOT_SUPPORTED,
          "Request update not implemented"});
}

void MoQTestFetchHandle::fetchCancel(ResetStreamErrorCode /*code*/) {
  cancelSource_->requestCancellation();
}

MoQTestPublisher::ObjectPacer MoQTestPublisher::makePacer(
    const MoQTestParameters& params,
    TrackTiming timing) {
  return ObjectPacer(
      std::chrono::milliseconds(params.objectFrequency),
      &timekeeper_,
      params.forwardingPreference == ForwardingPreference::DATAGRAM
          ? &datagramStats_
          : &subgroupStats_,
      std::move(timing));
}

MoQTestPublisher::TrackTiming MoQTestPublisher::makeTrackTiming(
    const MoQTestParameters& params) const {
  TrackTiming timing;
  if (timestampMode_ == TimestampMode::None) {
    return timing;
  }
  if (timestampMode_ == TimestampMode::Mapping) {
    auto steadyStart = std::chrono::steady_clock::now();
    timing.info =
        scheduleTimestampInfo(params, std::chrono::system_clock::now());
    if (timing.info) {
      timing.scheduleStart = steadyStart;
      return timing;
    }
    XLOG(WARN) << "Track schedule can't be mapped, sending explicit timestamps";
  }
  timing.info = TrackTimestampInfo::wallClockMicros();
  return timing;
}

MoQTestPublisher::ObjectPacer::~ObjectPacer() {
  if (!timestampInfo_ || !timestampInfo_->mapping || stamped_ == 0) {
    return;
  }
  const double microsPerTick = 1e6 / timestampInfo_->timescale;
  XLOG(INFO) << "Timestamp corrections: " << corrected_ << "/" << stamped_
             << " objects, mean "
             << (corrected_ ? correctionSum_ * microsPerTick / corrected_ : 0)
             << "us, max " << correctionMax_ * microsPerTick << "us";
}

void MoQTestPublisher::ObjectPacer::stampSendTime(
    std::vector<Extension>& extensions,
    AbsoluteLocation location) {
  if (!timestampInfo_) {
    return;
  }
  ++stamped_;
  if (auto correction = appendSendTime(extensions, *timestampInfo_, location)) {
    const uint64_t magnitude = *correction < 0
        ? 0 - static_cast<uint64_t>(*correction)
        : static_cast<uint64_t>(*correction);
    ++corrected_;
    correctionSum_ += magnitude;
    correctionMax_ = std::max(correctionMax_, magnitude);
  }
}

folly::coro::movable_task<void>
MoQTestPublisher::ObjectPacer::awaitNextObject() {
  // Frequency zero means "as fast as the consumer will take them".  Guards the
  // division below as much as it yields.
  if (period_ == std::chrono::nanoseconds::zero()) {
    co_await folly::coro::co_reschedule_on_current_executor;
    co_return;
  }
  nextObject_ += period_;
  auto now = std::chrono::steady_clock::now();
  if (nextObject_ <= now) {
    // Behind: send without sleeping until caught up, so a hiccup delays
    // objects rather than dropping them.
    stats_->behind.fetch_add(1, std::memory_order_relaxed);
    co_await folly::coro::co_reschedule_on_current_executor;
    co_return;
  }
  // ceil, so a sleep never lands ahead of the deadline it holds.
  co_await folly::coro::sleep(
      std::chrono::ceil<folly::HighResDuration>(nextObject_ - now),
      timekeeper_);
}

void MoQTestPublisher::cancelAll() {
  // Move before cancelling: a generator that unwinds inline retires its own
  // entry.
  auto tracks = std::move(tracks_);
  tracks_.clear();
  for (auto& [ftn, state] : tracks) {
    state.cancelSource.requestCancellation();
  }
  // Move before cancelling: cancel() can resume a waiting publish inline, and
  // that coroutine erases its own entry on the way out.
  auto published = std::move(publishedTracks_);
  publishedTracks_.clear();
  for (auto& p : published) {
    p->cancel();
  }
  auto fetches = std::move(activeFetches_);
  activeFetches_.clear();
  for (auto& f : fetches) {
    f->requestCancellation();
  }
}

namespace {

// Advertise the priority even-numbered groups are published at, so the
// subgroup and datagram encodings elide it for those and write it explicitly
// for the odd ones.
Extensions makeTrackProperties(
    const std::optional<TrackTimestampInfo>& timestampInfo) {
  Extensions trackProperties;
  trackProperties.insertMutableExtension(
      Extension{kPublisherPriorityExtensionType, kMoQTestPublisherPriority});
  if (timestampInfo) {
    timestampInfo->addTo(trackProperties);
  }
  return trackProperties;
}

} // namespace

bool MoQTestPublisher::collidesWithTimestamp(
    const MoQTestParameters& params) const {
  return timestampMode_ != TimestampMode::None &&
      params.testIntegerExtension >= 0 &&
      static_cast<uint64_t>(2 * params.testIntegerExtension) ==
      kObjectTimestampPropertyType;
}

std::shared_ptr<MoQSubscriptionForwarder> MoQTestPublisher::makeForwarder(
    const FullTrackName& ftn,
    uint64_t /*version*/,
    const TrackTiming& timing) {
  auto forwarder = std::make_shared<MoQSubscriptionForwarder>(ftn);
  forwarder->setExtensions(makeTrackProperties(timing.info));

  auto cb = std::make_shared<TrackCallback>();
  cb->publisher = shared_from_this();
  cb->ftn = ftn;
  forwarder->setCallback(std::move(cb));
  return forwarder;
}

void MoQTestPublisher::TrackCallback::fillRequested(
    MoQSubscriptionForwarder* /*forwarder*/,
    std::shared_ptr<TrackConsumer> consumer,
    Fetch fetch) {
  auto p = publisher.lock();
  auto session = MoQSession::getRequestSession();
  if (p && session) {
    serveFillFromFetch(
        session->getExecutor(),
        std::move(p),
        std::move(consumer),
        std::move(fetch));
  }
}

void MoQTestPublisher::retireTrack(
    const FullTrackName& ftn,
    const MoQSubscriptionForwarder* forwarder) {
  auto it = tracks_.find(ftn);
  // A track that ended and restarted has a different forwarder under the same
  // name.
  if (it == tracks_.end() || it->second.forwarder.get() != forwarder) {
    return;
  }
  it->second.cancelSource.requestCancellation();
  tracks_.erase(it);
}

folly::coro::movable_task<Publisher::TrackStatusResult>
MoQTestPublisher::trackStatus(TrackStatus trackStatus) {
  XLOG(INFO) << "Received Track Status";

  auto res = moxygen::convertTrackNamespaceToMoqTestParam(
      &trackStatus.fullTrackName.trackNamespace);
  if (res.hasError()) {
    co_return folly::makeUnexpected(
        TrackStatusError{
            trackStatus.requestID,
            TrackStatusErrorCode::NOT_SUPPORTED,
            "Invalid Parameters"});
  }

  TrackStatusOk ok;
  ok.requestID = trackStatus.requestID;
  auto trackIt = tracks_.find(trackStatus.fullTrackName);
  if (trackIt == tracks_.end()) {
    // Only explicit stamping has a TIMESCALE before the track starts. A mapping
    // begins at track start.
    std::optional<TrackTimestampInfo> timestampInfo;
    if (timestampMode_ == TimestampMode::Explicit) {
      timestampInfo = TrackTimestampInfo::wallClockMicros();
    }
    ok.trackProperties = makeTrackProperties(timestampInfo);
    co_return ok;
  }
  const auto& forwarder = trackIt->second.forwarder;
  ok.groupOrder = forwarder->groupOrder();
  ok.largest = forwarder->largest();
  ok.trackProperties = forwarder->extensions();
  co_return ok;
}

folly::coro::movable_task<MoQSession::SubscribeResult>
MoQTestPublisher::subscribe(
    SubscribeRequest sub,
    std::shared_ptr<TrackConsumer> callback) {
  XLOG(INFO) << "Recieved Subscription";

  auto res = moxygen::convertTrackNamespaceToMoqTestParam(
      &sub.fullTrackName.trackNamespace);
  if (res.hasError() || collidesWithTimestamp(res.value())) {
    SubscribeError error;
    error.requestID = sub.requestID;
    error.errorCode = SubscribeErrorCode::NOT_SUPPORTED;
    error.reasonPhrase = "Invalid Parameters";
    co_return folly::makeUnexpected(error);
  }

  const auto reqCtx = MoQSession::getRequestContext();
  auto trackIt = tracks_.find(sub.fullTrackName);
  const bool isNewTrack = (trackIt == tracks_.end());
  TrackTiming timing;
  std::shared_ptr<MoQSubscriptionForwarder> forwarder;
  if (isNewTrack) {
    timing = makeTrackTiming(res.value());
    forwarder = makeForwarder(sub.fullTrackName, reqCtx.version, timing);
  } else {
    forwarder = trackIt->second.forwarder;
  }

  auto subscriber =
      forwarder->addSubscriber(reqCtx.sessionId, sub, std::move(callback));
  if (!subscriber) {
    co_return folly::makeUnexpected(
        SubscribeError{
            sub.requestID,
            SubscribeErrorCode::INTERNAL_ERROR,
            "failed to add subscriber"});
  }
  if (sub.fill) {
    subscriber->requestFill(
        sub.requestID, *sub.fill, subscriber->subscribeOk().largest);
  }
  if (!isNewTrack) {
    co_return subscriber;
  }

  // Register only once the first subscriber is attached, so a failed subscribe
  // can't leave an entry with no generator behind it.
  auto* executor = co_await folly::coro::co_current_executor;
  auto& state = tracks_[sub.fullTrackName];
  state.forwarder = forwarder;
  state.timing = timing;
  co_withCancellation(
      state.cancelSource.getToken(),
      co_withExecutor(
          executor,
          runTrack(
              sub.fullTrackName,
              std::move(forwarder),
              res.value(),
              sub.requestID,
              std::move(timing))))
      .start();

  co_return subscriber;
}

folly::coro::movable_task<void> MoQTestPublisher::runTrack(
    FullTrackName ftn,
    std::shared_ptr<MoQSubscriptionForwarder> forwarder,
    MoQTestParameters params,
    RequestID requestID,
    TrackTiming timing) {
  auto unregister =
      folly::makeGuard([self = shared_from_this(), ftn, fwd = forwarder.get()] {
        self->retireTrack(ftn, fwd);
      });
  co_await sendTrackData(params, requestID, forwarder, std::move(timing));
}

folly::coro::movable_task<void> MoQTestPublisher::sendTrackData(
    MoQTestParameters params,
    RequestID requestID,
    std::shared_ptr<TrackConsumer> callback,
    TrackTiming timing) {
  // Publish Objects in Accordance to params

  // Publisher Delivery Timeout (To be implemented later)

  // Switch based on forwarding preference
  switch (params.forwardingPreference) {
    case (ForwardingPreference::ONE_SUBGROUP_PER_GROUP): {
      co_await sendOneSubgroupPerGroup(params, callback, std::move(timing));
      break;
    }

    case (ForwardingPreference::ONE_SUBGROUP_PER_OBJECT): {
      co_await sendOneSubgroupPerObject(params, callback, std::move(timing));

      break;
    }

    case (ForwardingPreference::TWO_SUBGROUPS_PER_GROUP): {
      co_await sendTwoSubgroupsPerGroup(params, callback, std::move(timing));
      break;
    }

    case (ForwardingPreference::DATAGRAM): {
      co_await MoQTestPublisher::sendDatagram(
          requestID, params, callback, std::move(timing));
      break;
    }

    default: {
      break;
    }
  }

  // Inform Consumer that publisher is finished opening subgroups/datagrams
  // Default PublishDone For Now

  PublishDone done;
  done.requestID = requestID;
  done.statusCode = PublishDoneStatusCode::TRACK_ENDED;
  done.reasonPhrase = kDefaultPublishDoneReason;
  callback->publishDone(std::move(done));
}

folly::coro::movable_task<folly::coro::movable_task<void>>
MoQTestPublisher::startPublishTrack(
    const std::shared_ptr<MoQSession>& session,
    FullTrackName ftn,
    MoQTestParameters params,
    RequestID requestID) {
  if (collidesWithTimestamp(params)) {
    co_yield folly::coro::co_error(
        std::runtime_error(
            "PUBLISH failed: test integer extension collides with OBJECT_TIMESTAMP"));
  }
  auto forwarder = std::make_shared<MoQSubscriptionForwarder>(std::move(ftn));
  auto timing = makeTrackTiming(params);
  // The pacer starts when the peer unpauses, which can be any time after
  // PUBLISH.
  // Every correction on this track also carries that delay.
  timing.scheduleStart.reset();
  if (timing.info) {
    Extensions trackProperties;
    timing.info->addTo(trackProperties);
    forwarder->setExtensions(std::move(trackProperties));
  }

  // The track starts paused and is unpaused once the peer asks for data. When
  // the subscriber registered before we published, PUBLISH_OK already carries
  // forward=1 and this fires during onPublishOk; when we published first it
  // fires on the peer's REQUEST_UPDATE. Generating objects before then would
  // just discard them.
  //
  // Only the first unpause is honored. If the peer pauses again mid-track we
  // keep generating and the forwarder drops the objects, which for a test
  // publisher is simpler than parking and re-arming.
  auto published = std::make_shared<PublishedTrack>();
  forwarder->setCallback(published);
  publishedTracks_.push_back(published);

  auto subscriber =
      forwarder->addSubscriber(session->sessionId(), /*forward=*/false);
  if (!subscriber) {
    co_yield folly::coro::co_error(
        std::runtime_error("PUBLISH failed: addSubscriber returned null"));
  }

  auto publishResponse =
      session->publish(subscriber->getPublishRequest(), subscriber);
  if (publishResponse.hasError()) {
    co_yield folly::coro::co_error(
        std::runtime_error(
            folly::to<std::string>(
                "PUBLISH failed: ", publishResponse.error().reasonPhrase)));
  }
  subscriber->trackConsumer = std::move(publishResponse.value().consumer);

  auto pubResult = co_await folly::coro::co_awaitTry(
      std::move(publishResponse.value().reply));
  if (pubResult.hasException()) {
    co_yield folly::coro::co_error(
        std::runtime_error(
            folly::to<std::string>(
                "PUBLISH failed: ", pubResult.exception().what())));
  }
  if (pubResult.value().hasError()) {
    co_yield folly::coro::co_error(
        std::runtime_error(
            folly::to<std::string>(
                "PUBLISH rejected: ", pubResult.value().error().reasonPhrase)));
  }
  subscriber->onPublishOk(pubResult.value().value());

  co_return streamPublishedTrack(
      std::move(published),
      std::move(forwarder),
      params,
      requestID,
      std::move(timing));
}

folly::coro::movable_task<void> MoQTestPublisher::streamPublishedTrack(
    std::shared_ptr<PublishedTrack> published,
    std::shared_ptr<MoQSubscriptionForwarder> forwarder,
    MoQTestParameters params,
    RequestID requestID,
    TrackTiming timing) {
  // Drop the registration however this track ends, so a long-lived publisher
  // doesn't accumulate one fulfilled entry per publish.
  auto unregister = folly::makeGuard(
      [this, published] { std::erase(publishedTracks_, published); });
  co_await published->unpaused.getFuture();
  auto token = folly::cancellation_token_merge(
      co_await folly::coro::co_current_cancellation_token,
      published->cancelSource.getToken());
  co_await folly::coro::co_withCancellation(
      std::move(token),
      sendTrackData(
          params, requestID, std::move(forwarder), std::move(timing)));
}

folly::coro::movable_task<void> MoQTestPublisher::publishTrack(
    const std::shared_ptr<MoQSession>& session,
    FullTrackName ftn,
    MoQTestParameters params,
    RequestID requestID) {
  auto streamTask =
      co_await startPublishTrack(session, std::move(ftn), params, requestID);
  co_await std::move(streamTask);
}

folly::coro::movable_task<void> MoQTestPublisher::sendOneSubgroupPerGroup(
    MoQTestParameters params,
    std::shared_ptr<TrackConsumer> callback,
    TrackTiming timing) {
  // Iterate through Groups
  auto token = co_await folly::coro::co_current_cancellation_token;
  const bool stamped = timing.info.has_value();
  auto pacer = makePacer(params, std::move(timing));
  const auto subgroupOptions = subgroupOptionsFor(params, 0, stamped);
  for (uint64_t groupNum = params.startGroup;
       groupNum <= params.lastGroupInTrack;
       groupNum += params.groupIncrement) {
    auto maybeSubConsumer = callback->beginSubgroup(
        groupNum, 0, publisherPriorityForGroup(groupNum), subgroupOptions);
    auto subConsumer = maybeSubConsumer->get();

    // Iterate Through Objects in SubGroup
    for (uint64_t objectId = params.startObject;
         objectId <= params.lastObjectInTrack;
         objectId += params.objectIncrement) {
      if (token.isCancellationRequested()) {
        co_return;
      }
      // Find Object Size
      int objectSize = getObjectSize(objectId, &params);

      // Add Integer/Variable Extensions if needed
      std::vector<Extension> extensions = getExtensions(
          params.testIntegerExtension, params.testVariableExtension);

      // If there are send end of group markers and j == lastObjectID, send
      // the end of group
      if (objectId < lastObjectInGroup(params) ||
          !params.sendEndOfGroupMarkers) {
        // Begin Delivering Object With Payload
        pacer.stampSendTime(extensions, {groupNum, objectId});
        auto objectPayload = makePayload(objectSize);
        auto res = subConsumer->object(
            objectId,
            std::move(objectPayload),
            Extensions(extensions, {}),
            false);
        if (res.hasValue()) {
          pacer.recordSent(objectSize);
        }
      } else {
        subConsumer->endOfGroup(objectId);
      }

      co_await pacer.awaitNextObject();
    }

    // If SubGroup Hasn't Been Ended Already
    if (!token.isCancellationRequested() && !params.sendEndOfGroupMarkers) {
      subConsumer->endOfSubgroup();
    }
  }
}

folly::coro::movable_task<void> MoQTestPublisher::sendOneSubgroupPerObject(
    MoQTestParameters params,
    std::shared_ptr<TrackConsumer> callback,
    TrackTiming timing) {
  // Iterate through Objects
  auto token = co_await folly::coro::co_current_cancellation_token;
  const bool stamped = timing.info.has_value();
  auto pacer = makePacer(params, std::move(timing));
  for (uint64_t groupNum = params.startGroup;
       groupNum <= params.lastGroupInTrack;
       groupNum += params.groupIncrement) {
    // Iterate Through Objects in SubGroup
    for (uint64_t objectId = params.startObject;
         objectId <= params.lastObjectInTrack;
         objectId += params.objectIncrement) {
      if (token.isCancellationRequested()) {
        co_return;
      }
      auto maybeSubConsumer = callback->beginSubgroup(
          groupNum,
          objectId,
          publisherPriorityForGroup(groupNum),
          subgroupOptionsFor(params, objectId, stamped));
      auto subConsumer = maybeSubConsumer->get();
      // Find Object Size
      int objectSize = moxygen::getObjectSize(objectId, &params);

      // Add Integer/Variable Extensions if needed
      std::vector<Extension> extensions = getExtensions(
          params.testIntegerExtension, params.testVariableExtension);

      // If there are send end of group markers and j == lastObjectID, send
      // the end of group
      if (objectId < lastObjectInGroup(params) ||
          !params.sendEndOfGroupMarkers) {
        // Begin Delivering Object With Payload
        pacer.stampSendTime(extensions, {groupNum, objectId});
        auto objectPayload = makePayload(objectSize);
        auto res = subConsumer->object(
            objectId,
            std::move(objectPayload),
            Extensions(extensions, {}),
            true);
        if (res.hasValue()) {
          pacer.recordSent(objectSize);
        }
      } else {
        subConsumer->endOfGroup(objectId);
      }

      co_await pacer.awaitNextObject();
    }
  }
  co_return;
}

folly::coro::movable_task<void> MoQTestPublisher::sendTwoSubgroupsPerGroup(
    MoQTestParameters params,
    std::shared_ptr<TrackConsumer> callback,
    TrackTiming timing) {
  // Iterate through Objects
  auto token = co_await folly::coro::co_current_cancellation_token;
  const bool stamped = timing.info.has_value();
  auto pacer = makePacer(params, std::move(timing));
  // Odd number of objects in track means end on subgroupZero
  for (uint64_t groupNum = params.startGroup;
       groupNum <= params.lastGroupInTrack;
       groupNum += params.groupIncrement) {
    std::vector<std::shared_ptr<SubgroupConsumer>> subConsumers;
    if (params.startObject % 2 == 0 ||
        (params.objectsPerGroup > 1 && params.objectIncrement % 2 == 1)) {
      // we have at least one even object
      subConsumers.push_back(callback
                                 ->beginSubgroup(
                                     groupNum,
                                     0,
                                     publisherPriorityForGroup(groupNum),
                                     subgroupOptionsFor(params, 0, stamped))
                                 .value());
    } else {
      subConsumers.push_back(nullptr);
    }

    if (params.startObject % 2 == 1 ||
        (params.objectsPerGroup > 1 && params.objectIncrement % 2 == 1)) {
      // we have at least one odd object
      subConsumers.push_back(callback
                                 ->beginSubgroup(
                                     groupNum,
                                     1,
                                     publisherPriorityForGroup(groupNum),
                                     subgroupOptionsFor(params, 1, stamped))
                                 .value());
    } else {
      subConsumers.push_back(nullptr);
    }

    // Iterate Through Objects in SubGroup
    for (uint64_t objectId = params.startObject;
         objectId <= params.lastObjectInTrack;
         objectId += params.objectIncrement) {
      if (token.isCancellationRequested()) {
        co_return;
      }
      // Find Object Size
      int objectSize = getObjectSize(objectId, &params);
      // Add Integer/Variable Extensions if needed
      std::vector<Extension> extensions = getExtensions(
          params.testIntegerExtension, params.testVariableExtension);

      // If there are send end of group markers and j == lastObjectID, send
      // the end of group
      if (objectId < lastObjectInGroup(params) ||
          !params.sendEndOfGroupMarkers) {
        // Begin Delivering Object With Payload
        pacer.stampSendTime(extensions, {groupNum, objectId});
        int index = objectId % 2;
        XLOG(DBG1) << "Sending Object " << objectId << " to Subgroup " << index;
        auto objectPayload = makePayload(objectSize);
        auto res = subConsumers[index]->object(
            objectId,
            std::move(objectPayload),
            Extensions(extensions, {}),
            false);
        if (res.hasValue()) {
          pacer.recordSent(objectSize);
        }

      } else {
        auto lastSubgroup = objectId % 2;
        XLOG(DBG1) << "Sending End of Group Marker to Subgroup "
                   << lastSubgroup;
        subConsumers[lastSubgroup]->endOfGroup(objectId);

        // For case of only 1 object being sent
        if (subConsumers[1 - lastSubgroup]) {
          subConsumers[1 - lastSubgroup]->endOfSubgroup();
        }
      }

      co_await pacer.awaitNextObject();
    }

    // If SubGroup Hasn't Been Ended Already
    if (!token.isCancellationRequested() && !params.sendEndOfGroupMarkers) {
      for (auto& subConsumer : subConsumers) {
        if (subConsumer) {
          subConsumer->endOfSubgroup();
        }
      }
    }
  }

  co_return;
}

folly::coro::movable_task<void> MoQTestPublisher::sendDatagram(
    RequestID requestID,
    MoQTestParameters params,
    std::shared_ptr<TrackConsumer> callback,
    TrackTiming timing) {
  auto token = co_await folly::coro::co_current_cancellation_token;
  auto pacer = makePacer(params, std::move(timing));
  const auto lastObject = lastObjectInGroup(params);
  // Iterate through Objects
  for (uint64_t groupNum = params.startGroup;
       groupNum <= params.lastGroupInTrack;
       groupNum += params.groupIncrement) {
    // Iterate Through Objects in SubGroup
    for (uint64_t objectId = params.startObject;
         objectId <= params.lastObjectInTrack;
         objectId += params.objectIncrement) {
      if (token.isCancellationRequested()) {
        // Instead of returning an error, callback->publishDone with error
        PublishDone done;
        done.requestID = requestID;
        done.reasonPhrase = "Datagram Subscription Cancelled";
        done.statusCode = PublishDoneStatusCode::INTERNAL_ERROR;
        callback->publishDone(std::move(done));
        co_return;
      }
      // Build object header
      ObjectHeader header;
      header.group = groupNum;
      header.id = objectId;
      header.priority = publisherPriorityForGroup(groupNum);

      // The datagram type byte carries either the end-of-group bit or an object
      // status, never both.  When the track asks for markers the group's last
      // object is sent as an END_OF_GROUP status datagram instead of a payload
      // object, which is what the subgroup path emits.
      const bool endOfGroupMarker =
          params.sendEndOfGroupMarkers && objectId == lastObject;
      Payload objectPayload;
      uint64_t objectSize = 0;
      if (endOfGroupMarker) {
        // The framer rejects extensions on a non-NORMAL status object.
        header.status = ObjectStatus::END_OF_GROUP;
        header.length = 0;
      } else {
        objectSize = getObjectSize(objectId, &params);
        objectPayload = makePayload(objectSize);
        // Add Integer/Variable Extensions if needed
        auto extensions = getExtensions(
            params.testIntegerExtension, params.testVariableExtension);
        pacer.stampSendTime(extensions, {groupNum, objectId});
        header.extensions = Extensions(extensions, {});
      }

      auto res = callback->datagram(
          header,
          std::move(objectPayload),
          !endOfGroupMarker && objectId == lastObject);
      if (res.hasError()) {
        // If sending datagram fails, callback->publishDone with error
        PublishDone done;
        done.requestID = requestID;
        done.reasonPhrase = "Error Sending Datagram Objects";
        done.statusCode = PublishDoneStatusCode::INTERNAL_ERROR;
        callback->publishDone(std::move(done));
        co_return;
      }
      if (!endOfGroupMarker) {
        pacer.recordSent(objectSize);
      }

      co_await pacer.awaitNextObject();
    }
  }

  co_return;
}

folly::Expected<StandaloneFetch, FetchError>
MoQTestPublisher::resolveJoiningFetch(
    const Fetch& fetch,
    const JoiningFetch& joining,
    SessionId sessionId) {
  auto trackIt = tracks_.find(fetch.fullTrackName);
  if (trackIt == tracks_.end()) {
    return folly::makeUnexpected(
        FetchError{
            fetch.requestID,
            FetchErrorCode::DOES_NOT_EXIST,
            "No subscription for joining FETCH"});
  }
  auto& forwarder = *trackIt->second.forwarder;
  // A joining FETCH is anchored on the subscription's Largest, so a track that
  // has published nothing has nothing to anchor to.
  if (!forwarder.largest()) {
    return folly::makeUnexpected(
        FetchError{
            fetch.requestID,
            FetchErrorCode::INVALID_RANGE,
            "No objects published for track"});
  }
  auto range = forwarder.resolveJoiningFetch(sessionId, joining);
  if (range.hasError()) {
    auto error = range.error();
    error.requestID = fetch.requestID;
    return folly::makeUnexpected(error);
  }
  return StandaloneFetch(range->start, range->end);
}

// Fetch Methods
folly::coro::movable_task<MoQSession::FetchResult> MoQTestPublisher::fetch(
    Fetch fetch,
    std::shared_ptr<FetchConsumer> fetchCallback) {
  // Ensure Params are valid according to spec, if not return FetchError
  auto res = moxygen::convertTrackNamespaceToMoqTestParam(
      &fetch.fullTrackName.trackNamespace);
  if (res.hasError() || collidesWithTimestamp(res.value())) {
    FetchError error;
    error.requestID = fetch.requestID;
    error.errorCode = FetchErrorCode::NOT_SUPPORTED;
    error.reasonPhrase = "Invalid Parameters";
    co_return folly::makeUnexpected(error);
  }

  // The generators only walk the track forwards.
  if (fetch.groupOrder == GroupOrder::NewestFirst) {
    co_return folly::makeUnexpected(
        FetchError{
            fetch.requestID,
            FetchErrorCode::NOT_SUPPORTED,
            "Descending group order not supported"});
  }

  auto [standalone, joining] = fetchType(fetch);
  const bool isJoining = joining != nullptr;
  if (isJoining) {
    auto range = resolveJoiningFetch(
        fetch, *joining, MoQSession::getRequestContext().sessionId);
    if (range.hasError()) {
      co_return folly::makeUnexpected(range.error());
    }
    fetch.args = range.value();
    standalone = fetchType(fetch).first;
  }

  auto params = res.value();
  const auto window = resolveFetchWindow(params, *standalone);
  XLOG(INFO) << (isJoining ? "Joining FETCH " : "FETCH ") << standalone->start
             << ".." << standalone->end;
  if (window.empty()) {
    XLOG(INFO) << "Requested range misses the track, sending no objects";
  } else {
    XLOG(INFO) << "Serving " << window.first << ".." << window.last;
  }

  // A live track's FETCH_OK repeats the properties that its subscribers got.
  std::optional<TrackTimestampInfo> timestampInfo;
  auto trackIt = tracks_.find(fetch.fullTrackName);
  if (trackIt != tracks_.end()) {
    timestampInfo = trackIt->second.timing.info;
  } else if (timestampMode_ != TimestampMode::None) {
    timestampInfo = TrackTimestampInfo::wallClockMicros();
  }

  auto cancelSource = std::make_shared<folly::CancellationSource>();
  activeFetches_.push_back(cancelSource);

  // Start a Co-routine with cancellation support
  co_withCancellation(
      cancelSource->getToken(),
      co_withExecutor(
          co_await folly::coro::co_current_executor,
          runFetch(
              cancelSource,
              params,
              window,
              std::move(fetchCallback),
              timestampInfo)))
      .start();

  FetchOk ok;
  ok.requestID = fetch.requestID;
  ok.groupOrder = GroupOrder::OldestFirst;
  ok.endOfTrack = window.endOfTrack ? 1 : 0;
  ok.endLocation = fetchEndLocation(params, *standalone);
  if (timestampInfo) {
    timestampInfo->addTo(ok.extensions);
  }

  co_return std::make_shared<MoQTestFetchHandle>(ok, std::move(cancelSource));
}

folly::coro::movable_task<void> MoQTestPublisher::runFetch(
    std::shared_ptr<folly::CancellationSource> cancelSource,
    MoQTestParameters params,
    MoQTestFetchWindow window,
    std::shared_ptr<FetchConsumer> callback,
    std::optional<TrackTimestampInfo> timestampInfo) {
  // Drop the registration however the fetch ends, so a long-lived publisher
  // doesn't accumulate one entry per completed fetch.  The self-reference keeps
  // the publisher alive for the detached coroutine.  This erase and cancelAll()
  // both run on the publisher's EventBase, so they never interleave.
  auto unregister = folly::makeGuard([self = shared_from_this(), cancelSource] {
    std::erase(self->activeFetches_, cancelSource);
  });
  co_await onFetch(
      params, window, std::move(callback), std::move(timestampInfo));
}

folly::coro::movable_task<void> MoQTestPublisher::onFetch(
    MoQTestParameters params,
    MoQTestFetchWindow window,
    std::shared_ptr<FetchConsumer> fetchCallback,
    std::optional<TrackTimestampInfo> timestampInfo) {
  if (window.empty()) {
    // FETCH_OK has already gone out, so close the fetch without any objects.
    fetchCallback->endOfFetch();
    co_return;
  }

  // Publisher Delivery Timeout (To be implemented later)

  co_await fetchObjects(
      params, std::move(fetchCallback), window, std::move(timestampInfo));
}

folly::coro::movable_task<void> MoQTestPublisher::fetchObjects(
    MoQTestParameters params,
    std::shared_ptr<FetchConsumer> callback,
    MoQTestFetchWindow window,
    std::optional<TrackTimestampInfo> timestampInfo) {
  auto token = co_await folly::coro::co_current_cancellation_token;
  // Object frequency describes how a live track is produced; a FETCH serves
  // what already exists, so it does not pace at all.
  uint32_t objectsSent = 0;
  // A datagram track fetches back through here because its objects have no
  // subgroup.  The flag tells the framer to omit the subgroup field.
  const bool isDatagram =
      params.forwardingPreference == ForwardingPreference::DATAGRAM;
  // FetchConsumer::endOfGroup() has no datagram flag to set, so a marker here
  // would advertise a second forwarding preference inside the group.  The
  // subscribe path marks the group on a status datagram instead.
  const bool sendEndOfGroupMarkers =
      params.sendEndOfGroupMarkers && !isDatagram;
  for (uint64_t groupNum = window.first.group; groupNum <= window.last.group;
       groupNum += params.groupIncrement) {
    const uint64_t lastObject = window.lastObjectIn(groupNum);
    for (uint64_t objectId = window.firstObjectIn(groupNum);
         objectId <= lastObject;
         objectId += params.objectIncrement) {
      if (token.isCancellationRequested()) {
        co_return;
      }
      const uint64_t subgroupId = fetchSubgroupID(params, objectId);
      std::vector<Extension> extensions = getExtensions(
          params.testIntegerExtension, params.testVariableExtension);
      if (timestampInfo) {
        appendSendTime(extensions, *timestampInfo, {groupNum, objectId});
      }

      // If there are send end of group markers and j == lastObjectID, send
      // the end of group
      auto res = folly::makeExpected<MoQPublishError>(folly::unit);
      if (objectId < lastObjectInGroup(params) || !sendEndOfGroupMarkers) {
        int objectSize = getObjectSize(objectId, &params);
        auto objectPayload = makePayload(objectSize);
        res = callback->object(
            groupNum,
            subgroupId,
            objectId,
            std::move(objectPayload),
            Extensions(extensions, {}),
            false,
            isDatagram);
      } else {
        res = callback->endOfGroup(groupNum, subgroupId, objectId, false);
      }
      if (res.hasError()) {
        if (res.error().code != MoQPublishError::BLOCKED) {
          XLOG(ERR) << "Fetch consumer error: " << res.error().describe();
          co_return;
        }
        // BLOCKED means the consumer took this object but has no room for the
        // next one, so wait for it to drain rather than resending.
        auto ready = callback->awaitReadyToConsume();
        if (ready.hasError()) {
          XLOG(ERR) << "Fetch consumer will not drain: "
                    << ready.error().describe();
          co_return;
        }
        co_await std::move(ready.value());
      }

      if (++objectsSent % kFetchObjectsPerYield == 0) {
        co_await folly::coro::co_reschedule_on_current_executor;
      }
    }
  }

  // Inform Consumer that fetch is completed
  callback->endOfFetch();
}

} // namespace moxygen
