/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <moxygen/samples/date/DatePublisher.h>

#include <folly/Conv.h>
#include <folly/ScopeGuard.h>
#include <folly/coro/WithCancellation.h>
#include <folly/logging/xlog.h>
#include <moxygen/relay/MoQRelayClient.h>
#include <ctime>
#include <iomanip>
#include <sstream>

namespace moxygen {

namespace {

uint8_t extTestBuff[5] = {0x01, 0x02, 0x03, 0x04, 0x05};
static const Extensions kExtensions{
    std::vector<Extension>{
        {0xacedecade, 1977},
        {0xdeadbeef,
         folly::IOBuf::copyBuffer(extTestBuff, sizeof(extTestBuff))}},
    {} // empty immutable extensions
};

uint64_t ticksPerMinute(std::chrono::milliseconds interval) {
  XCHECK(
      interval.count() > 0 &&
      std::chrono::minutes(1) % interval == std::chrono::milliseconds(0))
      << "the interval must divide a minute";
  return std::chrono::minutes(1) / interval;
}

} // namespace

DatePublisher::DatePublisher(
    Mode mode,
    std::string ns,
    std::function<std::chrono::system_clock::time_point()> clock,
    std::chrono::milliseconds interval)
    : mode_(mode),
      ns_(std::move(ns)),
      forwarder_(dateTrackName()),
      interval_(interval),
      ticksPerMinute_(ticksPerMinute(interval)),
      clock_(std::move(clock)) {
  forwarder_.setLargest(nowLocation());
  auto cb = std::make_shared<FillCallback>();
  cb->publisher = this;
  forwarder_.setCallback(std::move(cb));
}

folly::coro::movable_task<PublishRequest> DatePublisher::callPublish(
    MoQRelayClient* relayClient,
    TrackNamespace ns,
    uint64_t requestId,
    std::shared_ptr<MoQExecutor> executor) {
  // Form PublishRequest
  PublishRequest req{
      requestId,
      FullTrackName{ns, "date"},
      TrackAlias(requestId),
      GroupOrder::OldestFirst,
      std::nullopt,
      true,
  };

  XLOG(INFO) << "PublishRequest track ns=" << req.fullTrackName.trackNamespace
             << " name=" << req.fullTrackName.trackName
             << " requestID=" << req.requestID
             << " track alias=" << req.trackAlias;

  // Use relayClient to publish to relayServer
  auto session = relayClient->getSession();
  if (!publisherEvb_) {
    startPublishing(executor.get(), nowLocation());
  }

  // MoQSubscriptionForwarder::Subscriber is itself a SubscriptionHandle, so add
  // it to the forwarder first and pass it directly as the handle to publish().
  auto subscriptionHandle =
      forwarder_.addSubscriber(session->sessionId(), req.forward);
  if (!subscriptionHandle) {
    XLOG(ERR) << "Publish failed: addSubscriber returned null (draining?)";
    co_return req;
  }
  auto guard = folly::makeGuard(
      [subscriptionHandle] { subscriptionHandle->unsubscribe(); });

  auto publishResponse = session->publish(req, subscriptionHandle);
  if (!publishResponse.hasValue()) {
    XLOG(ERR) << "Publish error: " << publishResponse.error().reasonPhrase;
    co_return req;
  }
  subscriptionHandle->trackConsumer =
      std::move(publishResponse.value().consumer);

  auto pubResult =
      co_await co_awaitTry(std::move(publishResponse.value().reply));
  if (pubResult.hasException()) {
    XLOG(ERR) << "Publish failed: " << pubResult.exception().what();
    co_return req;
  }
  if (pubResult.value().hasError()) {
    XLOG(ERR) << "Publish failed: " << pubResult.value().error().reasonPhrase;
    co_return req;
  }
  guard.dismiss();
  subscriptionHandle->onPublishOk(pubResult.value().value());

  co_return req;
}

void DatePublisher::removeSubscriber(
    SessionId sessionId,
    std::optional<PublishDone> pubDone,
    const std::string& reason) {
  forwarder_.removeSubscriber(sessionId, std::move(pubDone), reason);
}

void DatePublisher::startPublishing(
    folly::Executor* executor,
    AbsoluteLocation largest) {
  forwarder_.setLargest(largest);
  currentMinute_ = largest.group;
  lastSecond_ = largest.object - 1;
  publisherEvb_ = executor;
}

std::pair<uint64_t, uint64_t> DatePublisher::now() {
  auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                clock_().time_since_epoch())
                .count();
  const int64_t minuteMs = 60000;
  return {
      uint64_t(ms / minuteMs), uint64_t((ms % minuteMs) / interval_.count())};
}

AbsoluteLocation DatePublisher::nowLocation() {
  auto [minute, tick] = now();
  // Object 0 is the minute, so tick t is object t + 1.
  return {minute, tick + 1};
}

folly::coro::movable_task<Publisher::TrackStatusResult>
DatePublisher::trackStatus(TrackStatus trackStatus) {
  XLOG(DBG1) << __func__ << trackStatus.fullTrackName;
  if (trackStatus.fullTrackName != dateTrackName()) {
    co_return folly::makeUnexpected(
        TrackStatusError{
            trackStatus.requestID,
            TrackStatusErrorCode::DOES_NOT_EXIST,
            "The requested track does not exist"});
  }
  // As in subscribe(), the forwarder's largest is stale until publishing
  // starts.
  co_return TrackStatusOk{
      .requestID = trackStatus.requestID,
      .expires = std::chrono::milliseconds(0),
      .groupOrder = GroupOrder::OldestFirst,
      .largest = publisherEvb_ ? *forwarder_.largest() : nowLocation()};
}

folly::coro::movable_task<Publisher::SubscribeResult> DatePublisher::subscribe(
    SubscribeRequest subReq,
    std::shared_ptr<TrackConsumer> consumer) {
  XLOG(INFO) << "SubscribeRequest track ns="
             << subReq.fullTrackName.trackNamespace
             << " name=" << subReq.fullTrackName.trackName
             << " requestID=" << subReq.requestID;
  if (subReq.fullTrackName != dateTrackName()) {
    co_return folly::makeUnexpected(
        SubscribeError{
            subReq.requestID,
            SubscribeErrorCode::DOES_NOT_EXIST,
            "unexpected subscribe"});
  }
  // Until the first subscription starts publishing, the forwarder's largest is
  // still the one set at construction.
  auto largest = publisherEvb_ ? *forwarder_.largest() : nowLocation();
  auto subEndGroup = subReq.filter.legacyEndGroup();
  if (subEndGroup && *subEndGroup < largest.group) {
    co_return folly::makeUnexpected(
        SubscribeError{
            subReq.requestID,
            SubscribeErrorCode::INVALID_RANGE,
            "Range in the past, use FETCH"});
  }

  auto alias = TrackAlias(subReq.requestID.value);
  consumer->setTrackAlias(alias);
  const auto reqCtx = MoQSession::getRequestContext();
  if (!publisherEvb_) {
    // The first subscription starts after the second the range check read.
    startPublishing(reqCtx.executor, largest);
  }

  auto subscriber =
      forwarder_.addSubscriber(reqCtx.sessionId, subReq, std::move(consumer));
  if (subscriber && subReq.fill) {
    subscriber->requestFill(
        subReq.requestID, *subReq.fill, subscriber->subscribeOk().largest);
  }
  co_return subscriber;
}

folly::coro::movable_task<Publisher::FetchResult> DatePublisher::fetch(
    Fetch fetch,
    std::shared_ptr<FetchConsumer> consumer) {
  const auto reqCtx = MoQSession::getRequestContext();
  XLOG(INFO) << "Fetch track ns=" << fetch.fullTrackName.trackNamespace
             << " name=" << fetch.fullTrackName.trackName
             << " requestID=" << fetch.requestID;
  if (fetch.fullTrackName != dateTrackName()) {
    co_return folly::makeUnexpected(
        FetchError{
            fetch.requestID,
            FetchErrorCode::DOES_NOT_EXIST,
            "unexpected fetch"});
  }
  // As in subscribe(), the forwarder's largest is stale until publishing
  // starts.
  auto largest = publisherEvb_ ? *forwarder_.largest() : nowLocation();
  auto [standalone, joining] = fetchType(fetch);
  StandaloneFetch sf;
  if (joining) {
    auto res = forwarder_.resolveJoiningFetch(reqCtx.sessionId, *joining);
    if (res.hasError()) {
      XLOG(ERR) << "Bad joining fetch id=" << fetch.requestID
                << " err=" << res.error().reasonPhrase;
      co_return folly::makeUnexpected(res.error());
    }
    sf = StandaloneFetch(res.value().start, res.value().end);
    standalone = &sf;
  } else {
    if (standalone->end.object == 0) {
      // A wire End Location with object 0 asks for all of its group.
      standalone->end = AbsoluteLocation{standalone->end.group + 1, 0};
    }
    if (standalone->end > largest) {
      standalone->end = largest;
      standalone->end.object++; // exclusive range, include largest
    }
  }
  if (standalone->end < standalone->start &&
      !(standalone->start.group == standalone->end.group &&
        standalone->end.object == 0)) {
    co_return folly::makeUnexpected(
        FetchError{
            fetch.requestID, FetchErrorCode::INVALID_RANGE, "No objects"});
  }
  if (standalone->start > largest) {
    co_return folly::makeUnexpected(
        FetchError{
            fetch.requestID,
            FetchErrorCode::INVALID_RANGE,
            "fetch starts in future"});
  }
  XLOG(DBG1) << "Fetch {" << standalone->start.group << ","
             << standalone->start.object << "}.." << standalone->end.group
             << "," << standalone->end.object << "}";

  auto fetchHandle = std::make_shared<FetchHandle>(FetchOk{
      fetch.requestID,
      MoQSession::resolveGroupOrder(GroupOrder::OldestFirst, fetch.groupOrder),
      0, // not end of track
      largest});
  co_withExecutor(
      reqCtx.executor,
      folly::coro::co_withCancellation(
          fetchHandle->cancelSource.getToken(),
          catchup(std::move(consumer), {standalone->start, standalone->end})))
      .start();
  co_return fetchHandle;
}

void DatePublisher::goaway(Goaway goaway) {
  XLOG(INFO) << "Processing goaway uri=" << goaway.newSessionUri;
  // TODO: relay is going away
  forwarder_.removeSubscriber(
      MoQSession::getRequestContext().sessionId, std::nullopt, "goaway");
}

Payload DatePublisher::minutePayload(uint64_t group) {
  time_t in_time_t = group * 60;
  struct tm local_tm;
  auto lt = ::localtime_r(&in_time_t, &local_tm);
  std::stringstream ss;
  ss << std::put_time(lt, "%Y-%m-%d %H:%M:");
  XLOG(DBG1) << ss.str() << lt->tm_sec;
  return folly::IOBuf::copyBuffer(ss.str());
}

Payload DatePublisher::secondPayload(uint64_t object) {
  XCHECK_GT(object, 0llu);
  auto secBuf = folly::to<std::string>(object - 1);
  XLOG(DBG1) << (object - 1);
  return folly::IOBuf::copyBuffer(secBuf);
}

folly::coro::movable_task<void> DatePublisher::catchup(
    std::shared_ptr<FetchConsumer> fetchPub,
    SubscribeRange range) {
  if (range.start.object > ticksPerMinute_ + 1) {
    range.start = AbsoluteLocation{range.start.group + 1, 0};
  }
  XLOG(ERR) << "Range: start=" << range.start.group << "." << range.start.object
            << " end=" << range.end.group << "." << range.end.object;
  auto token = co_await folly::coro::co_current_cancellation_token;
  while (!token.isCancellationRequested() && range.start < range.end) {
    uint64_t subgroup =
        mode_ == Mode::STREAM_PER_OBJECT ? range.start.object : 0;
    folly::Expected<folly::Unit, MoQPublishError> res{folly::unit};
    if (range.start.object == 0) {
      res = fetchPub->object(
          range.start.group,
          subgroup,
          range.start.object,
          minutePayload(range.start.group),
          kExtensions);
    } else if (range.start.object <= ticksPerMinute_) {
      res = fetchPub->object(
          range.start.group,
          subgroup,
          range.start.object,
          secondPayload(range.start.object));
    } else {
      res =
          fetchPub->endOfGroup(range.start.group, subgroup, range.start.object);
    }
    if (!res) {
      XLOG(ERR) << "catchup error: " << res.error().what();
      if (res.error().code == MoQPublishError::BLOCKED) {
        XLOG(DBG1) << "Fetch blocked, waiting";
        auto awaitRes = fetchPub->awaitReadyToConsume();
        if (!awaitRes) {
          XLOG(ERR) << "awaitReadyToConsume error: " << awaitRes.error().what();
          fetchPub->reset(ResetStreamErrorCode::INTERNAL_ERROR);
          co_return;
        }
        co_await std::move(awaitRes.value());
      } else {
        fetchPub->reset(ResetStreamErrorCode::INTERNAL_ERROR);
        co_return;
      }
    }
    range.start.object++;
    if (range.start.object > ticksPerMinute_ + 1) {
      range.start.group++;
      range.start.object = 0;
    }
  }
  if (token.isCancellationRequested()) {
    fetchPub->reset(ResetStreamErrorCode::CANCELLED);
  } else {
    // TODO - empty range may log an error?
    XLOG(ERR) << "endOfFetch";
    XLOG(ERR) << "Range: start=" << range.start.group << "."
              << range.start.object << " end=" << range.end.group << "."
              << range.end.object;
    fetchPub->endOfFetch();
  }
}

void DatePublisher::tick() {
  if (!publisherEvb_) {
    return;
  }
  co_withExecutor(publisherEvb_, publishOnce()).start();
}

folly::coro::movable_task<void> DatePublisher::publishOnce() {
  if (forwarder_.empty()) {
    // The forwarder detached the open subgroup when its last subscriber
    // left.
    subgroupPub_.reset();
    startPublishing(publisherEvb_, nowLocation());
    co_return;
  }
  auto [minute, tick] = now();
  // The clock stepped back into a minute whose group has ended.
  if (minute < currentMinute_) {
    co_return;
  }
  // At a new minute, publish the rest of the old one first, ending its group.
  if (minute != currentMinute_) {
    if (lastSecond_) {
      publishTicks(currentMinute_, *lastSecond_ + 1, ticksPerMinute_ - 1);
    }
    subgroupPub_.reset();
    currentMinute_ = minute;
    lastSecond_.reset();
  }
  // Ticks can repeat, or go back after a wall-clock step. MoQSession rejects
  // an object ID that does not advance.
  const uint64_t first = lastSecond_ ? *lastSecond_ + 1 : 0;
  if (tick < first) {
    co_return;
  }
  publishTicks(minute, first, tick);
  lastSecond_ = tick;
}

void DatePublisher::publishTicks(
    uint64_t group,
    uint64_t first,
    uint64_t last) {
  for (auto tick = first; tick <= last; ++tick) {
    switch (mode_) {
      case Mode::STREAM_PER_GROUP:
        subgroupPub_ = publishDate(subgroupPub_, group, tick);
        break;
      case Mode::STREAM_PER_OBJECT:
        publishDate(group, tick);
        break;
      case Mode::DATAGRAM:
        publishDategram(group, tick);
        break;
    }
  }
}

std::shared_ptr<SubgroupConsumer> DatePublisher::publishDate(
    std::shared_ptr<SubgroupConsumer> subgroupPublisher,
    uint64_t group,
    uint64_t second) {
  uint64_t subgroup = 0;
  uint64_t object = second;
  if (!subgroupPublisher) {
    auto begun = forwarder_.beginSubgroup(group, subgroup, /*priority=*/0);
    if (begun.hasError()) {
      XLOG(DBG1) << "beginSubgroup failed: " << begun.error().what();
      return nullptr;
    }
    subgroupPublisher = std::move(begun.value());
  }
  folly::Expected<folly::Unit, MoQPublishError> res{folly::unit};
  if (object == 0) {
    res =
        subgroupPublisher->object(0, minutePayload(group), kExtensions, false);
  }
  object++;
  if (res.hasValue()) {
    res = subgroupPublisher->object(
        object, secondPayload(object), noExtensions(), false);
  }
  if (res.hasError()) {
    // The forwarder may have detached the subgroup. The next tick opens a
    // new one.
    XLOG(DBG1) << "subgroup write failed: " << res.error().what();
    return nullptr;
  }
  if (object >= ticksPerMinute_) {
    object++;
    subgroupPublisher->endOfGroup(object);
    return nullptr;
  }
  return subgroupPublisher;
}

void DatePublisher::publishDate(uint64_t group, uint64_t second) {
  uint64_t subgroup = second;
  uint64_t object = second;
  ObjectHeader header{
      group,
      subgroup,
      object,
      /*priorityIn=*/0,
      ObjectStatus::NORMAL,
      noExtensions(),
      std::nullopt};
  if (second == 0) {
    forwarder_.objectStream(header, minutePayload(group));
  }
  header.subgroup++;
  header.id++;
  forwarder_.objectStream(header, secondPayload(header.id));
  if (header.id >= ticksPerMinute_) {
    header.subgroup++;
    header.id++;
    header.status = ObjectStatus::END_OF_GROUP;
    forwarder_.objectStream(header, nullptr);
  }
}

void DatePublisher::publishDategram(uint64_t group, uint64_t second) {
  uint64_t object = second;
  ObjectHeader header{
      group,
      0, // subgroup unused for datagrams
      object,
      /*priorityIn=*/0, // priority
      ObjectStatus::NORMAL,
      noExtensions(),
      std::nullopt};
  if (second == 0) {
    forwarder_.datagram(header, minutePayload(group));
  }
  header.id++;
  forwarder_.datagram(header, secondPayload(header.id));
  if (header.id >= ticksPerMinute_) {
    header.id++;
    header.status = ObjectStatus::END_OF_GROUP;
    forwarder_.datagram(header, nullptr);
  }
}

} // namespace moxygen
