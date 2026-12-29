/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <folly/coro/Baton.h>
#include <folly/coro/BlockingWait.h>
#include <folly/coro/Invoke.h>
#include <folly/futures/ManualTimekeeper.h>
#include <folly/io/IOBuf.h>
#include <folly/io/async/EventBase.h>
#include <folly/portability/GMock.h>
#include <folly/portability/GTest.h>
#include <chrono>
#include <functional>
#include <memory>
#include <optional>
#include <stdexcept>
#include <utility>
#include <vector>

#include "moxygen/events/MoQFollyExecutorImpl.h"
#include "moxygen/proxy/MoQProxy.h"
#include "moxygen/proxy/MoQProxyFetchConsumer.h"
#include "moxygen/proxy/test/RecordingFetchConsumer.h"
#include "moxygen/test/LiveViewerConsumer.h"
#include "moxygen/test/MockMoQSession.h"
#include "moxygen/test/Mocks.h"

namespace moxygen { namespace {

using namespace testing;

const FullTrackName kTrackName{TrackNamespace{{"live"}}, "video"};
const FullTrackName kOtherTrackName{TrackNamespace{{"live"}}, "audio"};

Subscriber::PublishResult acceptedPublish(
    std::shared_ptr<TrackConsumer> consumer,
    RequestID requestID) {
  return Subscriber::PublishConsumerAndReplyTask{
      std::move(consumer),
      folly::coro::makeTask<folly::Expected<PublishOk, PublishError>>(
          PublishOk{.requestID = requestID}),
      /*consumerReady=*/true};
}

class TestUpstreamProvider final : public MoQUpstreamProvider {
 public:
  explicit TestUpstreamProvider(std::shared_ptr<MoQSession> session)
      : session_(std::move(session)) {}

  folly::coro::movable_task<MoQUpstreamSessionResult> getSession(
      const FullTrackName& fullTrackName,
      const TrackRequestParameters&,
      bool fallbackExists) override {
    ++calls;
    lastTrackName = fullTrackName;
    lastFallbackExists = fallbackExists;
    if (beforeReturn) {
      beforeReturn();
    }
    if (exception) {
      throw std::runtime_error(*exception);
    }
    co_return session_;
  }

  size_t calls{0};
  std::optional<FullTrackName> lastTrackName;
  std::optional<bool> lastFallbackExists;
  std::function<void()> beforeReturn;
  std::optional<std::string> exception;

 private:
  std::shared_ptr<MoQSession> session_;
};

// Connects each track through its own upstream session.
class SessionPerTrackProvider final : public MoQUpstreamProvider {
 public:
  void add(FullTrackName fullTrackName, std::shared_ptr<MoQSession> session) {
    sessions_.emplace_back(std::move(fullTrackName), std::move(session));
  }

  folly::coro::movable_task<MoQUpstreamSessionResult> getSession(
      const FullTrackName& fullTrackName,
      const TrackRequestParameters&,
      bool) override {
    for (const auto& [name, session] : sessions_) {
      if (name == fullTrackName) {
        co_return session;
      }
    }
    co_return folly::makeUnexpected(MoQUpstreamProviderError{"no session"});
  }

 private:
  std::vector<std::pair<FullTrackName, std::shared_ptr<MoQSession>>> sessions_;
};

class MoQProxyTest : public Test {
 protected:
  void SetUp() override {
    executor_ = std::make_shared<MoQFollyExecutorImpl>(&eventBase_);
    upstreamSession_ =
        std::make_shared<NiceMock<test::MockMoQSession>>(executor_);
    ON_CALL(*upstreamSession_, getNegotiatedVersion())
        .WillByDefault(Return(kVersionDraftCurrent));
    provider_ = std::make_shared<TestUpstreamProvider>(upstreamSession_);
    proxy_ = MoQProxy::create({provider_});
  }

  std::shared_ptr<NiceMock<test::MockMoQSession>> makeDownstreamSession() {
    auto session = std::make_shared<NiceMock<test::MockMoQSession>>(executor_);
    ON_CALL(*session, getNegotiatedVersion())
        .WillByDefault(Return(kVersionDraftCurrent));
    return session;
  }

  std::shared_ptr<NiceMock<MockTrackConsumer>> makeConsumer() {
    auto consumer = std::make_shared<NiceMock<MockTrackConsumer>>();
    ON_CALL(*consumer, setTrackAlias(_))
        .WillByDefault(
            Return(folly::makeExpected<MoQPublishError>(folly::unit)));
    ON_CALL(*consumer, publishDone(_))
        .WillByDefault(
            Return(folly::makeExpected<MoQPublishError>(folly::unit)));
    return consumer;
  }

  SubscribeRequest makeSubscribeRequest(
      RequestID requestID,
      FullTrackName fullTrackName = kTrackName) {
    auto request = SubscribeRequest::make(fullTrackName);
    request.requestID = requestID;
    return request;
  }

  Fetch makeFetch(RequestID requestID) {
    return Fetch(
        requestID,
        kTrackName,
        AbsoluteLocation{0, 0},
        AbsoluteLocation{1, 0},
        7,
        GroupOrder::OldestFirst);
  }

  PublishRequest makePublish(RequestID requestID) {
    return PublishRequest{
        .requestID = requestID,
        .fullTrackName = kTrackName,
        .trackAlias = TrackAlias(9),
        .groupOrder = GroupOrder::OldestFirst,
        .largest = AbsoluteLocation{10, 2},
        .forward = true};
  }

  std::shared_ptr<NiceMock<MockSubscriptionHandle>> makeUpstreamHandle(
      RequestID requestID) {
    SubscribeOk subscribeOk{
        .requestID = requestID,
        .trackAlias = TrackAlias(requestID.value),
        .groupOrder = GroupOrder::OldestFirst,
        .largest = AbsoluteLocation{10, 2}};
    return std::make_shared<NiceMock<MockSubscriptionHandle>>(
        std::move(subscribeOk));
  }

  std::shared_ptr<NiceMock<MockFetchHandle>> makeFetchHandle(
      RequestID requestID) {
    return std::make_shared<NiceMock<MockFetchHandle>>(FetchOk{
        .requestID = requestID,
        .groupOrder = GroupOrder::OldestFirst,
        .endOfTrack = 1,
        .endLocation = AbsoluteLocation{1, 0}});
  }

  template <typename Func>
  auto withSessionContext(std::shared_ptr<MoQSession> session, Func&& func)
      -> decltype(func()) {
    folly::RequestContextScopeGuard guard;
    folly::RequestContext::get()->setContextData(
        sessionRequestToken(),
        std::make_unique<MoQSession::MoQSessionRequestData>(
            std::move(session)));
    return func();
  }

  Publisher::SubscribeResult subscribe(
      std::shared_ptr<MoQSession> session,
      SubscribeRequest request,
      std::shared_ptr<TrackConsumer> consumer = nullptr) {
    if (!consumer) {
      consumer = makeConsumer();
    }
    return withSessionContext(std::move(session), [&]() {
      return folly::coro::blockingWait(
          proxy_->subscribe(std::move(request), std::move(consumer)),
          &eventBase_);
    });
  }

  Publisher::FetchResult fetch(
      std::shared_ptr<MoQSession> session,
      Fetch request,
      std::shared_ptr<FetchConsumer> consumer = nullptr) {
    if (!consumer) {
      consumer = std::make_shared<NiceMock<MockFetchConsumer>>();
    }
    return withSessionContext(std::move(session), [&]() {
      return folly::coro::blockingWait(
          proxy_->fetch(std::move(request), std::move(consumer)), &eventBase_);
    });
  }

  Subscriber::PublishResult publish(
      std::shared_ptr<MoQSession> session,
      PublishRequest request,
      std::shared_ptr<Publisher::SubscriptionHandle> handle) {
    return withSessionContext(std::move(session), [&]() {
      return proxy_->publish(std::move(request), std::move(handle));
    });
  }

  static const folly::RequestToken& sessionRequestToken() {
    static folly::RequestToken token("moq_session");
    return token;
  }

  folly::EventBase eventBase_;
  std::shared_ptr<MoQFollyExecutorImpl> executor_;
  std::shared_ptr<NiceMock<test::MockMoQSession>> upstreamSession_;
  std::shared_ptr<TestUpstreamProvider> provider_;
  std::shared_ptr<MoQProxy> proxy_;
};

TEST_F(MoQProxyTest, EstablishesUpstreamSubscription) {
  auto upstreamHandle = makeUpstreamHandle(RequestID(100));
  EXPECT_CALL(*upstreamSession_, subscribe(_, _))
      .WillOnce(Invoke(
          [upstreamHandle](SubscribeRequest, std::shared_ptr<TrackConsumer>)
              -> folly::coro::movable_task<Publisher::SubscribeResult> {
            co_return Publisher::SubscribeResult(upstreamHandle);
          }));

  auto result =
      subscribe(makeDownstreamSession(), makeSubscribeRequest(RequestID(1)));

  ASSERT_TRUE(result.hasValue());
  EXPECT_EQ(provider_->calls, 1);
  EXPECT_EQ(provider_->lastTrackName, kTrackName);
  result.value()->unsubscribe();
}

TEST_F(MoQProxyTest, ExportsUpstreamTimeToFirstSubscribeObject) {
  auto stats = std::make_shared<NiceMock<MockMoQProxyStats>>();
  proxy_ =
      MoQProxy::create({provider_}, MoQProxyOptions{.statsCallback = stats});
  auto upstreamHandle = makeUpstreamHandle(RequestID(100));
  std::shared_ptr<TrackConsumer> upstreamConsumer;
  EXPECT_CALL(*upstreamSession_, subscribe(_, _))
      .WillOnce(Invoke(
          [&](SubscribeRequest, std::shared_ptr<TrackConsumer> consumer)
              -> folly::coro::movable_task<Publisher::SubscribeResult> {
            upstreamConsumer = std::move(consumer);
            co_return Publisher::SubscribeResult(upstreamHandle);
          }));
  auto consumer = makeConsumer();
  ON_CALL(*consumer, datagram(_, _, _))
      .WillByDefault(Return(folly::makeExpected<MoQPublishError>(folly::unit)));
  auto result = subscribe(
      makeDownstreamSession(), makeSubscribeRequest(RequestID(1)), consumer);
  ASSERT_TRUE(result.hasValue());
  ASSERT_NE(upstreamConsumer, nullptr);
  EXPECT_CALL(*stats, recordUpstreamTimeToFirstSubscribeObject(_)).Times(1);

  EXPECT_TRUE(upstreamConsumer->datagram(
      ObjectHeader(11, 0, 0, kDefaultPriority, uint64_t(0)), nullptr, true));
  result.value()->unsubscribe();
}

TEST_F(MoQProxyTest, ExportsUpstreamTimeToFirstFetchObject) {
  auto stats = std::make_shared<StrictMock<MockMoQProxyStats>>();
  proxy_ =
      MoQProxy::create({provider_}, MoQProxyOptions{.statsCallback = stats});
  auto upstreamHandle = makeFetchHandle(RequestID(100));
  EXPECT_CALL(*stats, recordUpstreamTimeToFirstFetchObject(_)).Times(1);
  EXPECT_CALL(*upstreamSession_, fetch(_, _))
      .WillOnce(
          [upstreamHandle](Fetch, std::shared_ptr<FetchConsumer> consumer)
              -> folly::coro::movable_task<Publisher::FetchResult> {
            EXPECT_TRUE(consumer->object(0, 0, 0, nullptr));
            EXPECT_TRUE(consumer->object(0, 0, 1, nullptr));
            co_return upstreamHandle;
          });

  auto result = fetch(
      makeDownstreamSession(),
      makeFetch(RequestID(1)),
      std::make_shared<test::RecordingFetchConsumer>());

  EXPECT_TRUE(result.hasValue());
}

class MoQProxyFetchFirstObjectTest : public Test {
 protected:
  std::chrono::steady_clock::time_point now_{};
  std::shared_ptr<StrictMock<MockMoQProxyStats>> stats_{
      std::make_shared<StrictMock<MockMoQProxyStats>>()};
  std::shared_ptr<test::RecordingFetchConsumer> downstream_{
      std::make_shared<test::RecordingFetchConsumer>()};
  MoQProxyFetchConsumer consumer_{downstream_, stats_, [this] { return now_; }};
};

TEST_F(
    MoQProxyFetchFirstObjectTest,
    StartsAtFetchAndRecordsOnlyFirstDataObject) {
  now_ += std::chrono::milliseconds(100);
  consumer_.startTimeToFirstObject();
  now_ += std::chrono::milliseconds(5);
  consumer_.checkpoint();
  EXPECT_TRUE(consumer_.endOfGroup(0, 0, 0, false));
  EXPECT_TRUE(consumer_.endOfUnknownRange(1, 0, false));
  now_ += std::chrono::milliseconds(8);
  EXPECT_CALL(*stats_, recordUpstreamTimeToFirstFetchObject(13));

  EXPECT_TRUE(consumer_.object(2, 0, 0, nullptr, noExtensions(), false, false));
  now_ += std::chrono::milliseconds(10);
  EXPECT_TRUE(consumer_.object(2, 0, 1, nullptr, noExtensions(), true, false));
}

TEST_F(MoQProxyFetchFirstObjectTest, StreamingRecordsWhenObjectBegins) {
  consumer_.startTimeToFirstObject();
  now_ += std::chrono::milliseconds(17);
  EXPECT_CALL(*stats_, recordUpstreamTimeToFirstFetchObject(17));

  EXPECT_TRUE(consumer_.beginObject(
      0, 0, 0, 4, folly::IOBuf::copyBuffer(""), noExtensions()));
  now_ += std::chrono::milliseconds(100);
  EXPECT_TRUE(consumer_.objectPayload(folly::IOBuf::copyBuffer("data"), true));
}

TEST_F(MoQProxyFetchFirstObjectTest, ImmediateObjectRecordsZeroDuration) {
  consumer_.startTimeToFirstObject();
  EXPECT_CALL(*stats_, recordUpstreamTimeToFirstFetchObject(0));

  EXPECT_TRUE(consumer_.object(0, 0, 0, nullptr, noExtensions(), true, false));
}

TEST_F(MoQProxyFetchFirstObjectTest, EmptyFetchDoesNotRecord) {
  consumer_.startTimeToFirstObject();

  EXPECT_TRUE(consumer_.endOfGroup(0, 0, 0, false));
  EXPECT_TRUE(consumer_.endOfFetch());
}

TEST_F(MoQProxyFetchFirstObjectTest, DetachedAttemptIgnoresLateData) {
  consumer_.startTimeToFirstObject();
  consumer_.detach();

  EXPECT_TRUE(consumer_.object(0, 0, 0, nullptr, noExtensions(), true, false)
                  .hasError());
  EXPECT_TRUE(downstream_->log.empty());
}

TEST_F(MoQProxyFetchFirstObjectTest, ResetBeforeFirstObjectDoesNotRecord) {
  consumer_.startTimeToFirstObject();
  consumer_.reset(ResetStreamErrorCode::CANCELLED);

  EXPECT_EQ(downstream_->resetCode, ResetStreamErrorCode::CANCELLED);
  EXPECT_TRUE(downstream_->log.empty());
}

TEST_F(MoQProxyTest, FillOpensAndResets) {
  auto upstreamHandle = makeUpstreamHandle(RequestID(100));
  SubscribeRequest upstreamRequest;
  EXPECT_CALL(*upstreamSession_, subscribe(_, _))
      .WillOnce(Invoke(
          [&](SubscribeRequest request, std::shared_ptr<TrackConsumer>)
              -> folly::coro::movable_task<Publisher::SubscribeResult> {
            upstreamRequest = std::move(request);
            co_return Publisher::SubscribeResult(upstreamHandle);
          }));
  auto fill = std::make_shared<NiceMock<MockFetchConsumer>>();
  EXPECT_CALL(*fill, reset(ResetStreamErrorCode::INTERNAL_ERROR));
  auto consumer = makeConsumer();
  EXPECT_CALL(*consumer, beginFill(RequestID(1))).WillOnce(Return(fill));
  auto request = makeSubscribeRequest(RequestID(1));
  request.fill =
      FillParameters{LocationFilter::absoluteStart({8, 0}), {}, {}, {}};

  auto result =
      subscribe(makeDownstreamSession(), std::move(request), consumer);

  ASSERT_TRUE(result.hasValue());
  EXPECT_FALSE(upstreamRequest.fill.has_value());
  result.value()->unsubscribe();
}

TEST_F(MoQProxyTest, RejectsSwitchOptionsItCannotRun) {
  auto withSwitch = [](MoQProxySwitchOptions upstreamSwitch) {
    MoQProxyOptions options;
    options.upstreamSwitch = upstreamSwitch;
    return options;
  };
  using std::chrono::milliseconds;
  EXPECT_THROW(
      MoQProxy::create({provider_}, withSwitch({.deadline = milliseconds(-1)})),
      std::invalid_argument);
  EXPECT_THROW(
      MoQProxy::create(
          {provider_}, withSwitch({.maxStartDelay = milliseconds(-1)})),
      std::invalid_argument);
  EXPECT_THROW(
      MoQProxy::create(
          {provider_}, withSwitch({.reorderGrace = milliseconds(-1)})),
      std::invalid_argument);
  EXPECT_THROW(
      MoQProxy::create({provider_}, withSwitch({.minTail = milliseconds(-1)})),
      std::invalid_argument);
  EXPECT_THROW(
      MoQProxy::create(
          {provider_}, withSwitch({.tailMargin = milliseconds(-1)})),
      std::invalid_argument);
  EXPECT_THROW(
      MoQProxy::create(
          {provider_}, withSwitch({.defaultGroupDuration = milliseconds(-1)})),
      std::invalid_argument);
  EXPECT_THROW(
      MoQProxy::create(
          {provider_}, withSwitch({.retryBackoff = milliseconds(0)})),
      std::invalid_argument);
  EXPECT_THROW(
      MoQProxy::create(
          {provider_},
          withSwitch(
              {.retryBackoff = milliseconds(100),
               .maxRetryBackoff = milliseconds(50)})),
      std::invalid_argument);
  EXPECT_NO_THROW(
      MoQProxy::create(
          {provider_},
          withSwitch(
              {.deadline = milliseconds(0),
               .maxStartDelay = milliseconds(0),
               .reorderGrace = milliseconds(0),
               .minTail = milliseconds(0),
               .tailMargin = milliseconds(0),
               .defaultGroupDuration = milliseconds(0)})));
}

TEST_F(MoQProxyTest, TriesUpstreamProvidersInOrder) {
  auto fallbackSession =
      std::make_shared<NiceMock<test::MockMoQSession>>(executor_);
  ON_CALL(*fallbackSession, getNegotiatedVersion())
      .WillByDefault(Return(kVersionDraftCurrent));
  auto fallbackProvider =
      std::make_shared<TestUpstreamProvider>(fallbackSession);
  proxy_ = MoQProxy::create({provider_, fallbackProvider});

  EXPECT_CALL(*upstreamSession_, subscribe(_, _))
      .WillOnce(Invoke(
          [](SubscribeRequest, std::shared_ptr<TrackConsumer>)
              -> folly::coro::movable_task<Publisher::SubscribeResult> {
            co_return folly::makeUnexpected(
                SubscribeError{
                    RequestID(100),
                    SubscribeErrorCode::INTERNAL_ERROR,
                    "primary unavailable"});
          }));
  auto upstreamHandle = makeUpstreamHandle(RequestID(101));
  EXPECT_CALL(*fallbackSession, subscribe(_, _))
      .WillOnce(Invoke(
          [upstreamHandle](SubscribeRequest, std::shared_ptr<TrackConsumer>)
              -> folly::coro::movable_task<Publisher::SubscribeResult> {
            co_return Publisher::SubscribeResult(upstreamHandle);
          }));

  auto result =
      subscribe(makeDownstreamSession(), makeSubscribeRequest(RequestID(1)));

  ASSERT_TRUE(result.hasValue());
  EXPECT_EQ(provider_->calls, 1);
  EXPECT_EQ(fallbackProvider->calls, 1);
  EXPECT_EQ(provider_->lastFallbackExists, true);
  EXPECT_EQ(fallbackProvider->lastFallbackExists, false);
  result.value()->unsubscribe();
}

TEST_F(MoQProxyTest, ReusesTrackForMatchingSubscriptions) {
  auto upstreamHandle = makeUpstreamHandle(RequestID(100));
  EXPECT_CALL(*upstreamSession_, subscribe(_, _))
      .WillOnce(Invoke(
          [upstreamHandle](SubscribeRequest, std::shared_ptr<TrackConsumer>)
              -> folly::coro::movable_task<Publisher::SubscribeResult> {
            co_return Publisher::SubscribeResult(upstreamHandle);
          }));

  auto first =
      subscribe(makeDownstreamSession(), makeSubscribeRequest(RequestID(1)));
  auto second =
      subscribe(makeDownstreamSession(), makeSubscribeRequest(RequestID(2)));

  ASSERT_TRUE(first.hasValue());
  ASSERT_TRUE(second.hasValue());
  EXPECT_EQ(provider_->calls, 1);
  first.value()->unsubscribe();
  second.value()->unsubscribe();
}

TEST_F(MoQProxyTest, CreatesSeparateTracksForDifferentNames) {
  auto videoHandle = makeUpstreamHandle(RequestID(100));
  auto audioHandle = makeUpstreamHandle(RequestID(101));
  EXPECT_CALL(*upstreamSession_, subscribe(_, _))
      .WillOnce(Invoke(
          [videoHandle](SubscribeRequest, std::shared_ptr<TrackConsumer>)
              -> folly::coro::movable_task<Publisher::SubscribeResult> {
            co_return Publisher::SubscribeResult(videoHandle);
          }))
      .WillOnce(Invoke(
          [audioHandle](SubscribeRequest, std::shared_ptr<TrackConsumer>)
              -> folly::coro::movable_task<Publisher::SubscribeResult> {
            co_return Publisher::SubscribeResult(audioHandle);
          }));

  auto video =
      subscribe(makeDownstreamSession(), makeSubscribeRequest(RequestID(1)));
  auto audio = subscribe(
      makeDownstreamSession(),
      makeSubscribeRequest(RequestID(2), kOtherTrackName));

  ASSERT_TRUE(video.hasValue());
  ASSERT_TRUE(audio.hasValue());
  EXPECT_EQ(provider_->calls, 2);
  video.value()->unsubscribe();
  audio.value()->unsubscribe();
}

TEST_F(MoQProxyTest, ViewerOfTracksFromSeparateUpstreamsGetsDistinctAliases) {
  auto provider = std::make_shared<SessionPerTrackProvider>();
  for (const auto& name : {kTrackName, kOtherTrackName}) {
    auto upstream = makeDownstreamSession();
    // Each upstream session numbers its aliases independently, so both
    // answer with alias 0.
    EXPECT_CALL(*upstream, subscribe(_, _))
        .WillOnce(Invoke(
            [](SubscribeRequest request, std::shared_ptr<TrackConsumer> cb)
                -> folly::coro::movable_task<Publisher::SubscribeResult> {
              EXPECT_TRUE(cb->setTrackAlias(TrackAlias(0)).hasValue());
              co_return Publisher::SubscribeResult(
                  std::make_shared<NiceMock<MockSubscriptionHandle>>(
                      SubscribeOk{
                          .requestID = request.requestID,
                          .trackAlias = TrackAlias(0),
                          .groupOrder = GroupOrder::OldestFirst,
                          .largest = AbsoluteLocation{10, 2}}));
            }));
    provider->add(name, upstream);
  }
  proxy_ = MoQProxy::create({provider});
  auto firstViewer = makeDownstreamSession();
  auto firstVideo = subscribe(firstViewer, makeSubscribeRequest(RequestID(0)));
  auto firstAudio = subscribe(
      firstViewer, makeSubscribeRequest(RequestID(2), kOtherTrackName));
  ASSERT_TRUE(firstVideo.hasValue());
  ASSERT_TRUE(firstAudio.hasValue());

  auto viewer = makeDownstreamSession();
  auto videoConsumer = makeConsumer();
  auto audioConsumer = makeConsumer();
  EXPECT_CALL(*videoConsumer, setTrackAlias(TrackAlias(4)));
  EXPECT_CALL(*audioConsumer, setTrackAlias(TrackAlias(6)));
  auto video =
      subscribe(viewer, makeSubscribeRequest(RequestID(4)), videoConsumer);
  auto audio = subscribe(
      viewer,
      makeSubscribeRequest(RequestID(6), kOtherTrackName),
      audioConsumer);

  ASSERT_TRUE(video.hasValue());
  ASSERT_TRUE(audio.hasValue());
  EXPECT_EQ(video.value()->subscribeOk().trackAlias, TrackAlias(4));
  EXPECT_EQ(audio.value()->subscribeOk().trackAlias, TrackAlias(6));
  for (auto* result : {&firstVideo, &firstAudio, &video, &audio}) {
    result->value()->unsubscribe();
  }
}

TEST_F(MoQProxyTest, SessionGoawayReachesEveryTrackOnThatSession) {
  auto statsCallback = std::make_shared<NiceMock<MockMoQProxyStats>>();
  MoQProxyOptions options;
  options.statsCallback = statsCallback;
  proxy_ = MoQProxy::create({provider_}, std::move(options));
  EXPECT_CALL(*statsCallback, onUpstreamSessionGoaway()).Times(1);
  EXPECT_CALL(*statsCallback, onUpstreamGoaway()).Times(2);
  EXPECT_CALL(*statsCallback, onUpstreamRequestStreamGoaway()).Times(0);
  EXPECT_CALL(*statsCallback, onGracefulSwitchStarted()).Times(2);
  auto videoHandle = makeUpstreamHandle(RequestID(100));
  auto audioHandle = makeUpstreamHandle(RequestID(101));
  EXPECT_CALL(*upstreamSession_, subscribe(_, _))
      .WillOnce(Invoke(
          [videoHandle](SubscribeRequest, std::shared_ptr<TrackConsumer>)
              -> folly::coro::movable_task<Publisher::SubscribeResult> {
            co_return Publisher::SubscribeResult(videoHandle);
          }))
      .WillOnce(Invoke(
          [audioHandle](SubscribeRequest, std::shared_ptr<TrackConsumer>)
              -> folly::coro::movable_task<Publisher::SubscribeResult> {
            co_return Publisher::SubscribeResult(audioHandle);
          }));
  auto video =
      subscribe(makeDownstreamSession(), makeSubscribeRequest(RequestID(1)));
  auto audio = subscribe(
      makeDownstreamSession(),
      makeSubscribeRequest(RequestID(2), kOtherTrackName));
  ASSERT_TRUE(video.hasValue());
  ASSERT_TRUE(audio.hasValue());

  static_cast<MoQControlCodec::ControlCallback&>(*upstreamSession_)
      .onGoaway(Goaway{});

  EXPECT_EQ(proxy_->switchStats().upstreamGoaways, 2);
  EXPECT_EQ(proxy_->switchStats().sessionGoaways, 1);
  EXPECT_EQ(proxy_->switchStats().requestStreamGoaways, 0);
  EXPECT_EQ(proxy_->switchStats().gracefulSwitches.started, 2);
  video.value()->unsubscribe();
  audio.value()->unsubscribe();
}

TEST_F(MoQProxyTest, RecreatesTrackAfterLastSubscriberLeaves) {
  auto firstUpstreamHandle = makeUpstreamHandle(RequestID(100));
  auto secondUpstreamHandle = makeUpstreamHandle(RequestID(101));
  EXPECT_CALL(*upstreamSession_, subscribe(_, _))
      .WillOnce(Invoke(
          [firstUpstreamHandle](
              SubscribeRequest, std::shared_ptr<TrackConsumer>)
              -> folly::coro::movable_task<Publisher::SubscribeResult> {
            co_return Publisher::SubscribeResult(firstUpstreamHandle);
          }))
      .WillOnce(Invoke(
          [secondUpstreamHandle](
              SubscribeRequest, std::shared_ptr<TrackConsumer>)
              -> folly::coro::movable_task<Publisher::SubscribeResult> {
            co_return Publisher::SubscribeResult(secondUpstreamHandle);
          }));

  auto first =
      subscribe(makeDownstreamSession(), makeSubscribeRequest(RequestID(1)));
  ASSERT_TRUE(first.hasValue());
  EXPECT_CALL(*firstUpstreamHandle, unsubscribe(testing::_));
  first.value()->unsubscribe();

  auto second =
      subscribe(makeDownstreamSession(), makeSubscribeRequest(RequestID(2)));
  ASSERT_TRUE(second.hasValue());
  EXPECT_EQ(provider_->calls, 2);
  EXPECT_CALL(*secondUpstreamHandle, unsubscribe(testing::_));
  second.value()->unsubscribe();
}

TEST_F(MoQProxyTest, CloseEndsViewersWithGoingAwayAndRejectsNewSubscriptions) {
  auto upstreamHandle = makeUpstreamHandle(RequestID(100));
  auto downstreamConsumer = makeConsumer();
  EXPECT_CALL(*upstreamSession_, subscribe(_, _))
      .WillOnce(Invoke(
          [upstreamHandle](SubscribeRequest, std::shared_ptr<TrackConsumer>)
              -> folly::coro::movable_task<Publisher::SubscribeResult> {
            co_return Publisher::SubscribeResult(upstreamHandle);
          }));
  auto result = subscribe(
      makeDownstreamSession(),
      makeSubscribeRequest(RequestID(1)),
      downstreamConsumer);
  ASSERT_TRUE(result.hasValue());

  EXPECT_CALL(*upstreamHandle, unsubscribe(testing::_));
  EXPECT_CALL(
      *downstreamConsumer,
      publishDone(
          Field(&PublishDone::statusCode, PublishDoneStatusCode::GOING_AWAY)));
  proxy_->close();

  auto rejected =
      subscribe(makeDownstreamSession(), makeSubscribeRequest(RequestID(2)));
  ASSERT_TRUE(rejected.hasError());
  EXPECT_EQ(rejected.error().requestID, RequestID(2));
  EXPECT_EQ(rejected.error().errorCode, SubscribeErrorCode::GOING_AWAY);
  EXPECT_EQ(provider_->calls, 1);
}

TEST_F(MoQProxyTest, ForwardsPublish) {
  auto upstreamConsumer = makeConsumer();
  auto handle = makeUpstreamHandle(RequestID(1));
  PublishRequest upstreamRequest;
  std::shared_ptr<Publisher::SubscriptionHandle> upstreamHandle;
  EXPECT_CALL(*upstreamSession_, publish(_, _))
      .WillOnce(
          [&](PublishRequest request,
              std::shared_ptr<Publisher::SubscriptionHandle> publishHandle) {
            upstreamRequest = std::move(request);
            upstreamHandle = std::move(publishHandle);
            return acceptedPublish(upstreamConsumer, RequestID(100));
          });

  auto result =
      publish(makeDownstreamSession(), makePublish(RequestID(7)), handle);

  ASSERT_TRUE(result.hasValue());
  EXPECT_FALSE(result->consumerReady);
  auto reply = folly::coro::blockingWait(std::move(result->reply), &eventBase_);
  ASSERT_TRUE(reply.hasValue());
  EXPECT_EQ(reply->requestID, RequestID(7));
  EXPECT_EQ(provider_->calls, 1);
  EXPECT_EQ(provider_->lastTrackName, kTrackName);
  EXPECT_EQ(upstreamRequest.requestID, RequestID(7));
  EXPECT_EQ(upstreamRequest.fullTrackName, kTrackName);
  EXPECT_EQ(upstreamHandle, handle);

  EXPECT_CALL(*upstreamConsumer, setTrackAlias(_)).Times(0);
  EXPECT_TRUE(result->consumer->setTrackAlias(TrackAlias(7)).hasValue());
  EXPECT_CALL(*upstreamConsumer, datagram(_, _, true))
      .WillOnce(Return(folly::unit));
  EXPECT_TRUE(result->consumer
                  ->datagram(
                      ObjectHeader{},
                      folly::IOBuf::copyBuffer("x"),
                      /*lastInGroup=*/true)
                  .hasValue());
}

TEST_F(MoQProxyTest, PublishFallsBackToNextProvider) {
  auto fallbackSession =
      std::make_shared<NiceMock<test::MockMoQSession>>(executor_);
  auto fallbackProvider =
      std::make_shared<TestUpstreamProvider>(fallbackSession);
  proxy_ = MoQProxy::create({provider_, fallbackProvider});

  EXPECT_CALL(*upstreamSession_, publish(_, _))
      .WillOnce([](const PublishRequest& request, auto) {
        return Subscriber::PublishResult(
            folly::makeUnexpected(
                PublishError{
                    request.requestID,
                    PublishErrorCode::INTERNAL_ERROR,
                    "unavailable"}));
      });
  auto upstreamConsumer = makeConsumer();
  EXPECT_CALL(*fallbackSession, publish(_, _))
      .WillOnce([upstreamConsumer](const PublishRequest&, auto) {
        return acceptedPublish(upstreamConsumer, RequestID(101));
      });

  auto result = publish(
      makeDownstreamSession(),
      makePublish(RequestID(8)),
      makeUpstreamHandle(RequestID(1)));
  ASSERT_TRUE(result.hasValue());
  auto reply = folly::coro::blockingWait(std::move(result->reply), &eventBase_);

  ASSERT_TRUE(reply.hasValue());
  EXPECT_EQ(reply->requestID, RequestID(8));
  EXPECT_EQ(provider_->lastFallbackExists, true);
  EXPECT_EQ(fallbackProvider->lastFallbackExists, false);
}

TEST_F(MoQProxyTest, PublishReplyErrorFallsBackToNextProvider) {
  auto fallbackSession =
      std::make_shared<NiceMock<test::MockMoQSession>>(executor_);
  auto fallbackProvider =
      std::make_shared<TestUpstreamProvider>(fallbackSession);
  proxy_ = MoQProxy::create({provider_, fallbackProvider});

  auto rejectedConsumer = makeConsumer();
  EXPECT_CALL(*upstreamSession_, publish(_, _))
      .WillOnce([rejectedConsumer](const PublishRequest& request, auto) {
        return Subscriber::PublishConsumerAndReplyTask{
            rejectedConsumer,
            folly::coro::makeTask<folly::Expected<PublishOk, PublishError>>(
                folly::makeUnexpected(
                    PublishError{
                        request.requestID,
                        PublishErrorCode::INTERNAL_ERROR,
                        "rejected"})),
            /*consumerReady=*/true};
      });
  auto fallbackConsumer = makeConsumer();
  EXPECT_CALL(*fallbackSession, publish(_, _))
      .WillOnce([fallbackConsumer](const PublishRequest&, auto) {
        return acceptedPublish(fallbackConsumer, RequestID(101));
      });

  auto result = publish(
      makeDownstreamSession(),
      makePublish(RequestID(9)),
      makeUpstreamHandle(RequestID(1)));
  ASSERT_TRUE(result.hasValue());
  auto reply = folly::coro::blockingWait(std::move(result->reply), &eventBase_);

  ASSERT_TRUE(reply.hasValue());
  EXPECT_EQ(reply->requestID, RequestID(9));
  EXPECT_CALL(*rejectedConsumer, datagram(_, _, _)).Times(0);
  EXPECT_CALL(*fallbackConsumer, datagram(_, _, true))
      .WillOnce(Return(folly::unit));
  EXPECT_TRUE(result->consumer
                  ->datagram(
                      ObjectHeader{},
                      folly::IOBuf::copyBuffer("x"),
                      /*lastInGroup=*/true)
                  .hasValue());
}

TEST_F(MoQProxyTest, PublishSkipsDownstreamSession) {
  auto fallbackSession =
      std::make_shared<NiceMock<test::MockMoQSession>>(executor_);
  auto fallbackProvider =
      std::make_shared<TestUpstreamProvider>(fallbackSession);
  proxy_ = MoQProxy::create({provider_, fallbackProvider});

  EXPECT_CALL(*upstreamSession_, publish(_, _)).Times(0);
  auto fallbackConsumer = makeConsumer();
  EXPECT_CALL(*fallbackSession, publish(_, _))
      .WillOnce([fallbackConsumer](const PublishRequest&, auto) {
        return acceptedPublish(fallbackConsumer, RequestID(101));
      });

  auto result = publish(
      upstreamSession_,
      makePublish(RequestID(10)),
      makeUpstreamHandle(RequestID(1)));
  ASSERT_TRUE(result.hasValue());
  auto reply = folly::coro::blockingWait(std::move(result->reply), &eventBase_);

  ASSERT_TRUE(reply.hasValue());
  EXPECT_EQ(reply->requestID, RequestID(10));
  EXPECT_EQ(provider_->lastFallbackExists, true);
  EXPECT_EQ(fallbackProvider->lastFallbackExists, false);
}

TEST_F(MoQProxyTest, PublishProviderExceptionIsReturned) {
  provider_->exception = "provider failed";

  auto result = publish(
      makeDownstreamSession(),
      makePublish(RequestID(9)),
      makeUpstreamHandle(RequestID(1)));
  ASSERT_TRUE(result.hasValue());
  auto reply = folly::coro::blockingWait(std::move(result->reply), &eventBase_);

  ASSERT_TRUE(reply.hasError());
  EXPECT_EQ(reply.error().requestID, RequestID(9));
  EXPECT_EQ(reply.error().errorCode, PublishErrorCode::INTERNAL_ERROR);
  EXPECT_THAT(reply.error().reasonPhrase, HasSubstr("provider failed"));
}

TEST_F(MoQProxyTest, CloseDuringPublishSessionLookupReturnsGoingAway) {
  std::weak_ptr<MoQProxy> proxy = proxy_;
  provider_->beforeReturn = [proxy] {
    if (auto locked = proxy.lock()) {
      locked->close();
    }
  };
  EXPECT_CALL(*upstreamSession_, publish(_, _)).Times(0);

  auto result = publish(
      makeDownstreamSession(),
      makePublish(RequestID(10)),
      makeUpstreamHandle(RequestID(1)));
  ASSERT_TRUE(result.hasValue());
  auto reply = folly::coro::blockingWait(std::move(result->reply), &eventBase_);

  ASSERT_TRUE(reply.hasError());
  EXPECT_EQ(reply.error().requestID, RequestID(10));
  EXPECT_EQ(reply.error().errorCode, PublishErrorCode::GOING_AWAY);
}

TEST_F(MoQProxyTest, CloseDuringPublishReplyReturnsGoingAway) {
  auto upstreamConsumer = makeConsumer();
  std::weak_ptr<MoQProxy> proxy = proxy_;
  EXPECT_CALL(*upstreamConsumer, publishDone(_))
      .WillOnce(Return(folly::makeExpected<MoQPublishError>(folly::unit)));
  EXPECT_CALL(*upstreamSession_, publish(_, _))
      .WillOnce([upstreamConsumer, proxy](const PublishRequest& request, auto) {
        auto reply = folly::coro::co_invoke(
            [proxy, requestID = request.requestID]()
                -> folly::coro::movable_task<
                    folly::Expected<PublishOk, PublishError>> {
              if (auto locked = proxy.lock()) {
                locked->close();
              }
              co_return PublishOk{.requestID = requestID};
            });
        return Subscriber::PublishConsumerAndReplyTask{
            upstreamConsumer, std::move(reply), /*consumerReady=*/true};
      });

  auto result = publish(
      makeDownstreamSession(),
      makePublish(RequestID(11)),
      makeUpstreamHandle(RequestID(1)));
  ASSERT_TRUE(result.hasValue());
  auto reply = folly::coro::blockingWait(std::move(result->reply), &eventBase_);

  ASSERT_TRUE(reply.hasError());
  EXPECT_EQ(reply.error().requestID, RequestID(11));
  EXPECT_EQ(reply.error().errorCode, PublishErrorCode::GOING_AWAY);
}

TEST_F(MoQProxyTest, CloseRejectsPublish) {
  proxy_->close();

  auto result = publish(
      makeDownstreamSession(),
      makePublish(RequestID(12)),
      makeUpstreamHandle(RequestID(1)));

  ASSERT_TRUE(result.hasError());
  EXPECT_EQ(result.error().requestID, RequestID(12));
  EXPECT_EQ(result.error().errorCode, PublishErrorCode::GOING_AWAY);
  EXPECT_EQ(provider_->calls, 0);
}

TEST_F(MoQProxyTest, ForwardsFetchThroughCache) {
  auto consumer = std::make_shared<NiceMock<MockFetchConsumer>>();
  auto upstreamHandle = makeFetchHandle(RequestID(100));
  Fetch upstreamRequest;
  EXPECT_CALL(*upstreamSession_, fetch(_, _))
      .WillOnce(
          [&](Fetch request, std::shared_ptr<FetchConsumer>)
              -> folly::coro::movable_task<Publisher::FetchResult> {
            upstreamRequest = std::move(request);
            co_return upstreamHandle;
          });

  auto result =
      fetch(makeDownstreamSession(), makeFetch(RequestID(7)), consumer);

  ASSERT_TRUE(result.hasValue());
  EXPECT_EQ(result.value(), upstreamHandle);
  EXPECT_EQ(provider_->calls, 1);
  EXPECT_EQ(provider_->lastTrackName, kTrackName);
  EXPECT_EQ(upstreamRequest.requestID, RequestID(7));
  EXPECT_EQ(upstreamRequest.fullTrackName, kTrackName);
  EXPECT_EQ(upstreamRequest.priority, 7);
  EXPECT_EQ(upstreamRequest.groupOrder, GroupOrder::OldestFirst);
  const auto* range = std::get_if<StandaloneFetch>(&upstreamRequest.args);
  ASSERT_NE(range, nullptr);
  EXPECT_EQ(range->start, AbsoluteLocation(0, 0));
  EXPECT_EQ(range->end, AbsoluteLocation(1, 0));
}

// Standalone FETCH is pure pass-through: nothing is cached or served
// locally, so a repeated request reaches upstream again.
TEST_F(MoQProxyTest, StandaloneFetchesAlwaysReachUpstream) {
  EXPECT_CALL(*upstreamSession_, fetch(_, _))
      .Times(2)
      .WillRepeatedly(
          [this](Fetch request, std::shared_ptr<FetchConsumer> consumer)
              -> folly::coro::movable_task<Publisher::FetchResult> {
            EXPECT_TRUE(consumer
                            ->object(
                                0,
                                0,
                                0,
                                folly::IOBuf::copyBuffer("x"),
                                noExtensions(),
                                /*finFetch=*/true)
                            .hasValue());
            co_return makeFetchHandle(request.requestID);
          });
  auto firstConsumer = std::make_shared<NiceMock<MockFetchConsumer>>();
  auto secondConsumer = std::make_shared<NiceMock<MockFetchConsumer>>();
  EXPECT_CALL(*firstConsumer, object(0, 0, 0, _, _, true, false))
      .WillOnce(Return(folly::unit));
  EXPECT_CALL(*secondConsumer, object(0, 0, 0, _, _, true, false))
      .WillOnce(Return(folly::unit));

  auto first =
      fetch(makeDownstreamSession(), makeFetch(RequestID(1)), firstConsumer);
  auto second =
      fetch(makeDownstreamSession(), makeFetch(RequestID(2)), secondConsumer);

  EXPECT_TRUE(first.hasValue());
  EXPECT_TRUE(second.hasValue());
  EXPECT_EQ(provider_->calls, 2);
  EXPECT_EQ(proxy_->findTrack(kTrackName), nullptr);
  EXPECT_EQ(proxy_->cacheBudget()->used(), 0);
}

// Once an upstream exposed any part of its response, another provider would
// duplicate or contradict it, so its failure is final.
TEST_F(MoQProxyTest, StandaloneFetchDoesNotRetryAfterExposure) {
  auto fallbackSession =
      std::make_shared<NiceMock<test::MockMoQSession>>(executor_);
  auto fallbackProvider =
      std::make_shared<TestUpstreamProvider>(fallbackSession);
  proxy_ = MoQProxy::create({provider_, fallbackProvider});
  EXPECT_CALL(*upstreamSession_, fetch(_, _))
      .WillOnce(
          [](Fetch request, std::shared_ptr<FetchConsumer> consumer)
              -> folly::coro::movable_task<Publisher::FetchResult> {
            consumer->object(0, 0, 0, folly::IOBuf::copyBuffer("x"));
            co_return folly::makeUnexpected(
                FetchError{
                    request.requestID,
                    FetchErrorCode::INTERNAL_ERROR,
                    "failed midway"});
          });
  EXPECT_CALL(*fallbackSession, fetch(_, _)).Times(0);

  auto result = fetch(makeDownstreamSession(), makeFetch(RequestID(8)));

  ASSERT_TRUE(result.hasError());
  EXPECT_EQ(result.error().requestID, RequestID(8));
  EXPECT_EQ(fallbackProvider->calls, 0);
}

// What the first provider's stream delivers after it failed doesn't reach the
// viewer.
TEST_F(MoQProxyTest, FetchFallsBackToNextProvider) {
  auto fallbackSession =
      std::make_shared<NiceMock<test::MockMoQSession>>(executor_);
  auto fallbackProvider =
      std::make_shared<TestUpstreamProvider>(fallbackSession);
  auto stats = std::make_shared<StrictMock<MockMoQProxyStats>>();
  proxy_ = MoQProxy::create(
      {provider_, fallbackProvider}, MoQProxyOptions{.statsCallback = stats});
  EXPECT_CALL(*stats, recordUpstreamTimeToFirstFetchObject(_)).Times(1);
  std::shared_ptr<FetchConsumer> failedConsumer;
  EXPECT_CALL(*upstreamSession_, fetch(_, _))
      .WillOnce(
          [&](Fetch fetch, std::shared_ptr<FetchConsumer> consumer)
              -> folly::coro::movable_task<Publisher::FetchResult> {
            failedConsumer = std::move(consumer);
            co_return folly::makeUnexpected(
                FetchError{
                    fetch.requestID,
                    FetchErrorCode::INTERNAL_ERROR,
                    "unavailable"});
          });
  auto upstreamHandle = makeFetchHandle(RequestID(101));
  EXPECT_CALL(*fallbackSession, fetch(_, _))
      .WillOnce(
          [upstreamHandle](Fetch, std::shared_ptr<FetchConsumer> consumer)
              -> folly::coro::movable_task<Publisher::FetchResult> {
            EXPECT_TRUE(consumer->object(0, 0, 0, nullptr));
            co_return upstreamHandle;
          });

  auto viewer = std::make_shared<test::RecordingFetchConsumer>();

  auto result = fetch(makeDownstreamSession(), makeFetch(RequestID(8)), viewer);

  ASSERT_TRUE(result.hasValue());
  EXPECT_EQ(result.value(), upstreamHandle);
  EXPECT_EQ(provider_->lastFallbackExists, true);
  EXPECT_EQ(fallbackProvider->lastFallbackExists, false);
  ASSERT_NE(failedConsumer, nullptr);
  const auto received = viewer->log;
  EXPECT_TRUE(failedConsumer->object(0, 0, 0, folly::IOBuf::copyBuffer("x"))
                  .hasError());
  EXPECT_EQ(viewer->log, received);
  EXPECT_EQ(received.size(), 1);
}

TEST_F(MoQProxyTest, CloseDuringFetchCancelsUpstream) {
  auto upstreamHandle = makeFetchHandle(RequestID(101));
  std::weak_ptr<MoQProxy> proxy = proxy_;
  EXPECT_CALL(*upstreamHandle, fetchCancel(testing::_));
  EXPECT_CALL(*upstreamSession_, fetch(_, _))
      .WillOnce(
          [upstreamHandle, proxy](Fetch, std::shared_ptr<FetchConsumer>)
              -> folly::coro::movable_task<Publisher::FetchResult> {
            if (auto locked = proxy.lock()) {
              locked->close();
            }
            co_return upstreamHandle;
          });

  auto result = fetch(makeDownstreamSession(), makeFetch(RequestID(9)));

  ASSERT_TRUE(result.hasError());
  EXPECT_EQ(result.error().requestID, RequestID(9));
  EXPECT_EQ(result.error().errorCode, FetchErrorCode::GOING_AWAY);
}

TEST_F(MoQProxyTest, JoiningFetchWithoutSubscriptionIsRejected) {
  auto request = Fetch(
      RequestID(9),
      RequestID(1),
      0,
      FetchType::RELATIVE_JOINING,
      7,
      GroupOrder::OldestFirst);
  request.fullTrackName = kTrackName;

  auto result = fetch(makeDownstreamSession(), std::move(request));

  ASSERT_TRUE(result.hasError());
  EXPECT_EQ(result.error().requestID, RequestID(9));
  EXPECT_EQ(
      result.error().errorCode, FetchErrorCode::INVALID_JOINING_REQUEST_ID);
  EXPECT_EQ(provider_->calls, 0);
}

TEST_F(MoQProxyTest, CloseRejectsFetch) {
  proxy_->close();

  auto result = fetch(makeDownstreamSession(), makeFetch(RequestID(10)));

  ASSERT_TRUE(result.hasError());
  EXPECT_EQ(result.error().requestID, RequestID(10));
  EXPECT_EQ(result.error().errorCode, FetchErrorCode::GOING_AWAY);
  EXPECT_EQ(provider_->calls, 0);
}

using namespace std::chrono_literals;

Payload payloadOf(size_t length) {
  return folly::IOBuf::copyBuffer(std::string(length, 'x'));
}

class MoQProxyJoiningTest : public MoQProxyTest {
 protected:
  void SetUp() override {
    MoQProxyTest::SetUp();
    ON_CALL(*upstreamSession_, fetch(_, _))
        .WillByDefault(
            [](Fetch request, std::shared_ptr<FetchConsumer>)
                -> folly::coro::movable_task<Publisher::FetchResult> {
              co_return folly::makeUnexpected(
                  FetchError{
                      request.requestID,
                      FetchErrorCode::NOT_SUPPORTED,
                      "no speculative history"});
            });
    proxy_ = MoQProxy::create({provider_}, makeOptions());
  }

  void TearDown() override {
    proxy_->close();
    drive();
  }

  MoQProxyOptions makeOptions() {
    MoQProxyOptions options;
    options.timekeeper = timekeeper_;
    options.cacheCompletionWait = 100ms;
    options.replayStallTimeout = 5s;
    options.trackObservers = trackObservers_;
    options.statsCallback = statsCallback_;
    return options;
  }

  std::shared_ptr<NiceMock<MockSubscriptionHandle>> makeUpstreamHandleAt(
      RequestID requestID,
      std::optional<AbsoluteLocation> largest) {
    SubscribeOk subscribeOk{
        .requestID = requestID,
        .trackAlias = TrackAlias(requestID.value),
        .groupOrder = GroupOrder::OldestFirst,
        .largest = largest};
    if (upstreamGroupOrder_) {
      subscribeOk.extensions.insertMutableExtension(Extension(
          kPublisherGroupOrderExtensionType,
          folly::to_underlying(*upstreamGroupOrder_)));
    }
    subscribeOk.extensions.insertMutableExtensions(
        upstreamExtensions_.getMutableExtensions());
    return std::make_shared<NiceMock<MockSubscriptionHandle>>(
        std::move(subscribeOk));
  }

  // The first viewer's subscription establishes the upstream one; data then
  // arrives through the consumer the proxy handed upstream.
  void establish(
      std::optional<AbsoluteLocation> upstreamLargest = AbsoluteLocation{
          40,
          0}) {
    EXPECT_CALL(*upstreamSession_, subscribe(_, _))
        .WillOnce(
            [this, upstreamLargest](
                SubscribeRequest request,
                std::shared_ptr<TrackConsumer> consumer)
                -> folly::coro::movable_task<Publisher::SubscribeResult> {
              upstreamConsumer_ = std::move(consumer);
              co_return Publisher::SubscribeResult(
                  makeUpstreamHandleAt(request.requestID, upstreamLargest));
            });
    auto result = subscribe(
        firstViewer_, makeSubscribeRequest(RequestID(1)), firstViewerLive_);
    ASSERT_TRUE(result.hasValue());
    firstHandle_ = std::move(result.value());
    drive();
  }

  std::shared_ptr<SubgroupConsumer> openSubgroup(
      uint64_t group,
      bool containsLastInGroup = true) {
    TrackConsumer::BeginSubgroupOptions options;
    options.containsLastInGroup = containsLastInGroup;
    auto res =
        upstreamConsumer_->beginSubgroup(group, 0, kDefaultPriority, options);
    EXPECT_TRUE(res.hasValue());
    return res.hasValue() ? res.value() : nullptr;
  }

  void expectUncacheableHistory(Fetch& upstreamRequest) {
    EXPECT_CALL(*upstreamSession_, fetch(_, _))
        .WillOnce(
            [this, &upstreamRequest](
                Fetch request, std::shared_ptr<FetchConsumer>)
                -> folly::coro::movable_task<Publisher::FetchResult> {
              upstreamRequest = std::move(request);
              co_return makeFetchHandle(upstreamRequest.requestID);
            });
  }

  // Objects [0, count) of a group, ended by the last-in-group flag and a
  // clean FIN. Every upstream callback must succeed.
  void publishGroup(uint64_t group, uint64_t count) {
    auto subgroup = openSubgroup(group);
    for (uint64_t objectID = 0; objectID < count; objectID++) {
      EXPECT_TRUE(subgroup
                      ->object(
                          objectID,
                          payloadOf(10),
                          noExtensions(),
                          objectID + 1 == count)
                      .hasValue());
    }
  }

  // A viewer joining the established track: its Joining Location is the
  // track's Largest at that moment.
  std::shared_ptr<NiceMock<test::MockMoQSession>> addViewer(
      RequestID requestID,
      std::shared_ptr<TrackConsumer> live = nullptr,
      bool forward = true) {
    auto viewer = makeDownstreamSession();
    auto request = makeSubscribeRequest(requestID);
    request.forward = forward;
    auto result = subscribe(
        viewer,
        std::move(request),
        live ? std::move(live) : std::make_shared<test::LiveViewerConsumer>());
    EXPECT_TRUE(result.hasValue());
    if (result.hasValue()) {
      viewerHandles_.push_back(std::move(result.value()));
    }
    return viewer;
  }

  static Fetch joiningFetch(
      RequestID fetchID,
      RequestID joiningID,
      uint64_t joiningStart,
      FetchType fetchType = FetchType::ABSOLUTE_JOINING,
      GroupOrder groupOrder = GroupOrder::OldestFirst) {
    Fetch request(fetchID, joiningID, joiningStart, fetchType, 9, groupOrder);
    request.fullTrackName = kTrackName;
    return request;
  }

  folly::SemiFuture<Publisher::FetchResult> startFetch(
      std::shared_ptr<MoQSession> session,
      Fetch request,
      std::shared_ptr<FetchConsumer> consumer) {
    return withSessionContext(std::move(session), [&]() {
      return folly::coro::co_withExecutor(
                 executor_.get(),
                 proxy_->fetch(std::move(request), std::move(consumer)))
          .start();
    });
  }

  // Runs everything ready now. Waiting joins and replays hold keep-alives, so
  // loop() would not return.
  void drive() {
    do {
      eventBase_.loopOnce(EVLOOP_NONBLOCK);
    } while (eventBase_.getNumLoopCallbacks() > 0 ||
             eventBase_.getNotificationQueueSize() > 0);
  }

  std::shared_ptr<MoQGroupCache> cache() {
    auto track = proxy_->findTrack(kTrackName);
    return track ? track->groupCache() : nullptr;
  }

  std::shared_ptr<folly::ManualTimekeeper> timekeeper_{
      std::make_shared<folly::ManualTimekeeper>()};
  // The publisher group order the upstream SUBSCRIBE_OK advertises, if any.
  std::optional<GroupOrder> upstreamGroupOrder_;
  Extensions upstreamExtensions_;
  std::shared_ptr<NiceMock<test::MockMoQSession>> firstViewer_{
      makeDownstreamSession()};
  std::shared_ptr<test::LiveViewerConsumer> firstViewerLive_{
      std::make_shared<test::LiveViewerConsumer>()};
  std::shared_ptr<Publisher::SubscriptionHandle> firstHandle_;
  std::vector<std::shared_ptr<Publisher::SubscriptionHandle>> viewerHandles_;
  std::shared_ptr<TrackConsumer> upstreamConsumer_;
  MoQProxyTrackObserverFactory trackObservers_;
  std::shared_ptr<NiceMock<MockMoQProxyStats>> statsCallback_{
      std::make_shared<NiceMock<MockMoQProxyStats>>()};
};

TEST_F(MoQProxyJoiningTest, PendingSubscribersShareJoiningLocation) {
  folly::coro::Baton release;
  auto upstreamHandle = makeUpstreamHandleAt(100, AbsoluteLocation{40, 2});
  EXPECT_CALL(*upstreamSession_, subscribe(_, _))
      .WillOnce(
          [&](SubscribeRequest, std::shared_ptr<TrackConsumer> consumer)
              -> folly::coro::movable_task<Publisher::SubscribeResult> {
            upstreamConsumer_ = std::move(consumer);
            co_await release;
            co_return Publisher::SubscribeResult(upstreamHandle);
          });
  auto start = [&](RequestID id,
                   const std::shared_ptr<test::LiveViewerConsumer>& consumer) {
    auto request = makeSubscribeRequest(id);
    request.filter = LocationFilter::nextObject();
    return withSessionContext(makeDownstreamSession(), [&] {
      return folly::coro::co_withExecutor(
                 executor_.get(), proxy_->subscribe(request, consumer))
          .start();
    });
  };
  auto firstConsumer = std::make_shared<test::LiveViewerConsumer>();
  auto secondConsumer = std::make_shared<test::LiveViewerConsumer>();

  auto first = start(RequestID(1), firstConsumer);
  drive();
  auto second = start(RequestID(3), secondConsumer);
  drive();
  ASSERT_TRUE(upstreamConsumer_);
  publishGroup(42, 1);
  EXPECT_EQ(
      secondConsumer->received,
      std::vector<AbsoluteLocation>({AbsoluteLocation{42, 0}}));

  release.post();
  drive();
  auto firstResult = std::move(first).get();
  auto secondResult = std::move(second).get();
  ASSERT_TRUE(firstResult.hasValue());
  ASSERT_TRUE(secondResult.hasValue());
  EXPECT_EQ(
      firstResult.value()->subscribeOk().largest, AbsoluteLocation(40, 2));
  EXPECT_EQ(
      secondResult.value()->subscribeOk().largest, AbsoluteLocation(40, 2));
}

TEST_F(MoQProxyJoiningTest, RejectedSubscribePreservesZeroRetryInterval) {
  folly::coro::Baton release;
  EXPECT_CALL(*upstreamSession_, subscribe(_, _))
      .WillOnce(
          [&](SubscribeRequest request, std::shared_ptr<TrackConsumer>)
              -> folly::coro::movable_task<Publisher::SubscribeResult> {
            co_await release;
            co_return folly::makeUnexpected(
                SubscribeError{
                    request.requestID,
                    SubscribeErrorCode::DOES_NOT_EXIST,
                    "broadcast has ended",
                    0ms});
          });

  auto subscription = withSessionContext(firstViewer_, [&] {
    return folly::coro::co_withExecutor(
               executor_.get(),
               proxy_->subscribe(
                   makeSubscribeRequest(RequestID(1)), firstViewerLive_))
        .start();
  });
  drive();
  auto fetch = startFetch(
      firstViewer_,
      joiningFetch(RequestID(5), RequestID(1), 0, FetchType::RELATIVE_JOINING),
      std::make_shared<test::RecordingFetchConsumer>());
  drive();
  EXPECT_FALSE(fetch.isReady());

  release.post();
  drive();
  ASSERT_TRUE(subscription.isReady());
  ASSERT_TRUE(fetch.isReady());
  auto subscribeResult = std::move(subscription).get();
  auto fetchResult = std::move(fetch).get();
  ASSERT_TRUE(subscribeResult.hasError());
  ASSERT_TRUE(fetchResult.hasError());
  EXPECT_EQ(
      subscribeResult.error().errorCode, SubscribeErrorCode::DOES_NOT_EXIST);
  EXPECT_EQ(subscribeResult.error().retryInterval, 0ms);
  EXPECT_EQ(fetchResult.error().errorCode, FetchErrorCode::DOES_NOT_EXIST);
  EXPECT_EQ(fetchResult.error().retryInterval, 0ms);
}

std::vector<std::string> expectedReplay(
    std::vector<std::string> objects,
    std::string last = "endOfFetch") {
  objects.push_back(std::move(last));
  return objects;
}

TEST_F(MoQProxyJoiningTest, WarmJoinIsServedFromCacheWithoutUpstream) {
  EXPECT_CALL(*statsCallback_, recordUpstreamTimeToFirstSubscribeObject(_))
      .Times(1);
  EXPECT_CALL(*statsCallback_, recordUpstreamTimeToFirstFetchObject(_))
      .Times(0);
  establish();
  publishGroup(41, 2);
  publishGroup(42, 2);
  auto active = openSubgroup(43, /*containsLastInGroup=*/false);
  for (uint64_t objectID = 0; objectID < 3; objectID++) {
    EXPECT_TRUE(active->object(objectID, payloadOf(10), noExtensions(), false)
                    .hasValue());
  }
  auto viewer = addViewer(RequestID(5));
  EXPECT_CALL(*upstreamSession_, fetch(_, _)).Times(0);
  EXPECT_CALL(*statsCallback_, onJoinImmediateHit()).Times(1);
  auto consumer = std::make_shared<test::RecordingFetchConsumer>();

  auto result =
      fetch(viewer, joiningFetch(RequestID(7), RequestID(5), 41), consumer);
  drive();

  ASSERT_TRUE(result.hasValue());
  EXPECT_EQ(result.value()->fetchOk().endLocation, AbsoluteLocation(43, 3));
  EXPECT_EQ(result.value()->fetchOk().groupOrder, GroupOrder::OldestFirst);
  EXPECT_EQ(
      consumer->log,
      expectedReplay(
          {"object 41/0 10",
           "object 41/1 10",
           "object 42/0 10",
           "object 42/1 10",
           "object 43/0 10",
           "object 43/1 10",
           "object 43/2 10"}));
  EXPECT_EQ(proxy_->joinStats().immediateHits, 1);
}

// Viewers that join while the object at their Joining Location is still
// arriving wait for it locally instead of fetching history upstream. Live
// delivery then continues strictly after that location.
TEST_F(MoQProxyJoiningTest, JoinsMidObjectWaitForLocalCompletion) {
  establish();
  publishGroup(41, 2);
  publishGroup(42, 2);
  auto active = openSubgroup(43, /*containsLastInGroup=*/false);
  for (uint64_t objectID = 0; objectID < 2; objectID++) {
    EXPECT_TRUE(active->object(objectID, payloadOf(10), noExtensions(), false)
                    .hasValue());
  }
  EXPECT_TRUE(
      active->beginObject(2, 20, payloadOf(5), noExtensions()).hasValue());
  auto firstLive = std::make_shared<test::LiveViewerConsumer>();
  auto firstViewer = addViewer(RequestID(5), firstLive);
  auto secondViewer = addViewer(RequestID(5));
  EXPECT_CALL(*upstreamSession_, fetch(_, _)).Times(0);
  EXPECT_CALL(*statsCallback_, onJoinHitAfterWait()).Times(2);
  EXPECT_CALL(*statsCallback_, recordJoinCompletionWait(_)).Times(2);
  auto firstConsumer = std::make_shared<test::RecordingFetchConsumer>();
  auto secondConsumer = std::make_shared<test::RecordingFetchConsumer>();

  auto first = startFetch(
      firstViewer, joiningFetch(RequestID(7), RequestID(5), 41), firstConsumer);
  auto second = startFetch(
      secondViewer,
      joiningFetch(RequestID(7), RequestID(5), 41),
      secondConsumer);
  drive();
  EXPECT_FALSE(first.isReady());
  EXPECT_FALSE(second.isReady());
  EXPECT_TRUE(active->objectPayload(payloadOf(15), false).hasValue());
  drive();
  EXPECT_TRUE(
      active->object(3, payloadOf(10), noExtensions(), false).hasValue());
  openSubgroup(44)->object(0, payloadOf(10), noExtensions(), false);
  drive();

  ASSERT_TRUE(first.isReady());
  ASSERT_TRUE(second.isReady());
  EXPECT_TRUE(std::move(first).get().hasValue());
  EXPECT_TRUE(std::move(second).get().hasValue());
  const auto history = expectedReplay(
      {"object 41/0 10",
       "object 41/1 10",
       "object 42/0 10",
       "object 42/1 10",
       "object 43/0 10",
       "object 43/1 10",
       "object 43/2 20"});
  EXPECT_EQ(firstConsumer->log, history);
  EXPECT_EQ(secondConsumer->log, history);
  const std::vector<AbsoluteLocation> live{{43, 3}, {44, 0}};
  EXPECT_EQ(firstLive->received, live);
  EXPECT_EQ(proxy_->joinStats().hitsAfterWait, 2);
  EXPECT_EQ(proxy_->joinStats().fallbacksWaitExpired, 0);
}

TEST_F(MoQProxyJoiningTest, ExpiredWaitFallsBackToOneUpstreamFetch) {
  establish();
  publishGroup(41, 2);
  auto active = openSubgroup(42, /*containsLastInGroup=*/false);
  EXPECT_TRUE(
      active->object(0, payloadOf(10), noExtensions(), false).hasValue());
  EXPECT_TRUE(
      active->beginObject(1, 20, payloadOf(5), noExtensions()).hasValue());
  auto viewer = addViewer(RequestID(5));
  Fetch upstreamRequest;
  auto upstreamHandle = makeFetchHandle(RequestID(200));
  EXPECT_CALL(*upstreamSession_, fetch(_, _))
      .WillOnce(
          [&](Fetch request, std::shared_ptr<FetchConsumer>)
              -> folly::coro::movable_task<Publisher::FetchResult> {
            upstreamRequest = std::move(request);
            co_return upstreamHandle;
          });
  EXPECT_CALL(*statsCallback_, onJoinFallbackWaitExpired()).Times(1);
  auto consumer = std::make_shared<test::RecordingFetchConsumer>();

  auto pending = startFetch(
      viewer, joiningFetch(RequestID(7), RequestID(5), 41), consumer);
  drive();
  EXPECT_FALSE(pending.isReady());
  timekeeper_->advance(100ms);
  drive();

  ASSERT_TRUE(pending.isReady());
  auto result = std::move(pending).get();
  ASSERT_TRUE(result.hasValue());
  const auto* range = std::get_if<StandaloneFetch>(&upstreamRequest.args);
  ASSERT_NE(range, nullptr);
  EXPECT_EQ(range->start, AbsoluteLocation(41, 0));
  EXPECT_EQ(range->end, AbsoluteLocation(42, 2));
  EXPECT_TRUE(consumer->log.empty());
  EXPECT_EQ(proxy_->joinStats().fallbacksWaitExpired, 1);
  EXPECT_CALL(*upstreamHandle, fetchCancel(testing::_));
  result.value()->fetchCancel();
}

// The completion wait is one absolute deadline: an object that needs longer
// to arrive falls back even while it is making progress.
TEST_F(MoQProxyJoiningTest, SlowObjectIsServedLocallyOnlyWithinTheDeadline) {
  for (auto wait : {100ms, 1000ms}) {
    SCOPED_TRACE(wait.count());
    proxy_->close();
    auto options = makeOptions();
    options.cacheCompletionWait = wait;
    proxy_ = MoQProxy::create({provider_}, options);
    establish();
    auto active = openSubgroup(41, /*containsLastInGroup=*/false);
    EXPECT_TRUE(
        active->beginObject(0, 90, payloadOf(10), noExtensions()).hasValue());
    auto viewer = addViewer(RequestID(5));
    size_t upstreamFetches = 0;
    EXPECT_CALL(*upstreamSession_, fetch(_, _))
        .WillRepeatedly(
            [&](const Fetch& request, std::shared_ptr<FetchConsumer>) {
              upstreamFetches++;
              return folly::coro::makeTask(
                  Publisher::FetchResult(makeFetchHandle(request.requestID)));
            });
    auto consumer = std::make_shared<test::RecordingFetchConsumer>();

    auto pending = startFetch(
        viewer, joiningFetch(RequestID(7), RequestID(5), 41), consumer);
    // The object's remaining payload arrives over 800 ms.
    for (int step = 0; step < 8; step++) {
      timekeeper_->advance(100ms);
      drive();
      EXPECT_TRUE(active->objectPayload(payloadOf(10), false).hasValue());
    }
    drive();

    ASSERT_TRUE(pending.isReady());
    EXPECT_TRUE(std::move(pending).get().hasValue());
    if (wait < 800ms) {
      EXPECT_EQ(upstreamFetches, 1);
      EXPECT_TRUE(consumer->log.empty());
      EXPECT_EQ(proxy_->joinStats().fallbacksWaitExpired, 1);
    } else {
      EXPECT_EQ(upstreamFetches, 0);
      EXPECT_EQ(consumer->log, expectedReplay({"object 41/0 90"}));
      EXPECT_EQ(proxy_->joinStats().hitsAfterWait, 1);
    }
    testing::Mock::VerifyAndClearExpectations(upstreamSession_.get());
    viewerHandles_.clear();
    firstHandle_.reset();
    drive();
  }
}

TEST_F(MoQProxyJoiningTest, UncachedHistoryHasIndependentFetchTiming) {
  EXPECT_CALL(*statsCallback_, recordUpstreamTimeToFirstSubscribeObject(_))
      .Times(1);
  establish();
  publishGroup(43, 1);
  auto viewer = addViewer(RequestID(5));
  std::shared_ptr<FetchConsumer> upstreamFetchConsumer;
  auto handle = std::make_shared<NiceMock<MockFetchHandle>>(FetchOk{
      .requestID = RequestID(7),
      .groupOrder = GroupOrder::OldestFirst,
      .endLocation = AbsoluteLocation{43, 1}});
  EXPECT_CALL(*upstreamSession_, fetch(_, _))
      .WillOnce(
          [&](Fetch, std::shared_ptr<FetchConsumer> consumer)
              -> folly::coro::movable_task<Publisher::FetchResult> {
            upstreamFetchConsumer = std::move(consumer);
            co_return handle;
          });
  auto result = fetch(
      viewer,
      joiningFetch(RequestID(7), RequestID(5), 10),
      std::make_shared<test::RecordingFetchConsumer>());
  ASSERT_TRUE(result.hasValue());
  ASSERT_NE(upstreamFetchConsumer, nullptr);
  EXPECT_CALL(*statsCallback_, recordUpstreamTimeToFirstFetchObject(_))
      .Times(1);

  EXPECT_TRUE(upstreamFetchConsumer->object(41, 0, 0, nullptr));
  EXPECT_TRUE(upstreamFetchConsumer->object(42, 0, 0, nullptr));
}

TEST_F(MoQProxyJoiningTest, UncachedHistoryGoesUpstreamWithoutWaiting) {
  establish();
  auto active = openSubgroup(43, /*containsLastInGroup=*/false);
  for (uint64_t objectID = 0; objectID < 3; objectID++) {
    EXPECT_TRUE(active->object(objectID, payloadOf(10), noExtensions(), false)
                    .hasValue());
  }
  auto viewer = addViewer(RequestID(5));
  Fetch upstreamRequest;
  expectUncacheableHistory(upstreamRequest);
  EXPECT_CALL(*statsCallback_, onJoinFallbackMiss()).Times(1);
  EXPECT_CALL(*statsCallback_, recordJoinCompletionWait(_)).Times(0);

  auto result = fetch(viewer, joiningFetch(RequestID(7), RequestID(5), 10));

  ASSERT_TRUE(result.hasValue());
  const auto* range = std::get_if<StandaloneFetch>(&upstreamRequest.args);
  ASSERT_NE(range, nullptr);
  EXPECT_EQ(range->start, AbsoluteLocation(10, 0));
  EXPECT_EQ(range->end, AbsoluteLocation(43, 3));
  EXPECT_EQ(upstreamRequest.priority, 9);
  EXPECT_EQ(upstreamRequest.groupOrder, GroupOrder::OldestFirst);
  EXPECT_EQ(upstreamRequest.fullTrackName, kTrackName);
  EXPECT_EQ(proxy_->joinStats().fallbacksMiss, 1);
  EXPECT_EQ(proxy_->joinStats().completionWaitTime, 0ms);
}

// Nothing has been written when the plan cannot be charged, so the join can
// still use the one upstream source.
TEST_F(MoQProxyJoiningTest, UnchargeablePlanFallsBackBeforeAnyWrite) {
  auto options = makeOptions();
  // Room for one cached group of one small object, not for its replay plan.
  options.maxCacheBytes = 380;
  proxy_ = MoQProxy::create({provider_}, options);
  establish();
  publishGroup(41, 1);
  auto viewer = addViewer(RequestID(5));
  ASSERT_EQ(cache()->inspect({41, 0}, {41, 1}), MoQGroupCache::Coverage::Ready);
  EXPECT_CALL(*upstreamSession_, fetch(_, _))
      .WillOnce(
          [this](Fetch request, std::shared_ptr<FetchConsumer>)
              -> folly::coro::movable_task<Publisher::FetchResult> {
            co_return makeFetchHandle(request.requestID);
          });
  EXPECT_CALL(*statsCallback_, onJoinFallbackPlanRejected()).Times(1);
  auto consumer = std::make_shared<test::RecordingFetchConsumer>();

  auto result =
      fetch(viewer, joiningFetch(RequestID(7), RequestID(5), 41), consumer);

  ASSERT_TRUE(result.hasValue());
  EXPECT_TRUE(consumer->log.empty());
  EXPECT_EQ(proxy_->joinStats().fallbacksPlanRejected, 1);
}

// A FETCH without a group order is replayed oldest first even on a
// newest-first track, matching how MoQSession writes and reads it. An
// explicit order is honoured.
TEST_F(MoQProxyJoiningTest, DefaultOrderJoinIsOldestFirstOnNewestFirstTrack) {
  upstreamGroupOrder_ = GroupOrder::NewestFirst;
  establish();
  publishGroup(41, 1);
  publishGroup(42, 1);
  auto viewer = addViewer(RequestID(5));
  EXPECT_CALL(*upstreamSession_, fetch(_, _)).Times(0);
  auto defaultOrder = std::make_shared<test::RecordingFetchConsumer>();
  auto newestFirst = std::make_shared<test::RecordingFetchConsumer>();

  auto defaultResult = fetch(
      viewer,
      joiningFetch(
          RequestID(7),
          RequestID(5),
          41,
          FetchType::ABSOLUTE_JOINING,
          GroupOrder::OldestFirst),
      defaultOrder);
  auto newestResult = fetch(
      viewer,
      joiningFetch(
          RequestID(8),
          RequestID(5),
          41,
          FetchType::ABSOLUTE_JOINING,
          GroupOrder::NewestFirst),
      newestFirst);
  drive();

  ASSERT_TRUE(defaultResult.hasValue());
  ASSERT_TRUE(newestResult.hasValue());
  EXPECT_EQ(
      defaultResult.value()->fetchOk().groupOrder, GroupOrder::OldestFirst);
  EXPECT_EQ(
      newestResult.value()->fetchOk().groupOrder, GroupOrder::NewestFirst);
  EXPECT_EQ(
      defaultOrder->log, expectedReplay({"object 41/0 10", "object 42/0 10"}));
  EXPECT_EQ(
      newestFirst->log, expectedReplay({"object 42/0 10", "object 41/0 10"}));
}

TEST_F(MoQProxyJoiningTest, RelativeOffsetPastGroupZeroStartsAtGroupZero) {
  establish();
  openSubgroup(43, false)->object(0, payloadOf(10), noExtensions(), false);
  auto viewer = addViewer(RequestID(5));
  Fetch upstreamRequest;
  expectUncacheableHistory(upstreamRequest);

  auto result = fetch(
      viewer,
      joiningFetch(
          RequestID(7), RequestID(5), 100, FetchType::RELATIVE_JOINING));

  ASSERT_TRUE(result.hasValue());
  const auto* range = std::get_if<StandaloneFetch>(&upstreamRequest.args);
  ASSERT_NE(range, nullptr);
  EXPECT_EQ(range->start, AbsoluteLocation(0, 0));
  EXPECT_EQ(range->end, AbsoluteLocation(43, 1));
}

// A track that starts a new group for every object, as a catalog republished
// on an interval does, soon retires its oldest cached groups. A join from
// absolute group 0 asks for history the cache no longer has, so it goes
// upstream however warm the track is.
TEST_F(MoQProxyJoiningTest, JoinFromGroupZeroOfARollingTrackGoesUpstream) {
  establish();
  for (uint64_t group = 41; group <= 45; group++) {
    publishGroup(group, 1);
  }
  auto viewer = addViewer(RequestID(5));
  Fetch upstreamRequest;
  expectUncacheableHistory(upstreamRequest);

  auto result = fetch(viewer, joiningFetch(RequestID(7), RequestID(5), 0));

  ASSERT_TRUE(result.hasValue());
  const auto* range = std::get_if<StandaloneFetch>(&upstreamRequest.args);
  ASSERT_NE(range, nullptr);
  EXPECT_EQ(range->start, AbsoluteLocation(0, 0));
  EXPECT_EQ(range->end, AbsoluteLocation(45, 1));
  EXPECT_EQ(proxy_->joinStats().fallbacksMiss, 1);
}

// The same track joined at its current group is replayed from the cache.
TEST_F(MoQProxyJoiningTest, JoinOfTheCurrentGroupOfARollingTrackIsLocal) {
  establish();
  for (uint64_t group = 41; group <= 45; group++) {
    publishGroup(group, 1);
  }
  auto viewer = addViewer(RequestID(5));
  EXPECT_CALL(*upstreamSession_, fetch(_, _)).Times(0);
  auto consumer = std::make_shared<test::RecordingFetchConsumer>();

  auto result = fetch(
      viewer,
      joiningFetch(RequestID(7), RequestID(5), 0, FetchType::RELATIVE_JOINING),
      consumer);
  drive();

  ASSERT_TRUE(result.hasValue());
  EXPECT_EQ(consumer->log, expectedReplay({"object 45/0 10"}));
  EXPECT_EQ(proxy_->joinStats().immediateHits, 1);
}

TEST_F(MoQProxyJoiningTest, InvalidJoinsGetVersionedErrors) {
  establish();
  openSubgroup(43, false)->object(0, payloadOf(10), noExtensions(), false);
  auto viewer = addViewer(RequestID(5));
  auto pausedViewer = addViewer(RequestID(6), nullptr, /*forward=*/false);
  EXPECT_CALL(*upstreamSession_, fetch(_, _)).Times(0);

  auto wrongID = fetch(viewer, joiningFetch(RequestID(7), RequestID(99), 41));
  auto pastJoiningLocation =
      fetch(viewer, joiningFetch(RequestID(8), RequestID(5), 50));
  auto notForwarding =
      fetch(pausedViewer, joiningFetch(RequestID(9), RequestID(6), 41));

  ASSERT_TRUE(wrongID.hasError());
  EXPECT_EQ(
      wrongID.error().errorCode, FetchErrorCode::INVALID_JOINING_REQUEST_ID);
  EXPECT_EQ(wrongID.error().requestID, RequestID(7));
  ASSERT_TRUE(pastJoiningLocation.hasError());
  EXPECT_EQ(
      pastJoiningLocation.error().errorCode, FetchErrorCode::INVALID_RANGE);
  ASSERT_TRUE(notForwarding.hasError());
  EXPECT_EQ(notForwarding.error().errorCode, FetchErrorCode::INVALID_RANGE);
}

TEST_F(MoQProxyJoiningTest, JoinWithoutContentIsInvalidRange) {
  establish(/*upstreamLargest=*/std::nullopt);

  auto result =
      fetch(firstViewer_, joiningFetch(RequestID(7), RequestID(1), 0));

  ASSERT_TRUE(result.hasError());
  EXPECT_EQ(result.error().errorCode, FetchErrorCode::INVALID_RANGE);
}

// Data can reach the forwarder before the upstream SUBSCRIBE_OK is processed.
// The first viewer still gets the upstream Largest as its Joining Location,
// so history and live delivery stay disjoint.
TEST_F(MoQProxyJoiningTest, FirstViewerKeepsTheUpstreamAnchor) {
  EXPECT_CALL(*upstreamSession_, subscribe(_, _))
      .WillOnce(
          [this](
              SubscribeRequest request, std::shared_ptr<TrackConsumer> consumer)
              -> folly::coro::movable_task<Publisher::SubscribeResult> {
            upstreamConsumer_ = consumer;
            auto early = consumer->beginSubgroup(11, 0, kDefaultPriority, {});
            EXPECT_TRUE(early.hasValue());
            for (uint64_t objectID = 0; objectID < 2; objectID++) {
              (*early)->object(objectID, payloadOf(10), noExtensions(), false);
            }
            co_return Publisher::SubscribeResult(makeUpstreamHandleAt(
                request.requestID, AbsoluteLocation{10, 2}));
          });
  auto subscribed = subscribe(
      firstViewer_, makeSubscribeRequest(RequestID(1)), firstViewerLive_);
  ASSERT_TRUE(subscribed.hasValue());
  drive();
  Fetch upstreamRequest;
  expectUncacheableHistory(upstreamRequest);

  auto result =
      fetch(firstViewer_, joiningFetch(RequestID(7), RequestID(1), 10));

  EXPECT_EQ(subscribed.value()->subscribeOk().largest, AbsoluteLocation(10, 2));
  ASSERT_TRUE(result.hasValue());
  const auto* range = std::get_if<StandaloneFetch>(&upstreamRequest.args);
  ASSERT_NE(range, nullptr);
  EXPECT_EQ(range->end, AbsoluteLocation(10, 3));
  const std::vector<AbsoluteLocation> live{{11, 0}, {11, 1}};
  EXPECT_EQ(firstViewerLive_->received, live);
}

TEST_F(MoQProxyJoiningTest, SecondSubscriptionFromSameSessionIsRejected) {
  establish();

  auto duplicate = subscribe(firstViewer_, makeSubscribeRequest(RequestID(2)));
  auto joinDuplicate =
      fetch(firstViewer_, joiningFetch(RequestID(7), RequestID(2), 0));

  ASSERT_TRUE(duplicate.hasError());
  EXPECT_EQ(
      duplicate.error().errorCode, SubscribeErrorCode::DUPLICATE_SUBSCRIPTION);
  // The first subscription was not replaced by the second one.
  ASSERT_TRUE(joinDuplicate.hasError());
  EXPECT_EQ(
      joinDuplicate.error().errorCode,
      FetchErrorCode::INVALID_JOINING_REQUEST_ID);
}

TEST_F(MoQProxyJoiningTest, CancellingLocalReplayStopsFurtherWrites) {
  establish();
  publishGroup(41, 3);
  auto viewer = addViewer(RequestID(5));
  auto consumer = std::make_shared<test::RecordingFetchConsumer>();
  consumer->readyWrites = 1;

  auto result =
      fetch(viewer, joiningFetch(RequestID(7), RequestID(5), 41), consumer);
  drive();
  ASSERT_TRUE(result.hasValue());
  result.value()->fetchCancel();
  drive();
  consumer->makeReady();
  drive();

  const std::vector<std::string> firstOnly{"object 41/0 10"};
  EXPECT_EQ(consumer->log, firstOnly);
  EXPECT_EQ(consumer->resetCode, ResetStreamErrorCode::CANCELLED);
  EXPECT_EQ(proxy_->joinStats().replayStallResets, 0);
}

TEST_F(MoQProxyJoiningTest, FinalLiveObjectsArriveAfterPublishDone) {
  auto options = makeOptions();
  options.cancelReplayOnUnauthorized = [] {
    ADD_FAILURE() << "Normal publication end must not evaluate the policy";
    return true;
  };
  proxy_ = MoQProxy::create({provider_}, options);
  establish();
  auto live = makeConsumer();
  auto downstream = std::make_shared<StrictMock<MockSubgroupConsumer>>();
  EXPECT_CALL(*live, beginSubgroup(41, 0, _, _)).WillOnce(Return(downstream));
  EXPECT_CALL(*downstream, object(0, _, _, false))
      .WillOnce(Return(folly::unit));
  EXPECT_CALL(*downstream, object(1, _, _, true)).WillOnce(Return(folly::unit));
  EXPECT_CALL(*downstream, reset(_)).Times(0);
  addViewer(RequestID(5), live);
  auto subgroup = openSubgroup(41);
  ASSERT_TRUE(subgroup);
  ASSERT_TRUE(
      subgroup->object(0, payloadOf(10), noExtensions(), false).hasValue());
  ASSERT_TRUE(
      upstreamConsumer_
          ->publishDone(
              PublishDone{
                  RequestID(0), PublishDoneStatusCode::TRACK_ENDED, 1, "ended"})
          .hasValue());
  EXPECT_TRUE(
      subgroup->object(1, payloadOf(10), noExtensions(), true).hasValue());
  EXPECT_EQ(
      firstViewerLive_->received,
      std::vector<AbsoluteLocation>({{41, 0}, {41, 1}}));
}

TEST_F(MoQProxyJoiningTest, EnablingPolicyCancelsExistingReplayOnUnauthorized) {
  auto options = makeOptions();
  auto enabled = std::make_shared<bool>(false);
  options.cancelReplayOnUnauthorized = [enabled] { return *enabled; };
  proxy_ = MoQProxy::create({provider_}, options);
  establish();
  publishGroup(41, 3);
  auto viewer = addViewer(RequestID(5));
  auto consumer = std::make_shared<test::RecordingFetchConsumer>();
  consumer->readyWrites = 1;
  auto result =
      fetch(viewer, joiningFetch(RequestID(7), RequestID(5), 41), consumer);
  drive();
  ASSERT_TRUE(result.hasValue());
  auto retained = cache();
  ASSERT_TRUE(retained);
  *enabled = true;
  upstreamConsumer_->publishDone(
      PublishDone{
          RequestID(0),
          PublishDoneStatusCode::UNAUTHORIZED,
          0,
          "authorization revoked"});
  drive();
  EXPECT_EQ(consumer->resetCode, ResetStreamErrorCode::CANCELLED);
  EXPECT_EQ(retained->inspect({41, 0}, {41, 3}), MoQGroupCache::Coverage::Miss);
  consumer->makeReady();
  drive();
  EXPECT_EQ(consumer->log, std::vector<std::string>({"object 41/0 10"}));
}

class MoQProxyReplayEndTest : public MoQProxyJoiningTest {
 protected:
  void checkReplayFinishes(
      PublishDoneStatusCode status,
      std::optional<bool> cancelReplay) {
    auto options = makeOptions();
    auto enabled = std::make_shared<bool>(true);
    if (cancelReplay.has_value()) {
      options.cancelReplayOnUnauthorized = [enabled] { return *enabled; };
    }
    proxy_ = MoQProxy::create({provider_}, options);
    establish();
    publishGroup(41, 3);
    auto viewer = addViewer(RequestID(5));
    auto consumer = std::make_shared<test::RecordingFetchConsumer>();
    consumer->readyWrites = 1;
    auto result =
        fetch(viewer, joiningFetch(RequestID(7), RequestID(5), 41), consumer);
    ASSERT_TRUE(result.hasValue());
    drive();
    ASSERT_EQ(consumer->log.size(), 1);
    *enabled = cancelReplay.value_or(false);
    upstreamConsumer_->publishDone(
        PublishDone{RequestID(0), status, 0, "ended"});
    drive();
    EXPECT_FALSE(consumer->resetCode.has_value());
    consumer->makeReady();
    drive();
    EXPECT_EQ(
        consumer->log,
        expectedReplay({"object 41/0 10", "object 41/1 10", "object 41/2 10"}));
  }
};

TEST_F(MoQProxyReplayEndTest, NormalEndPreservesAcceptedReplay) {
  checkReplayFinishes(PublishDoneStatusCode::TRACK_ENDED, true);
}

TEST_F(MoQProxyReplayEndTest, DisablingPolicyPreservesReplayOnUnauthorized) {
  checkReplayFinishes(PublishDoneStatusCode::UNAUTHORIZED, false);
}

TEST_F(MoQProxyReplayEndTest, UnauthorizedPreservesReplayWithNoPolicy) {
  checkReplayFinishes(PublishDoneStatusCode::UNAUTHORIZED, std::nullopt);
}

TEST_F(MoQProxyJoiningTest, UnauthorizedEndsWaitingJoinWithoutHistoryFallback) {
  auto options = makeOptions();
  options.cancelReplayOnUnauthorized = [] { return true; };
  proxy_ = MoQProxy::create({provider_}, options);
  establish();
  auto active = openSubgroup(41, /*containsLastInGroup=*/false);
  ASSERT_TRUE(
      active->beginObject(0, 20, payloadOf(5), noExtensions()).hasValue());
  auto viewer = addViewer(RequestID(5));
  EXPECT_CALL(*upstreamSession_, fetch(_, _)).Times(0);
  auto pending = startFetch(
      viewer,
      joiningFetch(RequestID(7), RequestID(5), 41),
      std::make_shared<test::RecordingFetchConsumer>());
  drive();
  ASSERT_FALSE(pending.isReady());
  upstreamConsumer_->publishDone(
      PublishDone{
          RequestID(0),
          PublishDoneStatusCode::UNAUTHORIZED,
          1,
          "authorization revoked"});
  drive();
  ASSERT_TRUE(pending.isReady());
  auto result = std::move(pending).get();
  ASSERT_TRUE(result.hasError());
  EXPECT_EQ(result.error().errorCode, FetchErrorCode::CANCELLED);
  auto later = fetch(viewer, joiningFetch(RequestID(9), RequestID(5), 41));
  EXPECT_TRUE(later.hasError());
}

TEST_F(MoQProxyJoiningTest, StalledReplayIsResetWithoutAffectingLive) {
  establish();
  publishGroup(41, 3);
  auto live = std::make_shared<test::LiveViewerConsumer>();
  auto viewer = addViewer(RequestID(5), live);
  auto consumer = std::make_shared<test::RecordingFetchConsumer>();
  consumer->readyWrites = 1;
  EXPECT_CALL(*statsCallback_, onJoinReplayStallReset()).Times(1);

  auto result =
      fetch(viewer, joiningFetch(RequestID(7), RequestID(5), 41), consumer);
  drive();
  timekeeper_->advance(5s);
  drive();
  publishGroup(42, 1);

  ASSERT_TRUE(result.hasValue());
  EXPECT_EQ(consumer->resetCode, ResetStreamErrorCode::CANCELLED);
  EXPECT_EQ(proxy_->joinStats().replayStallResets, 1);
  const std::vector<AbsoluteLocation> afterJoin{{42, 0}};
  EXPECT_EQ(live->received, afterJoin);
}

TEST_F(MoQProxyJoiningTest, ClosingTheProxyEndsAWaitingJoin) {
  establish();
  auto active = openSubgroup(41, /*containsLastInGroup=*/false);
  EXPECT_TRUE(
      active->beginObject(0, 20, payloadOf(5), noExtensions()).hasValue());
  auto viewer = addViewer(RequestID(5));
  EXPECT_CALL(*upstreamSession_, fetch(_, _)).Times(0);

  auto pending = startFetch(
      viewer,
      joiningFetch(RequestID(7), RequestID(5), 41),
      std::make_shared<test::RecordingFetchConsumer>());
  drive();
  EXPECT_FALSE(pending.isReady());
  proxy_->close();
  drive();

  ASSERT_TRUE(pending.isReady());
  auto result = std::move(pending).get();
  ASSERT_TRUE(result.hasError());
  EXPECT_EQ(result.error().errorCode, FetchErrorCode::GOING_AWAY);
}

// A viewer that stops a subgroup must not stop the cache from consuming it:
// the upstream stream keeps succeeding and the group is still complete.
TEST_F(MoQProxyJoiningTest, CacheKeepsConsumingAfterViewerStopsSubgroup) {
  firstViewerLive_->stoppedObjects = {{41, 1}};
  establish();

  publishGroup(41, 4);

  EXPECT_EQ(cache()->inspect({41, 0}, {42, 0}), MoQGroupCache::Coverage::Ready);
}

TEST_F(MoQProxyJoiningTest, GroupEndIsProvenByEveryCleanFinForm) {
  establish();

  EXPECT_TRUE(openSubgroup(41)
                  ->object(0, payloadOf(10), noExtensions(), true)
                  .hasValue());
  auto byPayload = openSubgroup(42);
  EXPECT_TRUE(
      byPayload->beginObject(0, 4, payloadOf(2), noExtensions()).hasValue());
  EXPECT_TRUE(byPayload->objectPayload(payloadOf(2), true).hasValue());
  auto byEndOfSubgroup = openSubgroup(43);
  EXPECT_TRUE(byEndOfSubgroup->object(0, payloadOf(10), noExtensions(), false)
                  .hasValue());
  EXPECT_TRUE(byEndOfSubgroup->endOfSubgroup().hasValue());

  EXPECT_EQ(cache()->inspect({41, 0}, {44, 0}), MoQGroupCache::Coverage::Ready);
}

// After PUBLISH_DONE, already received history is still served locally, and a
// miss still reaches the upstream session that remains connected.
TEST_F(MoQProxyJoiningTest, DrainingTrackStillServesHistory) {
  establish(AbsoluteLocation{39, 0});
  publishGroup(40, 2);
  publishGroup(41, 2);
  auto active = openSubgroup(42, /*containsLastInGroup=*/false);
  EXPECT_TRUE(
      active->object(0, payloadOf(10), noExtensions(), false).hasValue());
  EXPECT_TRUE(
      active->object(1, payloadOf(10), noExtensions(), false).hasValue());
  auto viewer = addViewer(RequestID(5));
  // Gives the viewer an open subgroup, so it drains instead of leaving.
  EXPECT_TRUE(
      active->object(2, payloadOf(10), noExtensions(), false).hasValue());
  upstreamConsumer_->publishDone(
      PublishDone{
          RequestID(0), PublishDoneStatusCode::TRACK_ENDED, 0, "ended"});
  EXPECT_CALL(*upstreamSession_, fetch(_, _))
      .WillOnce(
          [this](Fetch request, std::shared_ptr<FetchConsumer>)
              -> folly::coro::movable_task<Publisher::FetchResult> {
            co_return makeFetchHandle(request.requestID);
          });
  auto consumer = std::make_shared<test::RecordingFetchConsumer>();

  auto local =
      fetch(viewer, joiningFetch(RequestID(7), RequestID(5), 41), consumer);
  drive();
  auto miss = fetch(viewer, joiningFetch(RequestID(8), RequestID(5), 10));

  ASSERT_TRUE(local.hasValue());
  EXPECT_EQ(
      consumer->log,
      expectedReplay(
          {"object 41/0 10",
           "object 41/1 10",
           "object 42/0 10",
           "object 42/1 10"}));
  EXPECT_TRUE(miss.hasValue());
}

// A miss whose upstream can no longer serve history is an error, never an
// empty or fabricated response.
TEST_F(MoQProxyJoiningTest, MissOnUnavailableUpstreamIsAnError) {
  establish();
  auto active = openSubgroup(42, /*containsLastInGroup=*/false);
  EXPECT_TRUE(
      active->object(0, payloadOf(10), noExtensions(), false).hasValue());
  auto viewer = addViewer(RequestID(5));
  EXPECT_TRUE(
      active->object(1, payloadOf(10), noExtensions(), false).hasValue());
  upstreamConsumer_->publishDone(
      PublishDone{
          RequestID(0), PublishDoneStatusCode::TRACK_ENDED, 0, "ended"});
  EXPECT_CALL(*upstreamSession_, fetch(_, _))
      .WillOnce(
          [](Fetch request, std::shared_ptr<FetchConsumer>)
              -> folly::coro::movable_task<Publisher::FetchResult> {
            co_return folly::makeUnexpected(
                FetchError{
                    request.requestID,
                    FetchErrorCode::INTERNAL_ERROR,
                    "session closed"});
          });
  auto consumer = std::make_shared<test::RecordingFetchConsumer>();

  auto result =
      fetch(viewer, joiningFetch(RequestID(7), RequestID(5), 10), consumer);

  ASSERT_TRUE(result.hasError());
  EXPECT_EQ(result.error().errorCode, FetchErrorCode::INTERNAL_ERROR);
  EXPECT_EQ(result.error().requestID, RequestID(7));
  EXPECT_TRUE(consumer->log.empty());
}

// An upstream that refuses the FETCH as going away, with no switch to take
// history from another: the viewer gets the refusal, after one attempt.
TEST_F(MoQProxyJoiningTest, HistoryRefusedAsGoingAwayWithoutASwitchFails) {
  establish();
  auto active = openSubgroup(42, /*containsLastInGroup=*/false);
  EXPECT_TRUE(
      active->object(0, payloadOf(10), noExtensions(), false).hasValue());
  auto viewer = addViewer(RequestID(5));
  EXPECT_CALL(*upstreamSession_, fetch(_, _))
      .WillOnce(
          [](Fetch request, std::shared_ptr<FetchConsumer>)
              -> folly::coro::movable_task<Publisher::FetchResult> {
            co_return folly::makeUnexpected(
                FetchError{
                    request.requestID,
                    FetchErrorCode::GOING_AWAY,
                    "Session received GOAWAY"});
          });

  auto reply = startFetch(
      viewer,
      joiningFetch(RequestID(7), RequestID(5), 10),
      std::make_shared<NiceMock<MockFetchConsumer>>());
  drive();

  ASSERT_TRUE(reply.isReady());
  auto result = std::move(reply).get();
  ASSERT_TRUE(result.hasError());
  EXPECT_EQ(result.error().errorCode, FetchErrorCode::GOING_AWAY);
  EXPECT_EQ(result.error().requestID, RequestID(7));
}

// A track whose upstream can be lost, with a second upstream to switch to.
class RecordingObjectObserver final : public MoQProxyTrackObserver {
 public:
  struct Chunk {
    MoQProxyObjectId id;
    size_t bytes{0};
    bool first{false};
    bool complete{false};
    size_t extensions{0};

    bool operator==(const Chunk&) const = default;
  };
  struct Forwarded {
    MoQProxyObjectId id;

    bool operator==(const Forwarded&) const = default;
  };

  void onObjectData(const MoQProxyObjectChunk& chunk) override {
    chunks.push_back(
        Chunk{
            .id = chunk.id,
            .bytes =
                chunk.payload ? chunk.payload->computeChainDataLength() : 0,
            .first = chunk.first,
            .complete = chunk.complete,
            .extensions = chunk.extensions ? chunk.extensions->size() : 0});
  }

  void onObjectForwarded(const MoQProxyObjectForwarded& event) override {
    forwarded.push_back(Forwarded{.id = event.id});
  }

  void onUpstreamExtensions(const Extensions& extensions) override {
    upstreamExtensions.push_back(extensions);
  }

  Extensions downstreamExtensions(Extensions upstream) override {
    upstream.insertMutableExtension(Extension(kAddedType, 1));
    return upstream;
  }

  static constexpr uint64_t kAddedType{0x12};
  std::vector<Chunk> chunks;
  std::vector<Forwarded> forwarded;
  std::vector<Extensions> upstreamExtensions;
};

TEST(MoQProxyObjectTapTest, AThrowingForwardDoesNotStopLaterReports) {
  auto observer = std::make_shared<RecordingObjectObserver>();
  auto tap = std::make_shared<MoQProxyObjectTap>(
      observer, [] { return std::chrono::steady_clock::now(); });

  EXPECT_THROW(
      tap->forwardLastByte(
          MoQProxyObjectId{1, 0, 0},
          []() -> int { throw std::runtime_error("write failed"); }),
      std::runtime_error);
  tap->forwardLastByte(MoQProxyObjectId{1, 0, 1}, [&] {
    tap->onDownstreamWrite();
    return 0;
  });

  ASSERT_EQ(observer->forwarded.size(), 1);
  EXPECT_EQ(observer->forwarded[0].id, (MoQProxyObjectId{1, 0, 1}));
}

class MoQProxyTrackObserverTest : public MoQProxyJoiningTest {
 protected:
  MoQProxyTrackObserverTest() {
    trackObservers_ = [this](const FullTrackName& fullTrackName) {
      observedTracks_.push_back(fullTrackName);
      return observer_;
    };
  }

  std::shared_ptr<RecordingObjectObserver> observer_{
      std::make_shared<RecordingObjectObserver>()};
  std::vector<FullTrackName> observedTracks_;
};

TEST_F(MoQProxyTrackObserverTest, ReportsEachObjectOnceHoweverManyGetIt) {
  establish();
  addViewer(RequestID(5));
  Extensions extensions;
  extensions.insertMutableExtension(Extension(0x10, 7));

  EXPECT_TRUE(openSubgroup(41)
                  ->object(0, payloadOf(10), std::move(extensions), false)
                  .hasValue());

  const std::vector<FullTrackName> tracks{kTrackName};
  EXPECT_EQ(observedTracks_, tracks);
  const std::vector<RecordingObjectObserver::Chunk> chunks{
      {.id = {41, 0, 0},
       .bytes = 10,
       .first = true,
       .complete = true,
       .extensions = 1}};
  EXPECT_EQ(observer_->chunks, chunks);
  const std::vector<RecordingObjectObserver::Forwarded> forwarded{
      {.id = {41, 0, 0}}};
  EXPECT_EQ(observer_->forwarded, forwarded);
}

TEST_F(MoQProxyTrackObserverTest, SubscribersAreToldWhatTheObserverMakesOfIt) {
  upstreamExtensions_.insertMutableExtension(Extension(0x10, 7));
  establish();
  addViewer(RequestID(5));

  ASSERT_EQ(observer_->upstreamExtensions.size(), 1);
  EXPECT_EQ(observer_->upstreamExtensions[0].getIntExtension(0x10), 7);
  for (const auto& handle : {firstHandle_, viewerHandles_.back()}) {
    const auto& told = handle->subscribeOk().extensions;
    EXPECT_EQ(told.getIntExtension(0x10), 7);
    EXPECT_EQ(told.getIntExtension(RecordingObjectObserver::kAddedType), 1);
  }
}

TEST_F(MoQProxyTrackObserverTest, StreamedObjectIsForwardedAtItsLastChunk) {
  establish();
  auto subgroup = openSubgroup(41);

  EXPECT_TRUE(
      subgroup->beginObject(0, 20, payloadOf(5), noExtensions()).hasValue());
  EXPECT_TRUE(observer_->forwarded.empty());
  EXPECT_TRUE(subgroup->objectPayload(payloadOf(15), false).hasValue());

  const std::vector<RecordingObjectObserver::Chunk> chunks{
      {.id = {41, 0, 0}, .bytes = 5, .first = true},
      {.id = {41, 0, 0}, .bytes = 15, .complete = true}};
  EXPECT_EQ(observer_->chunks, chunks);
  const std::vector<RecordingObjectObserver::Forwarded> forwarded{
      {.id = {41, 0, 0}}};
  EXPECT_EQ(observer_->forwarded, forwarded);
}

TEST_F(MoQProxyTrackObserverTest, RefusedWriteIsNotForwarded) {
  firstViewerLive_->stoppedObjects = {{41, 0}};
  establish();

  publishGroup(41, 1);
  publishGroup(42, 1);

  EXPECT_EQ(observer_->chunks.size(), 2);
  const std::vector<RecordingObjectObserver::Forwarded> forwarded{
      {.id = {42, 0, 0}}};
  EXPECT_EQ(observer_->forwarded, forwarded);
}

TEST_F(MoQProxyTrackObserverTest, ReportsObjectStreams) {
  establish();

  EXPECT_TRUE(upstreamConsumer_
                  ->objectStream(
                      ObjectHeader(41, 3, 0, kDefaultPriority, 10),
                      payloadOf(10),
                      false)
                  .hasValue());

  const std::vector<RecordingObjectObserver::Chunk> chunks{
      {.id = {41, 3, 0}, .bytes = 10, .first = true, .complete = true}};
  EXPECT_EQ(observer_->chunks, chunks);
  const std::vector<RecordingObjectObserver::Forwarded> forwarded{
      {.id = {41, 3, 0}}};
  EXPECT_EQ(observer_->forwarded, forwarded);
}

class MoQProxyJoiningSwitchTest : public MoQProxyJoiningTest {
 protected:
  void SetUp() override {
    MoQProxyJoiningTest::SetUp();
    replacementSession_ =
        std::make_shared<NiceMock<test::MockMoQSession>>(executor_);
    ON_CALL(*replacementSession_, getNegotiatedVersion())
        .WillByDefault(Return(kVersionDraftCurrent));
    replacementProvider_ =
        std::make_shared<TestUpstreamProvider>(replacementSession_);
    proxy_ = MoQProxy::create({provider_, replacementProvider_}, makeOptions());
  }

  // The track forwards group 42, and a viewer joins it.
  std::shared_ptr<NiceMock<test::MockMoQSession>> establishWithViewer() {
    establish();
    active_ = openSubgroup(42, /*containsLastInGroup=*/false);
    EXPECT_TRUE(
        active_->object(0, payloadOf(10), noExtensions(), false).hasValue());
    return addViewer(RequestID(5));
  }

  void loseUpstream() {
    upstreamConsumer_->publishDone(
        PublishDone{
            RequestID(0),
            PublishDoneStatusCode::SESSION_CLOSED,
            0,
            "session closed"});
  }

  // The second upstream takes the track's SUBSCRIBE.
  void expectReplacementSubscribe() {
    EXPECT_CALL(*replacementSession_, subscribe(_, _))
        .WillOnce(
            [this](
                SubscribeRequest request,
                auto) -> folly::coro::movable_task<Publisher::SubscribeResult> {
              co_return Publisher::SubscribeResult(makeUpstreamHandleAt(
                  request.requestID, AbsoluteLocation{42, 0}));
            });
  }

  // The upstream is lost as it fails the FETCH with code, after expose writes
  // to the FETCH's consumer, if given.
  void expectFailureAsTheUpstreamIsLost(
      FetchErrorCode code = FetchErrorCode::GOING_AWAY,
      std::function<void(FetchConsumer&)> expose = nullptr) {
    EXPECT_CALL(*upstreamSession_, fetch(_, _))
        .WillOnce(
            [this, code, expose](
                Fetch request, std::shared_ptr<FetchConsumer> consumer)
                -> folly::coro::movable_task<Publisher::FetchResult> {
              refusedConsumer_ = consumer;
              if (expose) {
                expose(*consumer);
              }
              loseUpstream();
              co_return folly::makeUnexpected(
                  FetchError{
                      request.requestID,
                      code,
                      code == FetchErrorCode::GOING_AWAY
                          ? "Session received GOAWAY"
                          : "session closed"});
            });
  }

  folly::SemiFuture<Publisher::FetchResult> startJoin(
      const std::shared_ptr<MoQSession>& viewer,
      folly::CancellationToken cancelled = {}) {
    return withSessionContext(viewer, [&]() {
      return folly::coro::co_withExecutor(
                 executor_.get(),
                 folly::coro::co_withCancellation(
                     std::move(cancelled),
                     proxy_->fetch(
                         joiningFetch(RequestID(7), RequestID(5), 10),
                         history_)))
          .start();
    });
  }

  static void expectGoingAway(
      folly::SemiFuture<Publisher::FetchResult>& reply,
      const std::string& reason) {
    ASSERT_TRUE(reply.isReady());
    auto result = std::move(reply).get();
    ASSERT_TRUE(result.hasError());
    EXPECT_EQ(result.error().errorCode, FetchErrorCode::GOING_AWAY);
    EXPECT_EQ(result.error().reasonPhrase, reason);
    EXPECT_EQ(result.error().requestID, RequestID(7));
  }

  std::shared_ptr<NiceMock<test::MockMoQSession>> replacementSession_;
  std::shared_ptr<TestUpstreamProvider> replacementProvider_;
  std::shared_ptr<test::RecordingFetchConsumer> history_{
      std::make_shared<test::RecordingFetchConsumer>()};
  std::shared_ptr<SubgroupConsumer> active_;
  // What the refused FETCH was given to write to.
  std::shared_ptr<FetchConsumer> refusedConsumer_;
};

// The upstream refuses the FETCH as going away and is lost: the history comes
// from the replacement the lost switch adopts, for the same range, and
// nothing the refused FETCH's stream delivers late reaches the viewer or the
// cache.
TEST_F(
    MoQProxyJoiningSwitchTest,
    HistoryRefusedDuringASwitchComesFromItsReplacement) {
  auto viewer = establishWithViewer();
  expectFailureAsTheUpstreamIsLost();
  expectReplacementSubscribe();
  Fetch upstreamRequest;
  EXPECT_CALL(*replacementSession_, fetch(_, _))
      .WillOnce(
          [&](Fetch request, std::shared_ptr<FetchConsumer>)
              -> folly::coro::movable_task<Publisher::FetchResult> {
            upstreamRequest = std::move(request);
            co_return makeFetchHandle(RequestID(200));
          });

  auto reply = startJoin(viewer);
  drive();

  ASSERT_TRUE(reply.isReady());
  EXPECT_TRUE(std::move(reply).get().hasValue());
  const auto* range = std::get_if<StandaloneFetch>(&upstreamRequest.args);
  ASSERT_NE(range, nullptr);
  EXPECT_EQ(range->start, AbsoluteLocation(10, 0));
  EXPECT_EQ(range->end, AbsoluteLocation(42, 1));
  ASSERT_NE(refusedConsumer_, nullptr);
  EXPECT_TRUE(
      refusedConsumer_
          ->object(10, 0, 0, payloadOf(10), noExtensions(), false, false)
          .hasError());
  EXPECT_TRUE(history_->log.empty());
  auto track = proxy_->findTrack(kTrackName);
  ASSERT_NE(track, nullptr);
  EXPECT_EQ(
      track->groupCache()->inspect(AbsoluteLocation{10, 0}, {10, 1}),
      MoQGroupCache::Coverage::Miss);
}

// The refused FETCH already wrote to the viewer's stream, so another upstream
// can't serve it.
TEST_F(MoQProxyJoiningSwitchTest, HistoryAlreadyExposedIsNotRetried) {
  auto viewer = establishWithViewer();
  expectFailureAsTheUpstreamIsLost(
      FetchErrorCode::GOING_AWAY, [](FetchConsumer& consumer) {
        EXPECT_TRUE(
            consumer
                .object(10, 0, 0, payloadOf(10), noExtensions(), false, false)
                .hasValue());
      });
  expectReplacementSubscribe();
  EXPECT_CALL(*replacementSession_, fetch(_, _)).Times(0);

  auto reply = startJoin(viewer);
  drive();

  expectGoingAway(reply, "Session received GOAWAY");
}

// The upstream forwarded a GOAWAY for the FETCH before refusing it, so the
// viewer already saw it.
TEST_F(MoQProxyJoiningSwitchTest, HistoryAfterARequestGoawayIsNotRetried) {
  auto viewer = establishWithViewer();
  expectFailureAsTheUpstreamIsLost(
      FetchErrorCode::GOING_AWAY,
      [](FetchConsumer& consumer) { consumer.goaway(Goaway{}); });
  expectReplacementSubscribe();
  EXPECT_CALL(*replacementSession_, fetch(_, _)).Times(0);

  auto reply = startJoin(viewer);
  drive();

  expectGoingAway(reply, "Session received GOAWAY");
}

// The upstream is lost while the FETCH waits for its reply, which fails: the
// history comes from the replacement.
TEST_F(
    MoQProxyJoiningSwitchTest,
    HistoryFailedAsTheUpstreamIsLostComesFromItsReplacement) {
  auto viewer = establishWithViewer();
  expectFailureAsTheUpstreamIsLost(FetchErrorCode::INTERNAL_ERROR);
  expectReplacementSubscribe();
  EXPECT_CALL(*replacementSession_, fetch(_, _))
      .WillOnce(
          [this](Fetch request, std::shared_ptr<FetchConsumer>)
              -> folly::coro::movable_task<Publisher::FetchResult> {
            co_return makeFetchHandle(request.requestID);
          });

  auto reply = startJoin(viewer);
  drive();

  ASSERT_TRUE(reply.isReady());
  EXPECT_TRUE(std::move(reply).get().hasValue());
}

// A join waiting for the lost switch's replacement fails when the switch does.
TEST_F(MoQProxyJoiningSwitchTest, AJoinWaitingForAFailedSwitchGoesAway) {
  auto viewer = establishWithViewer();
  replacementProvider_->exception = "no replacement";
  loseUpstream();
  EXPECT_CALL(*upstreamSession_, fetch(_, _)).Times(0);

  auto reply = startJoin(viewer);
  drive();
  ASSERT_FALSE(reply.isReady());
  timekeeper_->advance(MoQProxySwitchOptions{}.deadline);
  drive();

  expectGoingAway(reply, "no upstream for history");
  EXPECT_EQ(proxy_->switchStats().lostSwitches.failed, 1);
}

TEST_F(MoQProxyJoiningSwitchTest, ClosingTheProxyEndsAJoinWaitingForASwitch) {
  auto viewer = establishWithViewer();
  replacementProvider_->exception = "no replacement";
  expectFailureAsTheUpstreamIsLost();

  auto reply = startJoin(viewer);
  drive();
  ASSERT_FALSE(reply.isReady());
  proxy_->close();
  drive();

  expectGoingAway(reply, "proxy is closed");
}

TEST_F(MoQProxyJoiningSwitchTest, ACancelledJoinStopsWaitingForASwitch) {
  auto viewer = establishWithViewer();
  replacementProvider_->exception = "no replacement";
  loseUpstream();
  EXPECT_CALL(*upstreamSession_, fetch(_, _)).Times(0);
  folly::CancellationSource cancel;

  auto reply = startJoin(viewer, cancel.getToken());
  drive();
  ASSERT_FALSE(reply.isReady());
  cancel.requestCancellation();
  drive();

  ASSERT_TRUE(reply.isReady());
  auto result = std::move(reply).get();
  ASSERT_TRUE(result.hasError());
  EXPECT_EQ(result.error().errorCode, FetchErrorCode::CANCELLED);
}

TEST_F(MoQProxyJoiningTest, RetiredSubscriptionCannotBeJoined) {
  establish();
  publishGroup(41, 2);
  auto viewer = addViewer(RequestID(5));
  viewerHandles_.back()->unsubscribe();
  EXPECT_CALL(*upstreamSession_, fetch(_, _)).Times(0);

  auto result = fetch(viewer, joiningFetch(RequestID(7), RequestID(5), 41));

  ASSERT_TRUE(result.hasError());
  EXPECT_EQ(
      result.error().errorCode, FetchErrorCode::INVALID_JOINING_REQUEST_ID);
}

// Once accepted, the history response is independent of the subscription
// that anchored it.
TEST_F(MoQProxyJoiningTest, AcceptedReplayOutlivesItsSubscription) {
  establish();
  publishGroup(41, 2);
  auto viewer = addViewer(RequestID(5));
  auto consumer = std::make_shared<test::RecordingFetchConsumer>();
  consumer->readyWrites = 1;

  auto result =
      fetch(viewer, joiningFetch(RequestID(7), RequestID(5), 41), consumer);
  drive();
  ASSERT_TRUE(result.hasValue());
  viewerHandles_.back()->unsubscribe();
  drive();
  consumer->makeReady();
  drive();

  EXPECT_EQ(
      consumer->log, expectedReplay({"object 41/0 10", "object 41/1 10"}));
  EXPECT_FALSE(consumer->resetCode.has_value());
}

// A failed upstream attempt's late callbacks, including on a subgroup it
// opened before failing, can neither reach viewers nor populate the cache used
// by the attempt that succeeded.
TEST_F(MoQProxyJoiningTest, FailedAttemptCannotPopulateTheCache) {
  auto fallbackSession =
      std::make_shared<NiceMock<test::MockMoQSession>>(executor_);
  ON_CALL(*fallbackSession, getNegotiatedVersion())
      .WillByDefault(Return(kVersionDraftCurrent));
  auto fallbackProvider =
      std::make_shared<TestUpstreamProvider>(fallbackSession);
  proxy_ = MoQProxy::create({provider_, fallbackProvider}, makeOptions());
  std::shared_ptr<TrackConsumer> failedAttempt;
  std::shared_ptr<SubgroupConsumer> openedBeforeFailure;
  EXPECT_CALL(*upstreamSession_, subscribe(_, _))
      .WillOnce(
          [&](SubscribeRequest request, std::shared_ptr<TrackConsumer> consumer)
              -> folly::coro::movable_task<Publisher::SubscribeResult> {
            failedAttempt = consumer;
            auto subgroup =
                consumer->beginSubgroup(41, 0, kDefaultPriority, {});
            EXPECT_TRUE(subgroup.hasValue());
            if (subgroup.hasValue()) {
              openedBeforeFailure = std::move(subgroup.value());
            }
            co_return folly::makeUnexpected(
                SubscribeError{
                    request.requestID,
                    SubscribeErrorCode::INTERNAL_ERROR,
                    "upstream failed"});
          });
  EXPECT_CALL(*fallbackSession, subscribe(_, _))
      .WillOnce(
          [this](SubscribeRequest request, std::shared_ptr<TrackConsumer>)
              -> folly::coro::movable_task<Publisher::SubscribeResult> {
            co_return Publisher::SubscribeResult(makeUpstreamHandleAt(
                request.requestID, AbsoluteLocation{40, 0}));
          });
  auto subscribed = subscribe(
      firstViewer_, makeSubscribeRequest(RequestID(1)), firstViewerLive_);
  ASSERT_TRUE(subscribed.hasValue());

  ASSERT_NE(openedBeforeFailure, nullptr);

  auto lateObject =
      openedBeforeFailure->object(0, payloadOf(10), noExtensions(), false);
  auto late = failedAttempt->beginSubgroup(42, 0, kDefaultPriority, {});

  EXPECT_TRUE(lateObject.hasError());
  EXPECT_TRUE(late.hasError());
  EXPECT_EQ(cache()->residentGroups(), 0);
  EXPECT_TRUE(firstViewerLive_->received.empty());
}

}} // namespace moxygen
