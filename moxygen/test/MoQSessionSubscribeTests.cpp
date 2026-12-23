/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "moxygen/test/MoQSessionTestCommon.h"

#include <folly/coro/Collect.h>
#include <folly/coro/Timeout.h>
#include "moxygen/MoQTrackProperties.h"
#include "moxygen/relay/MoQSubscriptionForwarder.h"

using namespace moxygen;
using namespace moxygen::test;
using testing::_;

// === SUBSCRIBE tests ===

CO_TEST_P_X(Draft22Test, SubscribeOmitsUnrequestedTrackProperties) {
  co_await setupMoQSession();
  expectSubscribe([](auto sub, auto) -> TaskSubscribeResult {
    EXPECT_FALSE(sub.includeProperties);
    auto ok = makeSubscribeOkResult(sub)->subscribeOk();
    ok.extensions.insertMutableExtension(
        Extension{kPublisherPriorityExtensionType, 100});
    co_return std::make_shared<MockSubscriptionHandle>(std::move(ok));
  });

  auto request = getSubscribe(kTestTrackName);
  request.includeProperties = false;
  auto result = co_await clientSession_->subscribe(request, subscribeCallback_);
  EXPECT_TRUE(result.hasValue());
  if (result.hasError()) {
    clientSession_->close(SessionCloseErrorCode::NO_ERROR);
    co_return;
  }
  EXPECT_TRUE(result.value()->subscribeOk().extensions.empty());

  EXPECT_CALL(*subscribeCallback_, publishDone(_))
      .WillOnce(testing::Return(folly::unit));
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
  co_await rescheduleN(4);
}

// The publisher clears its handler while answering the first of two
// SUBSCRIBEs. The second gets an error.
CO_TEST_P_X(MoQSessionTest, SubscribeAfterPublishHandlerCleared) {
  co_await setupMoQSession();
  EXPECT_CALL(*serverPublisher, subscribe(_, _))
      .WillOnce([this](auto sub, auto) -> TaskSubscribeResult {
        serverSession_->setPublishHandler(nullptr);
        co_return folly::makeUnexpected(
            SubscribeError{
                sub.requestID, SubscribeErrorCode::INTERNAL_ERROR, "first"});
      });

  auto secondConsumer =
      std::make_shared<testing::NiceMock<MockTrackConsumer>>();
  // GCC 11 hits an ICE on a structured binding of co_await here.
  auto firstSub = getSubscribe(kTestTrackName);
  auto secondSub =
      getSubscribe(FullTrackName{TrackNamespace{{"foo"}}, "other"});
  auto results = co_await folly::coro::collectAll(
      clientSession_->subscribe(firstSub, subscribeCallback_),
      clientSession_->subscribe(secondSub, secondConsumer));
  EXPECT_TRUE(std::get<0>(results).hasError());
  EXPECT_TRUE(std::get<1>(results).hasError());
  EXPECT_FALSE(serverSession_->isClosed());
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// The subscriber's requested order wins over the publisher's default.
CO_TEST_P_X(MoQSessionTest, SubscribeOkReportsTheRequestedGroupOrder) {
  co_await setupMoQSession();
  expectSubscribe([](auto sub, auto) -> TaskSubscribeResult {
    auto ok = makeSubscribeOkResult(sub)->subscribeOk();
    setPublisherGroupOrder(ok, GroupOrder::OldestFirst);
    co_return std::make_shared<MockSubscriptionHandle>(std::move(ok));
  });

  auto request = getSubscribe(kTestTrackName);
  request.groupOrder = GroupOrder::NewestFirst;
  auto result = co_await clientSession_->subscribe(request, subscribeCallback_);
  EXPECT_TRUE(result.hasValue());
  if (result.hasError()) {
    clientSession_->close(SessionCloseErrorCode::NO_ERROR);
    co_return;
  }
  EXPECT_EQ(result.value()->subscribeOk().groupOrder, GroupOrder::NewestFirst);

  EXPECT_CALL(*subscribeCallback_, publishDone(_))
      .WillOnce(testing::Return(folly::unit));
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
  co_await rescheduleN(4);
}

CO_TEST_P_X(MoQSessionTest, SubscribeOkDuplicateTrackAlias) {
  co_await setupMoQSession();
  const TrackAlias alias(100);
  auto firstConsumer =
      std::make_shared<testing::StrictMock<MockTrackConsumer>>();
  auto secondConsumer =
      std::make_shared<testing::StrictMock<MockTrackConsumer>>();
  EXPECT_CALL(*firstConsumer, setTrackAlias(alias))
      .WillOnce(testing::Return(folly::unit));
  EXPECT_CALL(*clientSubscriberStatsCallback_, onSubscribeSuccess()).Times(1);
  EXPECT_CALL(*clientSubscriberStatsCallback_, onSubscriptionBegin()).Times(1);
  expectSubscribe([alias](auto sub, auto) -> TaskSubscribeResult {
    auto ok = makeSubscribeOkResult(sub)->subscribeOk();
    ok.trackAlias = alias;
    co_return std::make_shared<MockSubscriptionHandle>(std::move(ok));
  });
  auto first = co_await clientSession_->subscribe(
      getSubscribe(kTestTrackName), firstConsumer);
  EXPECT_TRUE(first.hasValue());
  if (first.hasError()) {
    clientSession_->close(SessionCloseErrorCode::NO_ERROR);
    co_return;
  }
  EXPECT_FALSE(clientSession_->isClosed());

  struct CloseCallback : MoQSession::MoQSessionCloseCallback {
    void onMoQSessionClosed(
        SessionCloseErrorCode error,
        folly::Optional<uint32_t>) override {
      EXPECT_EQ(error, SessionCloseErrorCode::DUPLICATE_TRACK_ALIAS);
      ++count;
    }
    size_t count{0};
  } closeCallback;
  clientSession_->setSessionCloseCallback(&closeCallback);
  EXPECT_CALL(*firstConsumer, publishDone(_)).WillOnce([](PublishDone done) {
    EXPECT_EQ(done.statusCode, PublishDoneStatusCode::SESSION_CLOSED);
    return folly::Expected<folly::Unit, MoQPublishError>(folly::unit);
  });
  ON_CALL(*secondConsumer, setTrackAlias(_))
      .WillByDefault(testing::Return(folly::unit));
  EXPECT_CALL(*secondConsumer, setTrackAlias(_)).Times(0);
  EXPECT_CALL(*secondConsumer, beginSubgroup(_, _, _, _)).Times(0);
  EXPECT_CALL(*secondConsumer, objectStream(_, _, _)).Times(0);
  EXPECT_CALL(*secondConsumer, datagram(_, _, _)).Times(0);
  EXPECT_CALL(*secondConsumer, publishDone(_)).Times(0);
  EXPECT_CALL(
      *clientSubscriberStatsCallback_,
      onSubscribeError(SubscribeErrorCode::INTERNAL_ERROR));
  expectSubscribe([alias](auto sub, auto) -> TaskSubscribeResult {
    auto ok = makeSubscribeOkResult(sub)->subscribeOk();
    ok.trackAlias = alias;
    co_return std::make_shared<MockSubscriptionHandle>(std::move(ok));
  });
  FullTrackName secondTrack{TrackNamespace{{"foo"}}, "other"};
  auto second = co_await folly::coro::co_awaitTry(
      folly::coro::timeout(
          clientSession_->subscribe(getSubscribe(secondTrack), secondConsumer),
          std::chrono::seconds(1)));
  EXPECT_FALSE(second.hasException());
  if (second.hasValue()) {
    EXPECT_TRUE(second->hasError())
        << "SUBSCRIBE_OK completed after close=" << clientSession_->isClosed();
    if (second->hasError()) {
      EXPECT_EQ(second->error().errorCode, SubscribeErrorCode::INTERNAL_ERROR);
    }
  }
  EXPECT_TRUE(clientSession_->isClosed());
  co_await rescheduleN(4);
  EXPECT_EQ(closeCallback.count, 1);
  clientSession_->setSessionCloseCallback(nullptr);
}

CO_TEST_P_X(MoQSessionTest, SubscribeOkDistinctTrackAliases) {
  co_await setupMoQSession();
  EXPECT_CALL(*clientSubscriberStatsCallback_, onSubscribeSuccess()).Times(2);
  EXPECT_CALL(*clientSubscriberStatsCallback_, onSubscriptionBegin()).Times(2);
  EXPECT_CALL(*clientSubscriberStatsCallback_, onSubscribeError(_)).Times(0);
  for (uint64_t i = 0; i < 2; ++i) {
    const TrackAlias alias(100 + i);
    auto consumer = std::make_shared<testing::StrictMock<MockTrackConsumer>>();
    EXPECT_CALL(*consumer, setTrackAlias(alias))
        .WillOnce(testing::Return(folly::unit));
    EXPECT_CALL(*consumer, publishDone(_)).WillOnce([](PublishDone done) {
      EXPECT_EQ(done.statusCode, PublishDoneStatusCode::SESSION_CLOSED);
      return folly::Expected<folly::Unit, MoQPublishError>(folly::unit);
    });
    expectSubscribe([alias](auto sub, auto) -> TaskSubscribeResult {
      auto ok = makeSubscribeOkResult(sub)->subscribeOk();
      ok.trackAlias = alias;
      co_return std::make_shared<MockSubscriptionHandle>(std::move(ok));
    });
    FullTrackName track{TrackNamespace{{"foo"}}, i == 0 ? "first" : "second"};
    auto result = co_await folly::coro::co_awaitTry(
        folly::coro::timeout(
            clientSession_->subscribe(getSubscribe(track), consumer),
            std::chrono::seconds(1)));
    EXPECT_FALSE(result.hasException());
    if (result.hasValue()) {
      EXPECT_TRUE(result->hasValue());
      if (result->hasValue()) {
        EXPECT_EQ(result->value()->subscribeOk().trackAlias, alias);
      }
    }
    EXPECT_FALSE(clientSession_->isClosed());
  }
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
  co_await rescheduleN(4);
}

namespace {

std::shared_ptr<testing::NiceMock<MockTrackConsumer>> makeTrackConsumer() {
  auto consumer = std::make_shared<testing::NiceMock<MockTrackConsumer>>();
  ON_CALL(*consumer, setTrackAlias(_))
      .WillByDefault(testing::Return(folly::unit));
  ON_CALL(*consumer, publishDone(_))
      .WillByDefault(testing::Return(folly::unit));
  return consumer;
}

void expectObjectZero(MockTrackConsumer& consumer, bool& received) {
  auto subgroup = std::make_shared<testing::NiceMock<MockSubgroupConsumer>>();
  ON_CALL(*subgroup, object(0, _, _, _))
      .WillByDefault([&received](uint64_t, Payload, const Extensions&, bool) {
        received = true;
        return folly::Expected<folly::Unit, MoQPublishError>(folly::unit);
      });
  EXPECT_CALL(consumer, beginSubgroup(0, 0, _, _))
      .WillOnce(testing::Return(subgroup));
}

bool publishObjectZero(MoQSubscriptionForwarder& forwarder) {
  auto subgroup = forwarder.beginSubgroup(0, 0, kDefaultPriority);
  return subgroup.hasValue() &&
      (*subgroup)
          ->object(0, moxygen::test::makeBuf(10), noExtensions(), true)
          .hasValue();
}

struct HeldAnswer {
  folly::coro::Baton added;
  folly::coro::Baton release;
};

folly::coro::movable_task<Publisher::SubscribeResult> answerWhenReleased(
    std::shared_ptr<Publisher::SubscriptionHandle> handle,
    folly::coro::Baton& release) {
  co_await release;
  co_return handle;
}

std::function<folly::coro::movable_task<Publisher::SubscribeResult>(
    const SubscribeRequest&,
    std::shared_ptr<TrackConsumer>)>
subscribeThrough(
    std::shared_ptr<MoQSubscriptionForwarder> forwarder,
    SessionId sessionId,
    HeldAnswer* held = nullptr) {
  return [forwarder, sessionId, held](
             const SubscribeRequest& sub, std::shared_ptr<TrackConsumer> pub)
             -> folly::coro::movable_task<Publisher::SubscribeResult> {
    std::shared_ptr<Publisher::SubscriptionHandle> handle =
        forwarder->addSubscriber(sessionId, sub, std::move(pub));
    if (!held) {
      return folly::coro::makeTask<Publisher::SubscribeResult>(
          Publisher::SubscribeResult(std::move(handle)));
    }
    held->added.post();
    return answerWhenReleased(std::move(handle), held->release);
  };
}

} // namespace

CO_TEST_P_X(
    MoQSessionTest,
    DuplicateSubscribeThroughAForwarderClosesTheSessionByDefault) {
  co_await setupMoQSession();
  auto forwarder = std::make_shared<MoQSubscriptionForwarder>(kTestTrackName);
  EXPECT_CALL(*serverPublisher, subscribe(_, _))
      .Times(2)
      .WillRepeatedly(subscribeThrough(forwarder, serverSession_->sessionId()));
  struct CloseCallback : MoQSession::MoQSessionCloseCallback {
    void onMoQSessionClosed(
        SessionCloseErrorCode error,
        folly::Optional<uint32_t>) override {
      errors.push_back(error);
    }
    std::vector<SessionCloseErrorCode> errors;
  } closeCallback;
  clientSession_->setSessionCloseCallback(&closeCallback);

  auto [first, second] = co_await folly::coro::collectAll(
      clientSession_->subscribe(
          getSubscribe(kTestTrackName), makeTrackConsumer()),
      clientSession_->subscribe(
          getSubscribe(kTestTrackName), makeTrackConsumer()));

  EXPECT_TRUE(first.hasValue());
  EXPECT_TRUE(second.hasError());
  co_await rescheduleN(4);
  const std::vector<SessionCloseErrorCode> duplicateAlias{
      SessionCloseErrorCode::DUPLICATE_TRACK_ALIAS};
  EXPECT_EQ(closeCallback.errors, duplicateAlias);
  clientSession_->setSessionCloseCallback(nullptr);
}

CO_TEST_P_X(MoQSessionTest, ForwardersWhoseSourcesShareAnAliasKeepTracksApart) {
  co_await setupMoQSession();
  const FullTrackName otherTrackName{kTestTrackName.trackNamespace, "other"};
  auto forwarder = std::make_shared<MoQSubscriptionForwarder>(kTestTrackName);
  auto otherForwarder =
      std::make_shared<MoQSubscriptionForwarder>(otherTrackName);
  EXPECT_TRUE(forwarder->setTrackAlias(TrackAlias(0)).hasValue());
  EXPECT_TRUE(otherForwarder->setTrackAlias(TrackAlias(0)).hasValue());
  EXPECT_CALL(*serverPublisher, subscribe(_, _))
      .WillOnce(subscribeThrough(forwarder, serverSession_->sessionId()))
      .WillOnce(subscribeThrough(otherForwarder, serverSession_->sessionId()));
  struct CloseCallback : MoQSession::MoQSessionCloseCallback {
    void onMoQSessionClosed(
        SessionCloseErrorCode error,
        folly::Optional<uint32_t>) override {
      errors.push_back(error);
    }
    std::vector<SessionCloseErrorCode> errors;
  } closeCallback;
  clientSession_->setSessionCloseCallback(&closeCallback);
  auto consumer = makeTrackConsumer();
  auto otherConsumer = makeTrackConsumer();
  bool received = false;
  bool otherReceived = false;
  expectObjectZero(*consumer, received);
  expectObjectZero(*otherConsumer, otherReceived);

  auto subscription = co_await clientSession_->subscribe(
      getSubscribe(kTestTrackName), consumer);
  auto otherSubscription = co_await clientSession_->subscribe(
      getSubscribe(otherTrackName), otherConsumer);
  EXPECT_TRUE(publishObjectZero(*forwarder));
  EXPECT_TRUE(publishObjectZero(*otherForwarder));
  co_await rescheduleN(4);

  EXPECT_TRUE(subscription.hasValue());
  EXPECT_TRUE(otherSubscription.hasValue());
  if (subscription.hasValue() && otherSubscription.hasValue()) {
    EXPECT_NE(
        subscription.value()->subscribeOk().trackAlias,
        otherSubscription.value()->subscribeOk().trackAlias);
  }
  EXPECT_TRUE(received);
  EXPECT_TRUE(otherReceived);
  EXPECT_TRUE(closeCallback.errors.empty());
  clientSession_->setSessionCloseCallback(nullptr);
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
  co_await rescheduleN(4);
}

CO_TEST_P_X(MoQSessionTest, ReplacingForwarderEndsTheFirstOfTwoLiveSubscribes) {
  co_await setupMoQSession();
  auto forwarder = std::make_shared<MoQSubscriptionForwarder>(kTestTrackName);
  forwarder->setReplaceDuplicateSubscriptions(true);
  EXPECT_CALL(*serverPublisher, subscribe(_, _))
      .Times(2)
      .WillRepeatedly(subscribeThrough(forwarder, serverSession_->sessionId()));
  auto firstConsumer = makeTrackConsumer();
  EXPECT_CALL(*firstConsumer, publishDone(_))
      .WillOnce([](const PublishDone& done) {
        EXPECT_EQ(done.statusCode, PublishDoneStatusCode::SUBSCRIPTION_ENDED);
        return folly::Expected<folly::Unit, MoQPublishError>(folly::unit);
      });
  auto secondConsumer = makeTrackConsumer();
  bool received = false;
  expectObjectZero(*secondConsumer, received);

  auto [first, second] = co_await folly::coro::collectAll(
      clientSession_->subscribe(getSubscribe(kTestTrackName), firstConsumer),
      clientSession_->subscribe(getSubscribe(kTestTrackName), secondConsumer));

  EXPECT_TRUE(first.hasValue());
  EXPECT_TRUE(second.hasValue());
  if (first.hasValue() && second.hasValue()) {
    EXPECT_NE(
        first.value()->subscribeOk().trackAlias,
        second.value()->subscribeOk().trackAlias);
  }
  co_await rescheduleN(4);
  EXPECT_TRUE(publishObjectZero(*forwarder));
  co_await rescheduleN(8);
  EXPECT_TRUE(received);
  EXPECT_FALSE(clientSession_->isClosed());
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
  co_await rescheduleN(4);
}

CO_TEST_P_X(
    MoQSessionTest,
    ReplacedSubscribeUnsubscribedAfterTheNewOkKeepsTheNew) {
  co_await setupMoQSession();
  auto forwarder = std::make_shared<MoQSubscriptionForwarder>(kTestTrackName);
  forwarder->setReplaceDuplicateSubscriptions(true);
  EXPECT_CALL(*serverPublisher, subscribe(_, _))
      .Times(2)
      .WillRepeatedly(subscribeThrough(forwarder, serverSession_->sessionId()));
  auto secondConsumer = makeTrackConsumer();
  bool received = false;
  expectObjectZero(*secondConsumer, received);

  auto firstFuture = folly::coro::co_withExecutor(
                         &eventBase_,
                         clientSession_->subscribe(
                             getSubscribe(kTestTrackName), makeTrackConsumer()))
                         .start()
                         .via(&eventBase_);
  auto secondFuture = folly::coro::co_withExecutor(
                          &eventBase_,
                          clientSession_->subscribe(
                              getSubscribe(kTestTrackName), secondConsumer))
                          .start()
                          .via(&eventBase_);
  auto first = co_await std::move(firstFuture);
  EXPECT_TRUE(first.hasValue());
  if (first.hasValue()) {
    first.value()->unsubscribe();
  }
  auto second = co_await std::move(secondFuture);

  EXPECT_TRUE(second.hasValue());
  co_await rescheduleN(4);
  EXPECT_TRUE(publishObjectZero(*forwarder));
  co_await rescheduleN(8);
  EXPECT_TRUE(received);
  EXPECT_FALSE(clientSession_->isClosed());
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
  co_await rescheduleN(4);
}

CO_TEST_P_X(
    MoQSessionTest,
    ReplacedSubscribeUnsubscribedBeforeTheNewOkKeepsTheNew) {
  co_await setupMoQSession();
  auto forwarder = std::make_shared<MoQSubscriptionForwarder>(kTestTrackName);
  forwarder->setReplaceDuplicateSubscriptions(true);
  HeldAnswer held;
  EXPECT_CALL(*serverPublisher, subscribe(_, _))
      .WillOnce(subscribeThrough(forwarder, serverSession_->sessionId()))
      .WillOnce(
          subscribeThrough(forwarder, serverSession_->sessionId(), &held));
  auto secondConsumer = makeTrackConsumer();
  bool received = false;
  expectObjectZero(*secondConsumer, received);

  auto firstFuture = folly::coro::co_withExecutor(
                         &eventBase_,
                         clientSession_->subscribe(
                             getSubscribe(kTestTrackName), makeTrackConsumer()))
                         .start()
                         .via(&eventBase_);
  auto secondFuture = folly::coro::co_withExecutor(
                          &eventBase_,
                          clientSession_->subscribe(
                              getSubscribe(kTestTrackName), secondConsumer))
                          .start()
                          .via(&eventBase_);
  auto first = co_await std::move(firstFuture);
  co_await held.added;
  EXPECT_TRUE(first.hasValue());
  if (first.hasValue()) {
    first.value()->unsubscribe();
  }
  co_await rescheduleN(4);
  held.release.post();
  auto second = co_await std::move(secondFuture);

  EXPECT_TRUE(second.hasValue());
  co_await rescheduleN(4);
  EXPECT_TRUE(publishObjectZero(*forwarder));
  co_await rescheduleN(8);
  EXPECT_TRUE(received);
  EXPECT_FALSE(clientSession_->isClosed());
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
  co_await rescheduleN(4);
}

CO_TEST_P_X(MoQSessionTest, ServerInitiatedSubscribe) {
  co_await setupMoQSession();
  expectSubscribe(
      [this](auto sub, auto pub) -> TaskSubscribeResult {
        eventBase_.add([pub, sub] {
          auto sgp = pub->beginSubgroup(0, 0, 0).value();
          sgp->object(0, moxygen::test::makeBuf(10));
          sgp->object(1, moxygen::test::makeBuf(10), noExtensions(), true);
          pub->publishDone(getTrackEndedPublishDone(sub.requestID));
        });
        co_return makeSubscribeOkResult(sub);
      },
      MoQControlCodec::Direction::CLIENT);

  auto sg1 = std::make_shared<testing::StrictMock<MockSubgroupConsumer>>();
  EXPECT_CALL(*subscribeCallback_, beginSubgroup(0, 0, 0, _))
      .WillOnce(testing::Return(sg1));
  EXPECT_CALL(*sg1, object(0, _, _, false))
      .WillOnce(testing::Return(folly::unit));
  EXPECT_CALL(*sg1, object(1, _, _, true))
      .WillOnce(testing::Return(folly::unit));
  expectPublishDone(MoQControlCodec::Direction::SERVER);
  auto res = co_await serverSession_->subscribe(
      getSubscribe(kTestTrackName), subscribeCallback_);
  co_await publishDone_;
  serverSession_->close(SessionCloseErrorCode::NO_ERROR);
}
CO_TEST_P_X(PreDraft18Test, MaxRequestID) {
  co_await setupMoQSession();
  {
    testing::InSequence enforceOrder;
    expectSubscribe(
        [](auto sub, auto) -> TaskSubscribeResult {
          co_return folly::makeUnexpected(
              SubscribeError{
                  sub.requestID, SubscribeErrorCode::UNAUTHORIZED, "bad"});
        },
        MoQControlCodec::Direction::SERVER,
        SubscribeErrorCode::UNAUTHORIZED);
    expectSubscribe([this](auto sub, auto pub) -> TaskSubscribeResult {
      eventBase_.add([pub, sub] {
        pub->publishDone(getTrackEndedPublishDone(sub.requestID));
      });
      co_return makeSubscribeOkResult(sub);
    });
    expectSubscribe([](auto sub, auto) -> TaskSubscribeResult {
      co_return makeSubscribeOkResult(sub);
    });
    expectSubscribe([](auto sub, auto) -> TaskSubscribeResult {
      co_return makeSubscribeOkResult(sub);
    });
  }
  auto trackPublisher1 =
      std::make_shared<testing::StrictMock<MockTrackConsumer>>();
  auto trackPublisher2 =
      std::make_shared<testing::StrictMock<MockTrackConsumer>>();
  auto trackPublisher3 =
      std::make_shared<testing::StrictMock<MockTrackConsumer>>();
  // Expect setTrackAlias to be called for each publisher and return folly::unit
  // if called
  EXPECT_CALL(*trackPublisher1, setTrackAlias(_))
      .WillRepeatedly(
          testing::Return(
              folly::Expected<folly::Unit, MoQPublishError>(folly::unit)));
  EXPECT_CALL(*trackPublisher2, setTrackAlias(_))
      .WillRepeatedly(
          testing::Return(
              folly::Expected<folly::Unit, MoQPublishError>(folly::unit)));
  EXPECT_CALL(*trackPublisher3, setTrackAlias(_))
      .WillRepeatedly(
          testing::Return(
              folly::Expected<folly::Unit, MoQPublishError>(folly::unit)));

  EXPECT_CALL(
      *clientSubscriberStatsCallback_,
      onSubscribeError(SubscribeErrorCode::UNAUTHORIZED));
  auto res = co_await clientSession_->subscribe(
      getSubscribe(kTestTrackName), trackPublisher1);
  co_await folly::coro::co_reschedule_on_current_executor;
  // This is true because initial is 4 in this test case and we grant credit
  // every 50%.
  auto expectedSubId = 3 * getRequestIDMultiplier();
  EXPECT_EQ(serverSession_->maxRequestID(), expectedSubId);

  // subscribe again but this time we get a DONE
  EXPECT_CALL(*trackPublisher2, publishDone(_))
      .WillOnce(testing::Return(folly::unit));
  EXPECT_CALL(*clientSubscriberStatsCallback_, onSubscribeSuccess());
  res = co_await clientSession_->subscribe(
      getSubscribe(kTestTrackName), trackPublisher2);
  co_await folly::coro::co_reschedule_on_current_executor;
  expectedSubId += getRequestIDMultiplier();
  EXPECT_EQ(serverSession_->maxRequestID(), expectedSubId);

  // subscribe three more times, last one should fail, the first two will get
  // publishDone via the session closure
  EXPECT_CALL(*trackPublisher3, publishDone(_))
      .WillOnce(testing::Return(folly::unit))
      .WillOnce(testing::Return(folly::unit));

  EXPECT_CALL(*clientSubscriberStatsCallback_, onSubscribeSuccess()).Times(2);
  auto sub = getSubscribe(kTestTrackName);
  res = co_await clientSession_->subscribe(sub, trackPublisher3);
  res = co_await clientSession_->subscribe(sub, trackPublisher3);
  EXPECT_CALL(
      *clientSubscriberStatsCallback_,
      onSubscribeError(SubscribeErrorCode::INTERNAL_ERROR));
  EXPECT_CALL(*clientSubscriberStatsCallback_, recordSubscribeLatency(_));
  res = co_await clientSession_->subscribe(sub, trackPublisher3);
  EXPECT_TRUE(res.hasError());
}
// Draft-18 mirror of MaxRequestID: each subscribe consumes a client-initiated
// bidi stream for the request, so the QUIC bidi stream limit gates how many
// concurrent subscribes the client can have outstanding. The (N+1)-th
// subscribe must fail with INTERNAL_ERROR when createBidiStream returns
// STREAM_CREATION_ERROR.
CO_TEST_P_X(Draft18Test, SubscribeOverBidiStreamLimit) {
  constexpr uint64_t kLimit = 2;
  clientWt_->setMaxLocalBidiStreams(kLimit);
  co_await setupMoQSession();

  EXPECT_CALL(*clientSubscriberStatsCallback_, onSubscribeSuccess())
      .Times(kLimit);
  expectSubscribe([](auto sub, auto) -> TaskSubscribeResult {
    co_return makeSubscribeOkResult(sub);
  });
  expectSubscribe([](auto sub, auto) -> TaskSubscribeResult {
    co_return makeSubscribeOkResult(sub);
  });

  auto trackPublisher =
      std::make_shared<testing::StrictMock<MockTrackConsumer>>();
  EXPECT_CALL(*trackPublisher, setTrackAlias(_))
      .WillRepeatedly(
          testing::Return(
              folly::Expected<folly::Unit, MoQPublishError>(folly::unit)));
  // The two open subscribes get publishDone when the session closes.
  EXPECT_CALL(*trackPublisher, publishDone(_))
      .WillRepeatedly(testing::Return(folly::unit));

  for (uint64_t i = 0; i < kLimit; ++i) {
    auto res = co_await clientSession_->subscribe(
        getSubscribe(kTestTrackName), trackPublisher);
    EXPECT_FALSE(res.hasError()) << "subscribe " << i << " should succeed";
  }

  // Limit reached. The next subscribe's createBidiStream fails synchronously
  // and the session surfaces it as INTERNAL_ERROR.
  EXPECT_CALL(
      *clientSubscriberStatsCallback_,
      onSubscribeError(SubscribeErrorCode::INTERNAL_ERROR));
  EXPECT_CALL(*clientSubscriberStatsCallback_, recordSubscribeLatency(_));
  auto blocked = co_await clientSession_->subscribe(
      getSubscribe(kTestTrackName), trackPublisher);
  EXPECT_TRUE(blocked.hasError());
  EXPECT_EQ(blocked.error().errorCode, SubscribeErrorCode::INTERNAL_ERROR);

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
CO_TEST_P_X(MoQSessionTest, SubscribeUpdate) {
  co_await setupMoQSession();
  std::shared_ptr<MockSubscriptionHandle> mockSubscriptionHandle = nullptr;
  std::shared_ptr<TrackConsumer> trackConsumer = nullptr;
  folly::coro::Baton subscribeUpdateProcessed;

  expectPublishDone();
  expectSubscribe(
      [&mockSubscriptionHandle, &trackConsumer, &subscribeUpdateProcessed](
          auto sub, auto pub) -> TaskSubscribeResult {
        trackConsumer = pub;
        mockSubscriptionHandle =
            makeSubscribeOkResult(sub, AbsoluteLocation{0, 0});

        // Set up mock expectations for subscribeUpdate for both versions
        expectSubscribeUpdate(mockSubscriptionHandle, subscribeUpdateProcessed);

        co_return mockSubscriptionHandle;
      });

  auto subscribeRequest = getSubscribe(kTestTrackName);
  auto res =
      co_await clientSession_->subscribe(subscribeRequest, subscribeCallback_);
  auto subscribeHandler = res.value();

  SubscribeUpdate subscribeUpdate{
      subscribeRequest.requestID,
      RequestID(0),
      LocationFilter::range({0, 0}, {10, 0}),
      kDefaultPriority + 1,
      true};

  // Set expectations for stats callbacks for all versions
  EXPECT_CALL(*clientSubscriberStatsCallback_, onRequestUpdate());
  EXPECT_CALL(*serverPublisherStatsCallback_, onRequestUpdate());

  co_await subscribeHandler->requestUpdate(subscribeUpdate);

  // Wait for subscribe update to be processed
  co_await subscribeUpdateProcessed;

  trackConsumer->publishDone(
      getTrackEndedPublishDone(subscribeRequest.requestID));
  co_await publishDone_;
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
CO_TEST_P_X(MoQSessionTest, SubscribeForwardingFalse) {
  co_await setupMoQSession();
  expectSubscribe([](auto sub, auto pub) -> TaskSubscribeResult {
    auto pubResult1 = pub->datagram(
        ObjectHeader(0, 0, 1, 0, 11), folly::IOBuf::copyBuffer("hello world"));
    EXPECT_TRUE(pubResult1.hasError());
    auto pubResult2 = pub->objectStream(ObjectHeader(0, 0, 1, 0, 11), nullptr);
    EXPECT_TRUE(pubResult2.hasError());
    auto pubResult3 = pub->beginSubgroup(0, 0, 0);
    EXPECT_TRUE(pubResult3.hasError());
    pub->publishDone(getTrackEndedPublishDone(sub.requestID));
    co_return makeSubscribeOkResult(sub, AbsoluteLocation{0, 0});
  });
  expectPublishDone();
  auto subscribeRequest = getSubscribe(kTestTrackName);
  subscribeRequest.forward = false;
  auto res =
      co_await clientSession_->subscribe(subscribeRequest, subscribeCallback_);
  EXPECT_FALSE(res.hasError());
  co_await publishDone_;
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
CO_TEST_P_X(MoQSessionTest, SubscribeUpdateForwardingFalse) {
  co_await setupMoQSession();
  std::shared_ptr<SubgroupConsumer> subgroupConsumer = nullptr;
  std::shared_ptr<TrackConsumer> trackConsumer = nullptr;
  std::shared_ptr<MockSubscriptionHandle> mockSubscriptionHandle = nullptr;
  folly::coro::Baton subscribeUpdateProcessed;

  // The largest location set in subscribeOk is echoed in the response to
  // SubscribeUpdate.
  const std::optional<AbsoluteLocation> expectedLargest =
      AbsoluteLocation{100, 200};

  expectPublishDone();
  expectSubscribe(
      [&subgroupConsumer,
       &trackConsumer,
       &mockSubscriptionHandle,
       &subscribeUpdateProcessed,
       &expectedLargest,
       this](auto sub, auto pub) -> TaskSubscribeResult {
        trackConsumer = pub;
        EXPECT_CALL(
            *serverPublisherStatsCallback_, onSubscriptionStreamOpened());
        EXPECT_CALL(
            *clientSubscriberStatsCallback_, onSubscriptionStreamOpened());
        auto pubResult = pub->beginSubgroup(0, 0, 0);
        EXPECT_FALSE(pubResult.hasError());
        subgroupConsumer = pubResult.value();
        auto objectResult =
            subgroupConsumer->object(0, moxygen::test::makeBuf(10));
        EXPECT_FALSE(objectResult.hasError());

        mockSubscriptionHandle = makeSubscribeOkResult(sub, expectedLargest);

        // Set up mock expectations for subscribeUpdate; it is
        // request-response and returns the mock result.
        expectSubscribeUpdate(mockSubscriptionHandle, subscribeUpdateProcessed);

        co_return mockSubscriptionHandle;
      });

  auto mockSubgroupConsumer =
      std::make_shared<testing::StrictMock<MockSubgroupConsumer>>();
  folly::coro::Baton subgroupCreated;
  EXPECT_CALL(*subscribeCallback_, beginSubgroup(0, 0, 0, _))
      .WillOnce([&](auto, auto, auto, auto) {
        subgroupCreated.post();
        return mockSubgroupConsumer;
      });
  EXPECT_CALL(*mockSubgroupConsumer, object(0, _, _, _))
      .WillOnce(testing::Return(folly::unit));
  EXPECT_CALL(*mockSubgroupConsumer, reset(_));
  auto subscribeRequest = getSubscribe(kTestTrackName);
  auto res =
      co_await clientSession_->subscribe(subscribeRequest, subscribeCallback_);
  auto subscribeHandler = res.value();

  co_await subgroupCreated;

  SubscribeUpdate subscribeUpdate{
      subscribeRequest.requestID,
      RequestID(0),
      LocationFilter::range({0, 0}, {10, 0}),
      kDefaultPriority,
      false};

  // Set expectations for stats callbacks for all versions
  EXPECT_CALL(*clientSubscriberStatsCallback_, onRequestUpdate());
  EXPECT_CALL(*serverPublisherStatsCallback_, onRequestUpdate());

  auto updateResult = co_await subscribeHandler->requestUpdate(subscribeUpdate);
  EXPECT_TRUE(updateResult.hasValue());

  // Verify that the response contains the LARGEST_OBJECT parameter
  const auto& response = updateResult.value();
  EXPECT_EQ(response.requestSpecificParams.size(), 1)
      << "Response should contain LARGEST_OBJECT parameter";
  EXPECT_EQ(
      response.requestSpecificParams.at(0).key,
      folly::to_underlying(TrackRequestParamKey::LARGEST_OBJECT));
  // The LARGEST_OBJECT should match what was set in the SubscribeOk
  EXPECT_EQ(
      response.requestSpecificParams.at(0).largestObject->group,
      expectedLargest->group);
  EXPECT_EQ(
      response.requestSpecificParams.at(0).largestObject->object,
      expectedLargest->object);

  // Wait for subscribe update to be processed on the server side
  co_await subscribeUpdateProcessed;

  EXPECT_CALL(*serverPublisherStatsCallback_, onSubscriptionStreamClosed());
  EXPECT_CALL(*clientSubscriberStatsCallback_, onSubscriptionStreamClosed());
  auto pubResult = subgroupConsumer->object(1, moxygen::test::makeBuf(10));
  EXPECT_TRUE(pubResult.hasError());

  trackConsumer->publishDone(
      getTrackEndedPublishDone(subscribeRequest.requestID));
  co_await publishDone_;
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
CO_TEST_P_X(MoQSessionTest, PublishDoneStreamCount) {
  co_await setupMoQSession();
  expectSubscribe([this](auto sub, auto pub) -> TaskSubscribeResult {
    eventBase_.add([this, pub, sub] {
      EXPECT_CALL(*serverPublisherStatsCallback_, onSubscriptionStreamOpened())
          .Times(2);
      EXPECT_CALL(*clientSubscriberStatsCallback_, onSubscriptionStreamOpened())
          .Times(2);
      EXPECT_CALL(*serverPublisherStatsCallback_, onSubscriptionStreamClosed())
          .Times(2);
      EXPECT_CALL(*clientSubscriberStatsCallback_, onSubscriptionStreamClosed())
          .Times(2);
      pub->objectStream(
          ObjectHeader(0, 0, 0, 0, 10), moxygen::test::makeBuf(10));
      auto sgp = pub->beginSubgroup(0, 1, 0).value();
      sgp->object(1, moxygen::test::makeBuf(10));
      sgp->object(2, moxygen::test::makeBuf(10), noExtensions(), true);
      pub->publishDone(getTrackEndedPublishDone(sub.requestID));
    });
    co_return makeSubscribeOkResult(sub);
  });
  auto sg1 = std::make_shared<testing::StrictMock<MockSubgroupConsumer>>();
  auto sg2 = std::make_shared<testing::StrictMock<MockSubgroupConsumer>>();
  EXPECT_CALL(*subscribeCallback_, beginSubgroup(0, 0, 0, _))
      .WillOnce(testing::Return(sg1));
  EXPECT_CALL(*subscribeCallback_, beginSubgroup(0, 1, 0, _))
      .WillOnce(testing::Return(sg2));
  EXPECT_CALL(*sg1, object(0, _, _, true))
      .WillOnce(testing::Return(folly::unit));
  EXPECT_CALL(*sg2, object(1, _, _, false))
      .WillOnce(testing::Return(folly::unit));
  EXPECT_CALL(*sg2, object(2, _, _, true))
      .WillOnce(testing::Return(folly::unit));
  expectPublishDone();
  auto res = co_await clientSession_->subscribe(
      getSubscribe(kTestTrackName), subscribeCallback_);
  co_await publishDone_;
  auto responseStream = serverWt_->writeHandles.at(0);
  EXPECT_EQ(
      responseStream->open(),
      getDraftMajorVersion(getServerSelectedVersion()) < 18);
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
// A PUBLISH_DONE still waiting for its streams when the session closes keeps
// its status: the publisher ended the track before the close.
CO_TEST_P_X(MoQSessionTest, PublishDoneWaitingForStreamsKeepsItsStatusOnClose) {
  co_await setupMoQSession();
  std::shared_ptr<TrackConsumer> pub;
  RequestID subRequestID{0};
  expectSubscribe([&](auto sub, auto p) -> TaskSubscribeResult {
    pub = p;
    subRequestID = sub.requestID;
    co_return makeSubscribeOkResult(sub);
  });
  auto res = co_await clientSession_->subscribe(
      getSubscribe(kTestTrackName), subscribeCallback_);
  EXPECT_FALSE(res.hasError());
  if (!pub) {
    ADD_FAILURE() << "the subscribe never reached the server";
    co_return;
  }

  // The subgroup's stream never reaches the client.
  serverWt_->setDeferNewStreamData(true);
  auto sgp = pub->beginSubgroup(0, 0, 0);
  EXPECT_TRUE(sgp.hasValue());
  EXPECT_TRUE(sgp.value()->object(0, moxygen::test::makeBuf(10)).hasValue());
  EXPECT_CALL(*serverPublisherStatsCallback_, onPublishDone(_));
  EXPECT_CALL(*serverPublisherStatsCallback_, onSubscriptionEnd());
  EXPECT_CALL(*clientSubscriberStatsCallback_, onPublishDone(_));
  EXPECT_CALL(*clientSubscriberStatsCallback_, onSubscriptionEnd());
  EXPECT_CALL(*subscribeCallback_, publishDone(_))
      .WillOnce([&](const PublishDone& done) {
        EXPECT_EQ(done.statusCode, PublishDoneStatusCode::TRACK_ENDED);
        publishDone_.post();
        return folly::unit;
      });
  EXPECT_TRUE(
      pub->publishDone(getTrackEndedPublishDone(subRequestID)).hasValue());
  co_await rescheduleN(2);
  EXPECT_FALSE(publishDone_.ready());

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
  co_await publishDone_;
}
// So does one whose Stream Count is the largest 64-bit value: from draft 17 on
// the varint carries all 64 bits, so a peer can send it.
CO_TEST_P_X(
    MoQSessionTest,
    PublishDoneWithTheLargestStreamCountKeepsItsStatusOnClose) {
  co_await setupMoQSession();
  std::shared_ptr<TrackConsumer> pub;
  RequestID subRequestID{0};
  expectSubscribe([&](auto sub, auto p) -> TaskSubscribeResult {
    pub = p;
    subRequestID = sub.requestID;
    co_return makeSubscribeOkResult(sub);
  });
  auto res = co_await clientSession_->subscribe(
      getSubscribe(kTestTrackName), subscribeCallback_);
  EXPECT_FALSE(res.hasError());
  if (!pub) {
    ADD_FAILURE() << "the subscribe never reached the server";
    co_return;
  }

  EXPECT_CALL(*clientSubscriberStatsCallback_, onPublishDone(_));
  EXPECT_CALL(*clientSubscriberStatsCallback_, onSubscriptionEnd());
  EXPECT_CALL(*subscribeCallback_, publishDone(_))
      .WillOnce([&](const PublishDone& done) {
        EXPECT_EQ(done.statusCode, PublishDoneStatusCode::TRACK_ENDED);
        publishDone_.post();
        return folly::unit;
      });
  static_cast<MoQControlCodec::ControlCallback&>(*clientSession_)
      .onPublishDone(
          PublishDone{
              subRequestID,
              PublishDoneStatusCode::TRACK_ENDED,
              std::numeric_limits<uint64_t>::max(),
              "track ended"});
  co_await rescheduleN(2);
  EXPECT_FALSE(publishDone_.ready());

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
  co_await publishDone_;
}
CO_TEST_P_X(MoQSessionTest, PublishDoneFromSubscribe) {
  co_await setupMoQSession();
  expectSubscribe([](auto sub, auto pub) -> TaskSubscribeResult {
    pub->publishDone(getTrackEndedPublishDone(sub.requestID));
    co_return makeSubscribeOkResult(sub);
  });
  expectPublishDone();
  auto res = co_await clientSession_->subscribe(
      getSubscribe(kTestTrackName), subscribeCallback_);
  co_await publishDone_;
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
CO_TEST_P_X(MoQSessionTest, PublishDoneAPIErrors) {
  co_await setupMoQSession();
  expectSubscribe([](auto sub, auto pub) -> TaskSubscribeResult {
    pub->publishDone(getTrackEndedPublishDone(sub.requestID));
    // All these APIs fail after PUBLISH_DONE
    EXPECT_EQ(
        pub->beginSubgroup(1, 1, 1).error().code, MoQPublishError::API_ERROR);
    EXPECT_EQ(
        pub->awaitStreamCredit().error().code, MoQPublishError::API_ERROR);
    EXPECT_EQ(
        pub->datagram(ObjectHeader(2, 2, 2, 2, 10), moxygen::test::makeBuf(10))
            .error()
            .code,
        MoQPublishError::API_ERROR);
    EXPECT_EQ(
        pub->publishDone(getTrackEndedPublishDone(sub.requestID)).error().code,
        MoQPublishError::API_ERROR);
    co_return makeSubscribeOkResult(sub);
  });

  expectPublishDone();
  auto res = co_await clientSession_->subscribe(
      getSubscribe(kTestTrackName), subscribeCallback_);
  co_await publishDone_;
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
CO_TEST_P_X(MoQSessionTest, SubscribeWithParams) {
  co_await setupMoQSession();

  expectSubscribe([](auto sub, auto pub) -> TaskSubscribeResult {
    EXPECT_EQ(sub.params.size(), 1);
    EXPECT_EQ(
        sub.params.at(0).key,
        folly::to_underlying(TrackRequestParamKey::AUTHORIZATION_TOKEN));
    EXPECT_EQ(sub.params.at(0).asAuthToken.tokenValue, "auth_token_value");

    pub->publishDone(getTrackEndedPublishDone(sub.requestID));
    co_return makeSubscribeOkResult(sub);
  });

  expectPublishDone();

  SubscribeRequest subscribeRequest = getSubscribe(kTestTrackName);
  subscribeRequest.params.insertParam(Parameter(
      folly::to_underlying(TrackRequestParamKey::DELIVERY_TIMEOUT), 5000));
  subscribeRequest.params.insertParam(
      getAuthParam(getServerSelectedVersion(), "auth_token_value"));

  auto res =
      co_await clientSession_->subscribe(subscribeRequest, subscribeCallback_);
  EXPECT_FALSE(res.hasError());
  co_await publishDone_;
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
CO_TEST_P_X(MoQSessionTest, Unsubscribe) {
  co_await setupMoQSession();
  std::shared_ptr<SubgroupConsumer> subgroupConsumer = nullptr;
  std::shared_ptr<TrackConsumer> trackConsumer = nullptr;
  std::shared_ptr<MockSubscriptionHandle> mockSubscriptionHandle = nullptr;
  expectSubscribe(
      [this, &subgroupConsumer, &trackConsumer, &mockSubscriptionHandle](
          auto sub, auto pub) -> TaskSubscribeResult {
        trackConsumer = pub;
        EXPECT_CALL(
            *serverPublisherStatsCallback_, onSubscriptionStreamOpened());
        EXPECT_CALL(
            *clientSubscriberStatsCallback_, onSubscriptionStreamOpened());
        auto pubResult = pub->beginSubgroup(0, 0, 0);
        EXPECT_FALSE(pubResult.hasError());
        subgroupConsumer = pubResult.value();
        subgroupConsumer->object(
            0, moxygen::test::makeBuf(10), Extensions(), false);
        mockSubscriptionHandle =
            makeSubscribeOkResult(sub, AbsoluteLocation{0, 0});
        co_return mockSubscriptionHandle;
      });
  auto subscribeRequest = getSubscribe(kTestTrackName);
  EXPECT_CALL(*clientSubscriberStatsCallback_, onSubscribeSuccess());
  folly::coro::Baton subgroupCreated;
  auto sg = std::make_shared<testing::StrictMock<MockSubgroupConsumer>>();
  EXPECT_CALL(*subscribeCallback_, beginSubgroup(0, 0, 0, _))
      .WillOnce(testing::Invoke([&]() {
        subgroupCreated.post();
        return sg;
      }));
  EXPECT_CALL(*sg, object(_, _, _, _))
      .WillRepeatedly(testing::Return(folly::unit));
  // Unsubscribe cancels the subscription; its still-open subgroup is owed a
  // terminal reset().
  EXPECT_CALL(*sg, reset(_));
  auto res =
      co_await clientSession_->subscribe(subscribeRequest, subscribeCallback_);
  co_await subgroupCreated;
  auto subscribeHandler = res.value();
  folly::coro::Baton unsubscribeInvoked;
  EXPECT_CALL(*clientSubscriberStatsCallback_, onUnsubscribe());
  EXPECT_CALL(*serverPublisherStatsCallback_, onUnsubscribe());
  EXPECT_CALL(*mockSubscriptionHandle, unsubscribe)
      .WillOnce(testing::Invoke([&]() { unsubscribeInvoked.post(); }));
  EXPECT_CALL(*serverPublisherStatsCallback_, onSubscriptionStreamClosed());
  EXPECT_CALL(*clientSubscriberStatsCallback_, onSubscriptionStreamClosed());
  subscribeHandler->unsubscribe();
  co_await unsubscribeInvoked;
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(MoQSessionTest, UnsubscribeDeliversErrorCode) {
  co_await setupMoQSession();
  std::shared_ptr<MockSubscriptionHandle> serverHandle;
  expectSubscribe([&serverHandle](auto sub, auto) -> TaskSubscribeResult {
    serverHandle = makeSubscribeOkResult(sub, AbsoluteLocation{0, 0});
    co_return serverHandle;
  });
  auto res = co_await clientSession_->subscribe(
      getSubscribe(kTestTrackName), subscribeCallback_);
  CO_ASSERT_TRUE(res.hasValue());

  // The draft 16 UNSUBSCRIBE frame does not carry a code.
  auto expected = getDraftMajorVersion(getServerSelectedVersion()) >= 18
      ? ResetStreamErrorCode::EXCESSIVE_LOAD
      : ResetStreamErrorCode::CANCELLED;
  folly::coro::Baton unsubscribed;
  EXPECT_CALL(*serverHandle, unsubscribe(expected)).WillOnce([&unsubscribed] {
    unsubscribed.post();
  });
  res.value()->unsubscribe(ResetStreamErrorCode::EXCESSIVE_LOAD);
  co_await unsubscribed;
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(MoQSessionTest, UnsubscribeSendsSessionCodeAsInternalError) {
  co_await setupMoQSession();
  std::shared_ptr<MockSubscriptionHandle> serverHandle;
  expectSubscribe([&serverHandle](auto sub, auto) -> TaskSubscribeResult {
    serverHandle = makeSubscribeOkResult(sub, AbsoluteLocation{0, 0});
    co_return serverHandle;
  });
  auto res = co_await clientSession_->subscribe(
      getSubscribe(kTestTrackName), subscribeCallback_);
  CO_ASSERT_TRUE(res.hasValue());

  // The draft 16 UNSUBSCRIBE frame does not carry a code.
  auto expected = getDraftMajorVersion(getServerSelectedVersion()) >= 18
      ? ResetStreamErrorCode::INTERNAL_ERROR
      : ResetStreamErrorCode::CANCELLED;
  folly::coro::Baton unsubscribed;
  EXPECT_CALL(*serverHandle, unsubscribe(expected)).WillOnce([&unsubscribed] {
    unsubscribed.post();
  });
  res.value()->unsubscribe(ResetStreamErrorCode::SESSION_CLOSED);
  co_await unsubscribed;
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(MoQSessionTest, SessionCloseUnsubscribesWithSessionClosed) {
  co_await setupMoQSession();
  std::shared_ptr<MockSubscriptionHandle> serverHandle;
  expectSubscribe([&serverHandle](auto sub, auto) -> TaskSubscribeResult {
    serverHandle = makeSubscribeOkResult(sub, AbsoluteLocation{0, 0});
    co_return serverHandle;
  });
  auto res = co_await clientSession_->subscribe(
      getSubscribe(kTestTrackName), subscribeCallback_);
  CO_ASSERT_TRUE(res.hasValue());

  EXPECT_CALL(*serverHandle, unsubscribe(ResetStreamErrorCode::SESSION_CLOSED));
  EXPECT_CALL(*subscribeCallback_, publishDone(_))
      .WillOnce(testing::Return(folly::unit));
  serverSession_->close(SessionCloseErrorCode::NO_ERROR);
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
  co_await rescheduleN(4);
}
CO_TEST_P_X(MoQSessionTest, SubscribeException) {
  co_await setupMoQSession();
  std::shared_ptr<SubgroupConsumer> subgroupConsumer = nullptr;
  std::shared_ptr<TrackConsumer> trackConsumer = nullptr;
  std::shared_ptr<MockSubscriptionHandle> mockSubscriptionHandle = nullptr;
  EXPECT_CALL(
      *getPublisher(MoQControlCodec::Direction::SERVER), subscribe(_, _))
      .WillOnce(
          testing::Invoke(
              [&](SubscribeRequest /* sub */,
                  std::shared_ptr<TrackConsumer> /* pub */)
                  -> TaskSubscribeResult {
                co_yield folly::coro::co_error(
                    folly::exception_wrapper(
                        std::runtime_error("Unsubscribe unsuccessful")));
              }));
  auto subscribeRequest = getSubscribe(kTestTrackName);
  auto res =
      co_await clientSession_->subscribe(subscribeRequest, subscribeCallback_);
  EXPECT_TRUE(res.hasError());
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
CO_TEST_P_X(MoQSessionTest, SubscribeDuringDrain) {
  co_await setupMoQSession();

  // Make a FETCH request so that we don't immediately close when drain()
  // is called.
  expectFetch([](Fetch fetch, auto fetchPub) -> TaskFetchResult {
    auto standalone = std::get_if<StandaloneFetch>(&fetch.args);
    EXPECT_NE(standalone, nullptr);
    EXPECT_EQ(fetch.fullTrackName, kTestTrackName);
    fetchPub->object(
        standalone->start.group,
        /*subgroupID=*/0,
        standalone->start.object,
        moxygen::test::makeBuf(100),
        noExtensions(),
        /*finFetch=*/true);
    co_return makeFetchOkResult(fetch, AbsoluteLocation{100, 100});
  });

  EXPECT_CALL(
      *fetchCallback_, object(0, 0, 0, HasChainDataLengthOf(100), _, true, _))
      .WillOnce(testing::Return(folly::unit));
  auto res =
      co_await clientSession_->fetch(getFetch({0, 0}, {0, 1}), fetchCallback_);
  EXPECT_FALSE(res.hasError());

  clientSession_->drain();

  // Attempting to subscribe during the drain should return an error
  auto subscribeRequest = getSubscribe(kTestTrackName);
  auto subscribeRes =
      co_await clientSession_->subscribe(subscribeRequest, subscribeCallback_);
  EXPECT_TRUE(subscribeRes.hasError());
  EXPECT_EQ(subscribeRes.error().errorCode, SubscribeErrorCode::INTERNAL_ERROR);
}
CO_TEST_P_X(MoQSessionTest, SubscribeOKAfterSubgroup) {
  co_await setupMoQSession();

  std::shared_ptr<SubgroupConsumer> subgroupConsumer = nullptr;
  std::shared_ptr<TrackConsumer> trackConsumer = nullptr;
  std::shared_ptr<MockSubscriptionHandle> mockSubscriptionHandle = nullptr;

  expectSubscribe(
      [&trackConsumer, &mockSubscriptionHandle, this](
          const auto& sub, auto pub) -> TaskSubscribeResult {
        trackConsumer = pub;
        EXPECT_CALL(
            *serverPublisherStatsCallback_, onSubscriptionStreamOpened());
        EXPECT_CALL(
            *clientSubscriberStatsCallback_, onSubscriptionStreamOpened());
        EXPECT_CALL(
            *serverPublisherStatsCallback_, onSubscriptionStreamClosed());
        EXPECT_CALL(
            *clientSubscriberStatsCallback_, onSubscriptionStreamClosed());
        pub->setTrackAlias(TrackAlias(nextAlias_.value++));
        auto pubResult = pub->objectStream(
            ObjectHeader(0, 0, 0, 0, 10), moxygen::test::makeBuf(10));
        EXPECT_FALSE(pubResult.hasError());
        mockSubscriptionHandle =
            makeSubscribeOkResult(sub, AbsoluteLocation{0, 0});
        return folly::coro::co_invoke(
            [mockSubscriptionHandle]() -> TaskSubscribeResult {
              co_await folly::coro::co_reschedule_on_current_executor;
              co_return mockSubscriptionHandle;
            });
      });

  auto subscribeRequest = getSubscribe(kTestTrackName);
  auto sg = std::make_shared<testing::StrictMock<MockSubgroupConsumer>>();
  folly::coro::Baton objectDelivered;

  // Expect object to be delivered after SUBSCRIBE_OK arrives
  EXPECT_CALL(*subscribeCallback_, beginSubgroup(0, 0, 0, _))
      .WillOnce(testing::Return(sg));
  EXPECT_CALL(*sg, object(0, _, _, true))
      .WillOnce(testing::Invoke([&objectDelivered]() {
        objectDelivered.post();
        return folly::unit;
      }));

  auto res =
      co_await clientSession_->subscribe(subscribeRequest, subscribeCallback_);
  EXPECT_FALSE(res.hasError());
  co_await objectDelivered;
  expectPublishDone();
  trackConsumer->publishDone(
      getTrackEndedPublishDone(subscribeRequest.requestID));
  co_await publishDone_;
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
CO_TEST_P_X(
    MoQSessionTest,
    SubscribeOKArrivesAfterSubgroupTimeout_SubscribeSucceeds) {
  co_await setupMoQSession();
  MoQSettings moqSettings;
  moqSettings.unknownAliasTimeout = std::chrono::milliseconds(500);
  moqSettings.publishDoneStreamCountTimeout = std::chrono::milliseconds(500);
  clientSession_->setMoqSettings(moqSettings);
  std::shared_ptr<TrackConsumer> trackConsumer;
  std::shared_ptr<SubgroupConsumer> subgroupPublisher;
  std::shared_ptr<MockSubscriptionHandle> mockSubscriptionHandle;

  // The app should NOT get onSubgroup or object
  auto sg = std::make_shared<testing::StrictMock<MockSubgroupConsumer>>();
  EXPECT_CALL(*subscribeCallback_, beginSubgroup(_, _, _, _)).Times(0);
  EXPECT_CALL(*sg, object(_, _, _, _)).Times(0);

  // Simulate server subscribe handler that delays returning SubscribeOk
  expectSubscribe(
      [this, &trackConsumer, &subgroupPublisher, &mockSubscriptionHandle](
          auto sub, auto pub) -> TaskSubscribeResult {
        trackConsumer = pub;
        mockSubscriptionHandle =
            makeSubscribeOkResult(sub, AbsoluteLocation{0, 0});

        // Open subgroup and begin object, but do not return SubscribeOk yet
        eventBase_.add([&subgroupPublisher, pub] {
          // Begin subgroup and begin object with partial payload
          auto sgp = pub->beginSubgroup(0, 0, 0).value();
          subgroupPublisher = sgp;
          // Begin object with length 10, send 5 bytes
          auto beginRes = sgp->beginObject(0, 10, moxygen::test::makeBuf(5));
          EXPECT_TRUE(beginRes.hasValue());
        });

        // Wait longer than the unknown alias timeout
        co_await folly::coro::sleep(std::chrono::seconds(1));

        // Now return SubscribeOk (arrives after timeout)
        co_return mockSubscriptionHandle;
      });

  // Start the subscribe and await it (should succeed, but subgroup timed out)
  auto subscribeRequest = getSubscribe(kTestTrackName);
  auto res =
      co_await clientSession_->subscribe(subscribeRequest, subscribeCallback_);

  // The result should be a success (subscribe still succeeds)
  EXPECT_TRUE(res.hasValue());

  // Now attempt to publish the rest of the object; should return error
  // (subgroupPublisher should be valid, but the stream should be reset/stopped)
  EXPECT_TRUE(subgroupPublisher != nullptr);
  auto payloadRes =
      subgroupPublisher->objectPayload(moxygen::test::makeBuf(5), true);
  EXPECT_TRUE(payloadRes.hasError());
  EXPECT_EQ(payloadRes.error().code, MoQPublishError::CANCELLED);

  // The app should not get onSubgroup or object (enforced by StrictMock above)
  expectPublishDone();
  trackConsumer->publishDone(
      getTrackEndedPublishDone(subscribeRequest.requestID));
  co_await publishDone_;

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
CO_TEST_P_X(MoQSessionTest, SubscribeOKArrivesOneByteAtATime) {
  co_await setupMoQSession();

  std::shared_ptr<SubgroupConsumer> subgroupConsumer = nullptr;
  std::shared_ptr<TrackConsumer> trackConsumer = nullptr;
  std::shared_ptr<MockSubscriptionHandle> mockSubscriptionHandle = nullptr;

  expectSubscribe(
      [&trackConsumer, this](auto sub, auto pub) -> TaskSubscribeResult {
        trackConsumer = pub;
        EXPECT_CALL(
            *serverPublisherStatsCallback_, onSubscriptionStreamOpened());
        EXPECT_CALL(
            *clientSubscriberStatsCallback_, onSubscriptionStreamOpened());
        EXPECT_CALL(
            *serverPublisherStatsCallback_, onSubscriptionStreamClosed());
        EXPECT_CALL(
            *clientSubscriberStatsCallback_, onSubscriptionStreamClosed());
        auto sgp = pub->beginSubgroup(0, 0, 0).value();
        co_await folly::coro::co_reschedule_on_current_executor;

        serverWt_->writeHandles[serverObjectStreamId()]->setImmediateDelivery(
            false);
        sgp->object(0, moxygen::test::makeBuf(10), noExtensions(), true);
        for (auto i = 0; i < 3; i++) {
          serverWt_->writeHandles[serverObjectStreamId()]->deliverInflightData(
              1);
          co_await folly::coro::co_reschedule_on_current_executor;
        }
        serverWt_->writeHandles[serverObjectStreamId()]->setImmediateDelivery(
            true);
        serverWt_->writeHandles[serverObjectStreamId()]->deliverInflightData();
        co_return makeSubscribeOkResult(sub, AbsoluteLocation{0, 0});
      });

  auto subscribeRequest = getSubscribe(kTestTrackName);
  auto sg = std::make_shared<testing::StrictMock<MockSubgroupConsumer>>();
  EXPECT_CALL(*subscribeCallback_, beginSubgroup(0, 0, 0, _))
      .WillOnce(testing::Return(sg));
  EXPECT_CALL(*sg, object(_, _, _, _))
      .WillRepeatedly(testing::Return(folly::unit));

  auto res =
      co_await clientSession_->subscribe(subscribeRequest, subscribeCallback_);
  EXPECT_FALSE(res.hasError());

  expectPublishDone();
  trackConsumer->publishDone(
      getTrackEndedPublishDone(subscribeRequest.requestID));
  co_await publishDone_;
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
CO_TEST_P_X(MoQSessionTest, SubscribeOKNeverArrives) {
  co_await setupMoQSession();

  std::shared_ptr<SubgroupConsumer> subgroupConsumer = nullptr;
  std::shared_ptr<TrackConsumer> trackConsumer = nullptr;

  expectSubscribe(
      [&trackConsumer, this](
          const auto& sub, const auto& pub) -> TaskSubscribeResult {
        trackConsumer = pub;
        EXPECT_CALL(
            *serverPublisherStatsCallback_, onSubscriptionStreamOpened());
        EXPECT_CALL(
            *clientSubscriberStatsCallback_, onSubscriptionStreamOpened())
            .Times(0);
        EXPECT_CALL(
            *clientSubscriberStatsCallback_, onSubscriptionStreamClosed())
            .Times(0);
        auto sgp = pub->beginSubgroup(0, 0, 0).value();
        sgp->object(0, moxygen::test::makeBuf(10));
        return folly::coro::co_invoke([]() -> TaskSubscribeResult {
          co_await folly::coro::co_reschedule_on_current_executor;
          co_return folly::makeUnexpected(
              SubscribeError{
                  RequestID(0),
                  SubscribeErrorCode::INTERNAL_ERROR,
                  "Subscribe OK never arrived"});
        });
      },
      MoQControlCodec::Direction::SERVER,
      SubscribeErrorCode::INTERNAL_ERROR);

  auto subscribeRequest = getSubscribe(kTestTrackName);

  auto res =
      co_await clientSession_->subscribe(subscribeRequest, subscribeCallback_);
  EXPECT_TRUE(res.hasError());
  // Verify the object stream the failed subscribe opened was torn down
  auto objectStreamId = serverObjectStreamId();
  auto waits = 0;
  while (!serverWt_->writeHandles[objectStreamId]->getWriteErr().has_value() &&
         waits++ < 6) {
    co_await folly::coro::sleep(std::chrono::seconds(1));
  }
  EXPECT_TRUE(
      serverWt_->writeHandles[objectStreamId]->getWriteErr().has_value());
  EXPECT_EQ(*serverWt_->writeHandles[objectStreamId]->getWriteErr(), 0);

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
CO_TEST_P_X(MoQSessionTest, SubscriberCancelsBeforeSubscribeOK) {
  co_await setupMoQSession();

  std::shared_ptr<SubgroupConsumer> subgroupConsumer = nullptr;
  std::shared_ptr<TrackConsumer> trackConsumer = nullptr;
  std::shared_ptr<MockSubscriptionHandle> mockSubscriptionHandle = nullptr;
  folly::coro::Baton streamBaton;
  expectSubscribe(
      [&trackConsumer, &mockSubscriptionHandle, &streamBaton, this](
          const auto& sub, auto pub) -> TaskSubscribeResult {
        trackConsumer = pub;
        EXPECT_CALL(
            *serverPublisherStatsCallback_, onSubscriptionStreamOpened());
        EXPECT_CALL(
            *clientSubscriberStatsCallback_, onSubscriptionStreamClosed())
            .Times(0);
        auto sgp = pub->beginSubgroup(0, 0, 0).value();
        sgp->object(0, moxygen::test::makeBuf(10));
        streamBaton.post();
        mockSubscriptionHandle =
            makeSubscribeOkResult(sub, AbsoluteLocation{0, 0});
        return folly::coro::co_invoke(
            [mockSubscriptionHandle]() -> TaskSubscribeResult {
              co_await folly::coro::co_reschedule_on_current_executor;
              co_return mockSubscriptionHandle;
            });
      },
      MoQControlCodec::Direction::SERVER,
      /*error=*/std::nullopt,
      // The publisher never replies if the unsubscribe beats its handler.
      /*expectResultStat=*/false);

  auto subscribeRequest = getSubscribe(kTestTrackName);
  auto sg = std::make_shared<testing::StrictMock<MockSubgroupConsumer>>();
  EXPECT_CALL(*subscribeCallback_, beginSubgroup(0, 0, 0, _)).Times(0);
  folly::CancellationSource cancelSource;
  auto subscribeFut =
      folly::coro::co_withExecutor(
          &eventBase_,
          folly::coro::co_withCancellation(
              cancelSource.getToken(),
              clientSession_->subscribe(subscribeRequest, subscribeCallback_)))
          .start()
          .via(&eventBase_);
  // On draft 18 an earlier cancel reaches the publisher before its handler.
  co_await streamBaton;
  cancelSource.requestCancellation();
  EXPECT_THROW(co_await std::move(subscribeFut), folly::OperationCancelled);
  // The object stream ends with the subscriber's STOP_SENDING or the
  // publisher's reset, whichever comes first.
  auto objectStreamId = serverObjectStreamId();
  auto waits = 0;
  while (!clientSession_->isClosed() &&
         !serverWt_->writeHandles[objectStreamId]->getWriteErr().has_value() &&
         waits++ < 6) {
    co_await folly::coro::sleep(std::chrono::milliseconds(250));
  }
  // A SUBSCRIBE_OK sent before the cancel arrived must not close the session.
  // Closing would also free the stream handles checked below.
  EXPECT_FALSE(clientSession_->isClosed());
  if (clientSession_->isClosed()) {
    co_return;
  }
  EXPECT_TRUE(
      serverWt_->writeHandles[objectStreamId]->getWriteErr().has_value());
  if (auto code = serverWt_->writeHandles[objectStreamId]->stopSendingErr_) {
    EXPECT_EQ(*code, 0);
  }

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
CO_TEST_P_X(MoQSessionTest, UnsubscribeWithinPublishDone) {
  co_await setupMoQSession();
  std::shared_ptr<MockSubscriptionHandle> mockSubscriptionHandle = nullptr;
  std::shared_ptr<TrackConsumer> trackConsumer = nullptr;
  expectSubscribe(
      [&mockSubscriptionHandle, &trackConsumer](
          auto sub, auto pub) -> TaskSubscribeResult {
        mockSubscriptionHandle =
            makeSubscribeOkResult(sub, AbsoluteLocation{0, 0});
        trackConsumer = pub;
        co_return mockSubscriptionHandle;
      });

  auto subscribeRequest = getSubscribe(kTestTrackName);
  auto res =
      co_await clientSession_->subscribe(subscribeRequest, subscribeCallback_);
  auto subscribeHandler = res.value();

  EXPECT_CALL(*clientSubscriberStatsCallback_, onUnsubscribe());
  EXPECT_CALL(
      *clientSubscriberStatsCallback_,
      onPublishDone(PublishDoneStatusCode::TRACK_ENDED));
  EXPECT_CALL(*clientSubscriberStatsCallback_, onSubscriptionEnd());

  EXPECT_CALL(*subscribeCallback_, publishDone(_))
      .WillOnce(testing::Invoke([&](const auto&) {
        publishDone_.post();
        subscribeHandler->unsubscribe();
        return folly::unit;
      }));

  trackConsumer->publishDone(
      getTrackEndedPublishDone(subscribeRequest.requestID));
  co_await publishDone_;
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
CO_TEST_P_X(MoQSessionTest, PublishDoneIgnoredAfterClose) {
  co_await setupMoQSession();

  // Set up a subscription
  RequestID reqID;
  std::shared_ptr<TrackConsumer> handle;
  expectSubscribe([&reqID, &handle](auto sub, auto pub) -> TaskSubscribeResult {
    reqID = sub.requestID;
    // Publish a datagram
    pub->datagram(
        ObjectHeader(0, 0, 0, 0, 11), folly::IOBuf::copyBuffer("hello world"));

    handle = std::move(pub);
    handle->publishDone(getTrackEndedPublishDone(reqID));
    co_return makeSubscribeOkResult(sub, AbsoluteLocation{0, 0});
  });

  auto subscribeRequest = getSubscribe(kTestTrackName);
  EXPECT_CALL(*subscribeCallback_, datagram(_, _, _))
      .WillOnce([&](const auto&, auto, auto) {
        clientSession_->close(SessionCloseErrorCode::NO_ERROR);
        handle->publishDone(getTrackEndedPublishDone(reqID));
        return folly::unit;
      });
  EXPECT_CALL(*subscribeCallback_, publishDone(_))
      .WillOnce(testing::Return(folly::unit));
  auto res =
      co_await clientSession_->subscribe(subscribeRequest, subscribeCallback_);
  EXPECT_FALSE(res.hasError());
}
CO_TEST_P_X(MoQSessionTest, SubscribeUpdateWithRequestID) {
  co_await setupMoQSession();
  std::shared_ptr<MockSubscriptionHandle> mockSubscriptionHandle = nullptr;
  std::shared_ptr<TrackConsumer> trackConsumer = nullptr;
  folly::coro::Baton subscribeUpdateProcessed;

  expectPublishDone();
  expectSubscribe(
      [&mockSubscriptionHandle,
       &trackConsumer,
       &subscribeUpdateProcessed,
       this](auto sub, auto pub) -> TaskSubscribeResult {
        trackConsumer = pub;
        mockSubscriptionHandle =
            makeSubscribeOkResult(sub, AbsoluteLocation{0, 0});

        // Set up mock expectations for subscribeUpdate. Verify the
        // session-assigned requestID (= original + 2).
        // The existingRequestID field is only carried on the wire in v16-17;
        // draft 18+ moves SUBSCRIBE_UPDATE to a per-request bidi stream so the
        // original requestID is stream-implicit and not reconstructable
        // server-side.
        const auto majorVersion =
            getDraftMajorVersion(getServerSelectedVersion());
        // Capture original requestID by value: at v18 the bidi-stream
        // codepath fires this lambda after `sub` is destroyed.
        const auto originalRequestID = sub.requestID.value;
        EXPECT_CALL(*mockSubscriptionHandle, requestUpdateCalled)
            .WillOnce(
                testing::Invoke([originalRequestID,
                                 &subscribeUpdateProcessed,
                                 majorVersion](const auto& actualUpdate) {
                  if (majorVersion < 18) {
                    EXPECT_EQ(
                        actualUpdate.existingRequestID.value,
                        originalRequestID);
                  }
                  EXPECT_EQ(
                      actualUpdate.requestID.value, originalRequestID + 2);

                  subscribeUpdateProcessed.post();
                }));
        EXPECT_CALL(*mockSubscriptionHandle, requestUpdateResult)
            .WillOnce(
                testing::Return(
                    folly::Expected<RequestOk, RequestError>(RequestOk{})));

        co_return mockSubscriptionHandle;
      });

  auto subscribeRequest = getSubscribe(kTestTrackName);
  auto res =
      co_await clientSession_->subscribe(subscribeRequest, subscribeCallback_);
  auto subscribeHandler = res.value();

  SubscribeUpdate subscribeUpdate{
      RequestID(0), // Will be assigned by session based on version
      subscribeRequest.requestID,
      LocationFilter::range({0, 0}, {10, 0}),
      kDefaultPriority + 1,
      true};

  // Set expectations for stats callbacks for all versions
  EXPECT_CALL(*clientSubscriberStatsCallback_, onRequestUpdate());
  EXPECT_CALL(*serverPublisherStatsCallback_, onRequestUpdate());

  co_await subscribeHandler->requestUpdate(subscribeUpdate);

  // Wait for subscribe update to be processed
  co_await subscribeUpdateProcessed;

  trackConsumer->publishDone(
      getTrackEndedPublishDone(subscribeRequest.requestID));
  co_await publishDone_;
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
CO_TEST_P_X(MoQSessionTest, ServerClosesDuringSubscribeHandler) {
  co_await setupMoQSession();

  // The server's subscribe handler will close the server session immediately
  expectSubscribe(
      [this](auto sub, auto /* pub */) -> TaskSubscribeResult {
        // Close the server session as soon as the subscribe handler is invoked
        serverSession_->close(SessionCloseErrorCode::INTERNAL_ERROR);
        // Optionally, return a valid handle (should not matter)
        co_return makeSubscribeOkResult(sub, AbsoluteLocation{0, 0});
      },
      MoQControlCodec::Direction::SERVER,
      std::nullopt,
      /*expectResultStat=*/false);

  // The client should see an error or session closure
  auto subscribeRequest = getSubscribe(kTestTrackName);
  auto res =
      co_await clientSession_->subscribe(subscribeRequest, subscribeCallback_);
  // The result may be an error due to the server closing the session
  EXPECT_TRUE(res.hasError());
  // Optionally, check the error code if available
  if (res.hasError()) {
    EXPECT_EQ(res.error().errorCode, SubscribeErrorCode::INTERNAL_ERROR);
  }
  // Ensure the client session is also closed
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// Test for UAF fix: handle unsubscribe delete immediately after subscribe
// This tests the fix where unsubscribe is called right after subscribe returns,
// ensuring the code detects cancellation and avoids accessing deleted state.
CO_TEST_P_X(MoQSessionTest, UnsubscribeImmediatelyAfterSubscribeReturns) {
  co_await setupMoQSession();

  expectSubscribe(
      [this](auto sub, auto pub) -> TaskSubscribeResult {
        auto sgp = pub->beginSubgroup(0, 0, 0);
        XCHECK(sgp.hasValue());
        sgp.value()->object(0, moxygen::test::makeBuf(10));
        serverWt_->writeHandles[serverObjectStreamId()]->setImmediateDelivery(
            false);
        serverWt_->writeHandles[serverObjectStreamId()]->deliverInflightData(
            2); // type and alias
        co_await folly::coro::co_reschedule_on_current_executor;
        co_await folly::coro::co_reschedule_on_current_executor;
        auto result = makeSubscribeOkResult(sub);
        co_return result;
      },
      MoQControlCodec::Direction::SERVER);

  // Create a mock callback
  auto callback = std::make_shared<testing::StrictMock<MockTrackConsumer>>();
  EXPECT_CALL(*callback, setTrackAlias(_))
      .WillOnce(
          testing::Return(
              folly::Expected<folly::Unit, MoQPublishError>(folly::unit)));
  auto subscribeRequest = getSubscribe(kTestTrackName);
  auto res = co_await clientSession_->subscribe(subscribeRequest, callback);
  EXPECT_FALSE(res.hasError());
  // subgroup unblocked, but unsubscribe removes state
  res.value()->unsubscribe();

  co_await folly::coro::co_reschedule_on_current_executor;

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// When the PublishDone timeout handler fires, there may be no other
// holders of the receive state. Unsubscribe from within publishDone
// handler will delete it.
CO_TEST_P_X(MoQSessionTest, UnsubscribeFromWithinPublishDoneHandler) {
  co_await setupMoQSession();
  MoQSettings moqSettings = clientSession_->getMoqSettings();
  moqSettings.publishDoneStreamCountTimeout = std::chrono::milliseconds(500);
  clientSession_->setMoqSettings(moqSettings);

  std::shared_ptr<TrackConsumer> trackConsumer = nullptr;

  // Server subscribe handler returns OK and captures the track consumer
  expectSubscribe(
      [this, &trackConsumer](auto sub, auto pub) -> TaskSubscribeResult {
        trackConsumer = pub;
        auto sgp = pub->beginSubgroup(0, 0, 0).value();
        serverWt_->writeHandles[serverObjectStreamId()]->setImmediateDelivery(
            false);
        co_await folly::coro::co_reschedule_on_current_executor;
        trackConsumer->publishDone(getTrackEndedPublishDone(sub.requestID));
        co_return makeSubscribeOkResult(sub, AbsoluteLocation{0, 0});
      });

  auto subscribeRequest = getSubscribe(kTestTrackName);
  auto res =
      co_await clientSession_->subscribe(subscribeRequest, subscribeCallback_);
  auto subscribeHandle = res.value();

  // When publishDone is delivered, immediately call unsubscribe() from
  // handler
  folly::coro::Baton publishDoneInvoked;
  // onPublishDone fires before this point (wire handler); NiceMock handles it.
  EXPECT_CALL(*clientSubscriberStatsCallback_, onSubscriptionEnd());
  EXPECT_CALL(*subscribeCallback_, publishDone(_))
      .WillOnce(testing::Invoke([&](const auto&) {
        subscribeHandle->unsubscribe();
        publishDoneInvoked.post();
        return folly::unit;
      }));

  trackConsumer->publishDone(
      getTrackEndedPublishDone(subscribeRequest.requestID));
  co_await publishDoneInvoked;

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// Regression test for crash when session closes after onSubscribe queues
// handleSubscribe but before handleSubscribe runs. handleSubscribe would
// dereference null publishHandler_ (reset in cleanup()) causing SIGSEGV.
CO_TEST_P_X(MoQSessionTest, CloseWhileHandleSubscribePending) {
  co_await setupMoQSession();

  auto* cb =
      static_cast<MoQControlCodec::ControlCallback*>(serverSession_.get());

  // Simulate receiving a SUBSCRIBE frame on the server. This queues
  // handleSubscribe on the executor via co_withExecutor(..).start(), but
  // it won't run until we yield.
  cb->onSubscribe(getSubscribe(kTestTrackName));

  // Simulate a PUBLISH arriving with wrong requestID parity (odd ID to
  // server which expects even from client). closeSessionIfRequestIDInvalid
  // detects the mismatch and calls close(), which resets publishHandler_
  // to null before handleSubscribe runs.
  cb->onPublish(PublishRequest{RequestID(1)});

  // Yield to let the event loop process the pending handleSubscribe.
  // Without the fix, this crashes with SIGSEGV dereferencing null
  // publishHandler_.
  co_await folly::coro::co_reschedule_on_current_executor;
  co_await folly::coro::co_reschedule_on_current_executor;
}

// Verify that if the beginSubgroup callback returns an error, the stream
// counter is still balanced: opened once (when alias resolves) and closed once
// (when the loop exits on ERROR_TERMINATE).
// A refused subgroup still counts toward the PUBLISH_DONE's Stream Count, so
// the PUBLISH_DONE doesn't wait for a stream that already arrived.
CO_TEST_P_X(MoQSessionTest, BeginSubgroupCallbackError) {
  co_await setupMoQSession();
  auto settings = clientSession_->getMoqSettings();
  settings.publishDoneStreamCountTimeout = std::chrono::minutes(1);
  clientSession_->setMoqSettings(settings);
  std::shared_ptr<TrackConsumer> trackConsumer;
  folly::coro::Baton streamSent;

  expectSubscribe(
      [this, &trackConsumer, &streamSent](
          auto sub, auto pub) -> TaskSubscribeResult {
        trackConsumer = pub;
        eventBase_.add([pub, &streamSent] {
          auto sgp = pub->beginSubgroup(0, 0, 0).value();
          sgp->object(0, moxygen::test::makeBuf(10), noExtensions(), true);
          streamSent.post();
        });
        co_return makeSubscribeOkResult(sub, AbsoluteLocation{0, 0});
      });

  auto subscribeRequest = getSubscribe(kTestTrackName);

  EXPECT_CALL(*serverPublisherStatsCallback_, onSubscriptionStreamOpened());
  EXPECT_CALL(*clientSubscriberStatsCallback_, onSubscriptionStreamOpened());
  EXPECT_CALL(*serverPublisherStatsCallback_, onSubscriptionStreamClosed());
  EXPECT_CALL(*clientSubscriberStatsCallback_, onSubscriptionStreamClosed());

  // Client's beginSubgroup callback returns an error — simulates the app
  // rejecting the incoming subgroup.
  EXPECT_CALL(*subscribeCallback_, beginSubgroup(0, 0, 0, _))
      .WillOnce(
          testing::Return(
              folly::makeUnexpected(
                  MoQPublishError(MoQPublishError::CANCELLED, "rejected"))));

  auto res =
      co_await clientSession_->subscribe(subscribeRequest, subscribeCallback_);
  EXPECT_FALSE(res.hasError());

  co_await streamSent;
  expectPublishDone();
  trackConsumer->publishDone(
      getTrackEndedPublishDone(subscribeRequest.requestID));
  for (int i = 0; i < 500 && !publishDone_.ready(); ++i) {
    co_await folly::coro::sleep(std::chrono::milliseconds(10));
  }
  EXPECT_TRUE(publishDone_.ready());
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// Regression: session close fires onSubscriptionEnd for abandoned publishers;
// onPublishDone must NOT fire — no PUBLISH_DONE wire frame was ever received.
CO_TEST_P_X(MoQSessionTest, SubscriptionEndStatFiredOnAbandonedPublisher) {
  co_await setupMoQSession();
  expectSubscribe([](auto sub, auto) -> TaskSubscribeResult {
    // Publisher accepts the subscription but intentionally never calls
    // publishDone, simulating an abandoned / improperly-closed publisher.
    co_return makeSubscribeOkResult(sub);
  });

  auto res = co_await clientSession_->subscribe(
      getSubscribe(kTestTrackName), subscribeCallback_);
  EXPECT_FALSE(res.hasError());

  EXPECT_CALL(*clientSubscriberStatsCallback_, onPublishDone(_)).Times(0);
  EXPECT_CALL(*clientSubscriberStatsCallback_, onSubscriptionEnd());
  EXPECT_CALL(*subscribeCallback_, publishDone(_))
      .WillOnce(testing::Return(folly::unit));

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
  serverSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// === Draft 18+ bidi early-close coverage ===

// A request whose bidi closes before the terminal reply must fail with
// INTERNAL_ERROR, and the error text names how the peer closed it.
CO_TEST_P_X(Draft18Test, SubscribeFailsOnPeerFinWithoutReply) {
  co_await setupMoQSession();

  folly::coro::Baton serverSawSubscribe;
  folly::coro::Baton releaseHandler;
  EXPECT_CALL(*serverPublisher, subscribe(_, _))
      .WillOnce([&](auto sub, auto /* pub */) -> TaskSubscribeResult {
        serverSawSubscribe.post();
        co_await releaseHandler;
        co_return makeSubscribeOkResult(sub);
      });

  std::optional<RequestError> error;
  folly::coro::Baton done;
  folly::coro::co_withExecutor(
      MoQExecutor_.get(),
      folly::coro::co_invoke([&]() -> folly::coro::movable_task<void> {
        auto result = co_await clientSession_->subscribe(
            getSubscribe(kTestTrackName), subscribeCallback_);
        if (result.hasError()) {
          error = result.error();
        }
        done.post();
      }))
      .start();

  co_await serverSawSubscribe;

  // Server FINs the bidi (stream id 0, client-initiated) with no reply.
  serverWt_->writeHandles.at(0)->writeStreamData(
      nullptr, /*fin=*/true, nullptr);

  co_await done;
  EXPECT_TRUE(error.has_value());
  if (error.has_value()) {
    EXPECT_EQ(error->errorCode, RequestErrorCode::INTERNAL_ERROR);
    EXPECT_EQ(error->reasonPhrase, "peer FINed without terminal reply");
  }

  releaseHandler.post();
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// Same as above, but the peer RESETs its write half (the exceptionalExit path
// out of controlReadLoop) rather than FINing it cleanly.
CO_TEST_P_X(Draft18Test, SubscribeFailsOnPeerResetWithoutReply) {
  co_await setupMoQSession();

  folly::coro::Baton serverSawSubscribe;
  folly::coro::Baton releaseHandler;
  EXPECT_CALL(*serverPublisher, subscribe(_, _))
      .WillOnce([&](auto sub, auto /* pub */) -> TaskSubscribeResult {
        serverSawSubscribe.post();
        co_await releaseHandler;
        co_return makeSubscribeOkResult(sub);
      });

  std::optional<RequestError> error;
  folly::coro::Baton done;
  folly::coro::co_withExecutor(
      MoQExecutor_.get(),
      folly::coro::co_invoke([&]() -> folly::coro::movable_task<void> {
        auto result = co_await clientSession_->subscribe(
            getSubscribe(kTestTrackName), subscribeCallback_);
        if (result.hasError()) {
          error = result.error();
        }
        done.post();
      }))
      .start();

  co_await serverSawSubscribe;

  clientWt_->readHandles.at(0)->deliverPeerReset(
      folly::to_underlying(ResetStreamErrorCode::CANCELLED));

  co_await done;
  EXPECT_TRUE(error.has_value());
  if (error.has_value()) {
    EXPECT_EQ(error->errorCode, RequestErrorCode::INTERNAL_ERROR);
    EXPECT_EQ(error->reasonPhrase, "peer reset request stream");
  }

  releaseHandler.post();
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// Same as above, but the peer STOP_SENDINGs our write half, which cancels the
// read loop before it can fail the pending subscribe.
CO_TEST_P_X(Draft18Test, SubscribeFailsOnPeerStopSendingWithoutReply) {
  co_await setupMoQSession();

  folly::coro::Baton serverSawSubscribe;
  folly::coro::Baton releaseHandler;
  EXPECT_CALL(*serverPublisher, subscribe(_, _))
      .WillOnce([&](auto sub, auto /* pub */) -> TaskSubscribeResult {
        serverSawSubscribe.post();
        co_await releaseHandler;
        co_return makeSubscribeOkResult(sub);
      });

  std::optional<RequestError> error;
  folly::coro::Baton done;
  folly::coro::co_withExecutor(
      MoQExecutor_.get(),
      folly::coro::co_invoke([&]() -> folly::coro::movable_task<void> {
        auto result = co_await clientSession_->subscribe(
            getSubscribe(kTestTrackName), subscribeCallback_);
        if (result.hasError()) {
          error = result.error();
        }
        done.post();
      }))
      .start();

  co_await serverSawSubscribe;

  // Server STOP_SENDINGs the subscribe bidi (stream id 0, client-initiated)
  // with no reply, cancelling the client's write half.
  serverWt_->readHandles.at(0)->stopSending(
      folly::to_underlying(ResetStreamErrorCode::CANCELLED));

  co_await done;
  EXPECT_TRUE(error.has_value());
  if (error.has_value()) {
    EXPECT_EQ(error->errorCode, RequestErrorCode::INTERNAL_ERROR);
    EXPECT_EQ(error->reasonPhrase, "peer stopped reading the request stream");
  }

  releaseHandler.post();
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// Peer STOP_SENDING on a SUBSCRIBE bidi must dispatch through the same
// teardown path as peer FIN: application unsubscribe handle fires and
// server-side subscription state is cleaned up.
CO_TEST_P_X(Draft18Test, BidiStreamStopSending) {
  co_await setupMoQSession();
  std::shared_ptr<MockSubscriptionHandle> pubHandle;
  expectSubscribe([&pubHandle](auto sub, auto /*pub*/) -> TaskSubscribeResult {
    pubHandle = makeSubscribeOkResult(sub, AbsoluteLocation{0, 0});
    co_return pubHandle;
  });
  auto subscribeRequest = getSubscribe(kTestTrackName);
  auto res =
      co_await clientSession_->subscribe(subscribeRequest, subscribeCallback_);
  EXPECT_TRUE(res.hasValue());

  folly::coro::Baton unsubBaton;
  EXPECT_CALL(*pubHandle, unsubscribe(testing::_)).WillOnce([&] {
    unsubBaton.post();
  });
  EXPECT_CALL(*serverPublisherStatsCallback_, onUnsubscribe());
  EXPECT_CALL(*serverPublisherStatsCallback_, onSubscriptionEnd());

  // Client STOP_SENDING on its subscribe bidi (id 0) → server onUnsubscribe.
  clientWt_->readHandles.at(0)->stopSending(0);
  co_await unsubBaton;

  EXPECT_CALL(*subscribeCallback_, publishDone(_))
      .WillOnce(testing::Return(folly::unit));
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// A peer STOP_SENDING without RESET_STREAM gets exactly one STOP_SENDING back.
CO_TEST_P_X(Draft18Test, PeerStopSendingWithoutResetStopsSendingOnce) {
  co_await setupMoQSession();
  std::shared_ptr<MockSubscriptionHandle> pubHandle;
  expectSubscribe([&pubHandle](auto sub, auto /*pub*/) -> TaskSubscribeResult {
    pubHandle = makeSubscribeOkResult(sub, AbsoluteLocation{0, 0});
    co_return pubHandle;
  });
  auto res = co_await clientSession_->subscribe(
      getSubscribe(kTestTrackName), subscribeCallback_);
  EXPECT_TRUE(res.hasValue());

  folly::coro::Baton unsubBaton;
  EXPECT_CALL(*pubHandle, unsubscribe(testing::_)).WillOnce([&] {
    unsubBaton.post();
  });
  EXPECT_CALL(*serverPublisherStatsCallback_, onUnsubscribe());
  EXPECT_CALL(*serverPublisherStatsCallback_, onSubscriptionEnd());

  auto serverRead = serverWt_->readHandles.at(0);
  EXPECT_EQ(serverRead->stopSendingCount_, 0);
  clientWt_->readHandles.at(0)->stopSending(0);
  EXPECT_EQ(serverRead->stopSendingCount_, 1);
  EXPECT_EQ(
      serverRead->stopSendingErr_,
      toWireResetStreamErrorCode(
          ResetStreamErrorCode::CANCELLED, GetParam().serverVersion));
  co_await unsubBaton;
  EXPECT_EQ(serverRead->stopSendingCount_, 1);

  EXPECT_CALL(*subscribeCallback_, publishDone(_))
      .WillOnce(testing::Return(folly::unit));
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// Subscriber-initiated unsubscribe() (RST write + STOP_SENDING read) must
// reach the publisher's unsubscribe handle — same outcome as peer-initiated
// STOP_SENDING above, exercised from the other side.
CO_TEST_P_X(Draft18Test, BidiStreamFinUnsubscribesSubscribe) {
  co_await setupMoQSession();
  std::shared_ptr<MockSubscriptionHandle> pubHandle;
  expectSubscribe([&pubHandle](auto sub, auto /*pub*/) -> TaskSubscribeResult {
    pubHandle = makeSubscribeOkResult(sub, AbsoluteLocation{0, 0});
    co_return pubHandle;
  });
  auto res = co_await clientSession_->subscribe(
      getSubscribe(kTestTrackName), subscribeCallback_);
  EXPECT_TRUE(res.hasValue());

  folly::coro::Baton unsubBaton;
  EXPECT_CALL(*pubHandle, unsubscribe(testing::_)).WillOnce([&] {
    unsubBaton.post();
  });
  EXPECT_CALL(*serverPublisherStatsCallback_, onUnsubscribe());
  EXPECT_CALL(*serverPublisherStatsCallback_, onSubscriptionEnd());

  // Draft 18+: unsubscribe() = RST + STOP_SENDING on the bidi.
  res.value()->unsubscribe();
  co_await unsubBaton;

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// The reset's own cancel token must not re-enter the request stream's
// STOP_SENDING handling; with WtStreamManager that re-entry freed the stream
// under the outer resetStream.
CO_TEST_P_X(Draft18Test, UnsubscribeResetsRequestStreamOnce) {
  co_await setupMoQSession();
  std::shared_ptr<MockSubscriptionHandle> pubHandle;
  expectSubscribe([&pubHandle](auto sub, auto /*pub*/) -> TaskSubscribeResult {
    pubHandle = makeSubscribeOkResult(sub, AbsoluteLocation{0, 0});
    co_return pubHandle;
  });
  auto res = co_await clientSession_->subscribe(
      getSubscribe(kTestTrackName), subscribeCallback_);
  EXPECT_TRUE(res.hasValue());

  folly::coro::Baton unsubBaton;
  EXPECT_CALL(*pubHandle, unsubscribe(testing::_)).WillOnce([&] {
    unsubBaton.post();
  });
  EXPECT_CALL(*serverPublisherStatsCallback_, onUnsubscribe());
  EXPECT_CALL(*serverPublisherStatsCallback_, onSubscriptionEnd());

  res.value()->unsubscribe();
  EXPECT_EQ(clientWt_->writeHandles.at(0)->resetCount_, 1);
  co_await unsubBaton;

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// After SUBSCRIBE_OK the publisher stops writing on the request stream, so the
// subscriber's read stays pending. unsubscribe() must STOP_SENDING anyway.
CO_TEST_P_X(Draft18Test, UnsubscribeStopsSendingWhileReadPending) {
  co_await setupMoQSession();
  std::shared_ptr<MockSubscriptionHandle> pubHandle;
  expectSubscribe([&pubHandle](auto sub, auto /*pub*/) -> TaskSubscribeResult {
    pubHandle = makeSubscribeOkResult(sub, AbsoluteLocation{0, 0});
    co_return pubHandle;
  });
  auto res = co_await clientSession_->subscribe(
      getSubscribe(kTestTrackName), subscribeCallback_);
  EXPECT_TRUE(res.hasValue());

  folly::coro::Baton unsubBaton;
  EXPECT_CALL(*pubHandle, unsubscribe(testing::_)).WillOnce([&] {
    unsubBaton.post();
  });
  EXPECT_CALL(*serverPublisherStatsCallback_, onUnsubscribe());
  EXPECT_CALL(*serverPublisherStatsCallback_, onSubscriptionEnd());

  auto& readHandle = clientWt_->readHandles.at(0);
  EXPECT_EQ(readHandle->stopSendingCount_, 0);
  res.value()->unsubscribe();
  EXPECT_EQ(readHandle->stopSendingCount_, 1);
  EXPECT_EQ(
      readHandle->stopSendingErr_,
      toWireResetStreamErrorCode(
          ResetStreamErrorCode::CANCELLED, GetParam().serverVersion));
  co_await unsubBaton;

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// Peer cancel arriving after PUBLISH_DONE is informational and must not
// re-fire onUnsubscribe on the already-torn-down publisher handle.
CO_TEST_P_X(Draft18Test, NoUnsubscribeAfterPublishDone) {
  co_await setupMoQSession();
  std::shared_ptr<MockSubscriptionHandle> pubHandle;
  std::shared_ptr<TrackConsumer> trackConsumer;
  expectSubscribe([&](auto sub, auto pub) -> TaskSubscribeResult {
    pubHandle = makeSubscribeOkResult(sub, AbsoluteLocation{0, 0});
    trackConsumer = pub;
    co_return pubHandle;
  });
  auto subscribeRequest = getSubscribe(kTestTrackName);
  auto res =
      co_await clientSession_->subscribe(subscribeRequest, subscribeCallback_);
  EXPECT_TRUE(res.hasValue());

  EXPECT_CALL(*serverPublisherStatsCallback_, onPublishDone(_));
  EXPECT_CALL(*serverPublisherStatsCallback_, onSubscriptionEnd());
  EXPECT_CALL(*subscribeCallback_, publishDone(_))
      .WillOnce(testing::Return(folly::unit));
  trackConsumer->publishDone(
      getTrackEndedPublishDone(subscribeRequest.requestID));

  // Handle is torn down; STOP_SENDING must not fire onUnsubscribe.
  EXPECT_CALL(*pubHandle, unsubscribe(testing::_)).Times(0);
  clientWt_->readHandles.at(0)->stopSending(0);

  co_await folly::coro::co_reschedule_on_current_executor;
  co_await folly::coro::co_reschedule_on_current_executor;
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// A subscribe whose caller is cancelled before SUBSCRIBE_OK must end the
// subscription at the peer: the publisher stops accepting new data for it and
// its subscription handle is unsubscribed.
CO_TEST_P_X(MoQSessionTest, SubscribeCallerCancelledBeforeSubscribeOk) {
  co_await setupMoQSession();

  folly::coro::Baton serverSawSubscribe;
  folly::coro::Baton releaseHandler;
  std::shared_ptr<TrackConsumer> serverPub;
  bool serverSawUnsubscribe = false;
  std::shared_ptr<MockSubscriptionHandle> serverHandle;
  EXPECT_CALL(*serverPublisher, subscribe(_, _))
      .WillOnce([&](auto sub, auto pub) -> TaskSubscribeResult {
        serverPub = std::move(pub);
        serverSawSubscribe.post();
        co_await releaseHandler;
        serverHandle = makeSubscribeOkResult(sub);
        EXPECT_CALL(*serverHandle, unsubscribe(testing::_)).WillRepeatedly([&] {
          serverSawUnsubscribe = true;
        });
        co_return serverHandle;
      });

  folly::CancellationSource cancelSource;
  auto subscribeFut =
      folly::coro::co_withExecutor(
          &eventBase_,
          folly::coro::co_withCancellation(
              cancelSource.getToken(),
              clientSession_->subscribe(
                  getSubscribe(kTestTrackName), subscribeCallback_)))
          .start()
          .via(&eventBase_);
  co_await serverSawSubscribe;

  cancelSource.requestCancellation();
  EXPECT_THROW(co_await std::move(subscribeFut), folly::OperationCancelled);
  releaseHandler.post();
  co_await folly::coro::sleep(std::chrono::milliseconds(200));

  EXPECT_NE(serverPub, nullptr);
  if (serverPub) {
    EXPECT_TRUE(serverPub->beginSubgroup(0, 0, 0).hasError());
  }
  EXPECT_TRUE(serverSawUnsubscribe);
  if (serverHandle) {
    testing::Mock::VerifyAndClearExpectations(serverHandle.get());
  }
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(MoQSessionTest, SubscribeCallerCancelledBeforeRequestTimeout) {
  co_await setupMoQSession();
  MoQSettings moqSettings;
  moqSettings.requestTimeout = std::chrono::milliseconds(100);
  clientSession_->setMoqSettings(moqSettings);

  folly::coro::Baton serverSawSubscribe;
  folly::coro::Baton releaseHandler;
  std::shared_ptr<MockSubscriptionHandle> serverHandle;
  EXPECT_CALL(*serverPublisher, subscribe(_, _))
      .WillOnce([&](auto sub, auto /*pub*/) -> TaskSubscribeResult {
        serverSawSubscribe.post();
        co_await releaseHandler;
        serverHandle = makeSubscribeOkResult(sub);
        EXPECT_CALL(*serverHandle, unsubscribe(testing::_))
            .Times(testing::AnyNumber());
        co_return serverHandle;
      });

  folly::CancellationSource cancelSource;
  auto subscribeFut =
      folly::coro::co_withExecutor(
          &eventBase_,
          folly::coro::co_withCancellation(
              cancelSource.getToken(),
              clientSession_->subscribe(
                  getSubscribe(kTestTrackName), subscribeCallback_)))
          .start()
          .via(&eventBase_);
  co_await serverSawSubscribe;

  // The caller's cancellation, not the armed deadline, ends the request.
  cancelSource.requestCancellation();
  EXPECT_THROW(co_await std::move(subscribeFut), folly::OperationCancelled);
  co_await folly::coro::sleep(std::chrono::milliseconds(200));
  releaseHandler.post();
  co_await folly::coro::sleep(std::chrono::milliseconds(50));

  EXPECT_FALSE(clientSession_->isClosed());
  if (serverHandle) {
    testing::Mock::VerifyAndClearExpectations(serverHandle.get());
  }
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// Y's caller is cancelled from inside X's SUBSCRIBE_OK processing while Y's
// own SUBSCRIBE_OK is already queued behind it (same control-stream read
// before draft 18, an already-scheduled bidi read on draft 18). Y's
// SUBSCRIBE_OK is then processed before Y's coroutine resumes. The
// cancellation must still end Y at the peer.
CO_TEST_P_X(MoQSessionTest, SubscribeCancelledWhileSubscribeOkQueued) {
  co_await setupMoQSession();

  const FullTrackName trackX{TrackNamespace{{"foo"}}, "x"};
  const FullTrackName trackY{TrackNamespace{{"foo"}}, "y"};
  folly::coro::Baton serverSawX;
  folly::coro::Baton serverSawY;
  folly::coro::Baton releaseX;
  folly::coro::Baton releaseY;
  std::shared_ptr<TrackConsumer> serverPubY;
  std::shared_ptr<MockSubscriptionHandle> serverHandleX;
  std::shared_ptr<MockSubscriptionHandle> serverHandleY;
  bool serverSawUnsubscribeY = false;
  EXPECT_CALL(*serverPublisher, subscribe(_, _))
      .Times(2)
      .WillRepeatedly([&](auto sub, auto pub) -> TaskSubscribeResult {
        // gmock destroys its copy of this action once it returns.
        return folly::coro::co_invoke(
            [&, sub, pub]() mutable -> TaskSubscribeResult {
              const bool isY = sub.fullTrackName == trackY;
              if (isY) {
                serverPubY = std::move(pub);
                serverSawY.post();
                co_await releaseY;
              } else {
                serverSawX.post();
                co_await releaseX;
              }
              auto handle = makeSubscribeOkResult(sub);
              if (isY) {
                EXPECT_CALL(*handle, unsubscribe(testing::_))
                    .WillRepeatedly([&] { serverSawUnsubscribeY = true; });
                serverHandleY = handle;
              } else {
                EXPECT_CALL(*handle, unsubscribe(testing::_))
                    .Times(testing::AnyNumber());
                serverHandleX = handle;
              }
              co_return handle;
            });
      });

  std::string trace;
  folly::CancellationSource cancelY;
  bool yCallerResumed = false;
  bool cancelledWithYOkSent = false;
  size_t ySubgroups = 0;
  auto consumerX = std::make_shared<testing::NiceMock<MockTrackConsumer>>();
  auto consumerY = std::make_shared<testing::NiceMock<MockTrackConsumer>>();
  ON_CALL(*consumerX, setTrackAlias(_)).WillByDefault([&](TrackAlias) {
    // The server writes SUBSCRIBE_OK right after its handler returns.
    cancelledWithYOkSent = serverHandleY != nullptr && !yCallerResumed;
    trace += folly::to<std::string>(
        "[X SUBSCRIBE_OK: Y OK sent=",
        serverHandleY != nullptr,
        ", cancel Y] ");
    cancelY.requestCancellation();
    return folly::Expected<folly::Unit, MoQPublishError>(folly::unit);
  });
  ON_CALL(*consumerY, setTrackAlias(_)).WillByDefault([&](TrackAlias) {
    trace += folly::to<std::string>(
        "[Y SUBSCRIBE_OK: cancel requested=",
        cancelY.isCancellationRequested(),
        ", Y caller resumed=",
        yCallerResumed,
        "] ");
    return folly::Expected<folly::Unit, MoQPublishError>(folly::unit);
  });
  ON_CALL(*consumerY, beginSubgroup(_, _, _, _))
      .WillByDefault([&](auto, auto, auto, auto) {
        ++ySubgroups;
        return folly::makeUnexpected(
            MoQPublishError(MoQPublishError::CANCELLED, "abandoned"));
      });
  for (const auto& consumer : {consumerX, consumerY}) {
    ON_CALL(*consumer, publishDone(_))
        .WillByDefault(
            testing::Return(
                folly::Expected<folly::Unit, MoQPublishError>(folly::unit)));
  }

  auto subscribeX =
      folly::coro::co_withExecutor(
          &eventBase_,
          clientSession_->subscribe(getSubscribe(trackX), consumerX))
          .start()
          .via(&eventBase_);
  auto subscribeY =
      folly::coro::co_withExecutor(
          &eventBase_,
          folly::coro::co_withCancellation(
              cancelY.getToken(),
              folly::coro::co_invoke(
                  [&]()
                      -> folly::coro::movable_task<Publisher::SubscribeResult> {
                    auto res = co_await folly::coro::co_awaitTry(
                        clientSession_->subscribe(
                            getSubscribe(trackY), consumerY));
                    yCallerResumed = true;
                    trace += "[Y caller resumed] ";
                    co_return std::move(res).value();
                  })))
          .start()
          .via(&eventBase_);
  co_await serverSawX;
  co_await serverSawY;

  // Both handlers resume, in this order, before the client reads either reply.
  releaseX.post();
  releaseY.post();
  auto resultX = co_await folly::coro::co_awaitTry(std::move(subscribeX));
  EXPECT_TRUE(resultX.hasValue() && resultX->hasValue());
  auto resultY = co_await folly::coro::co_awaitTry(std::move(subscribeY));
  EXPECT_TRUE(resultY.hasException<folly::OperationCancelled>()) << trace;
  EXPECT_TRUE(cancelledWithYOkSent) << trace;
  co_await folly::coro::sleep(std::chrono::milliseconds(200));

  EXPECT_TRUE(serverSawUnsubscribeY) << trace;
  EXPECT_NE(serverPubY, nullptr);
  if (serverPubY) {
    auto subgroup = serverPubY->beginSubgroup(0, 0, 0);
    EXPECT_TRUE(subgroup.hasError()) << trace;
    if (subgroup.hasValue()) {
      subgroup.value()->object(
          0, moxygen::test::makeBuf(10), noExtensions(), true);
      co_await folly::coro::sleep(std::chrono::milliseconds(100));
    }
  }
  EXPECT_EQ(ySubgroups, 0) << trace;

  for (const auto& handle : {serverHandleX, serverHandleY}) {
    if (handle) {
      testing::Mock::VerifyAndClearExpectations(handle.get());
    }
  }
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(MoQSessionTest, SubscribeTimesOutBeforeSubscribeOk) {
  co_await setupMoQSession();
  MoQSettings moqSettings;
  moqSettings.requestTimeout = std::chrono::milliseconds(50);
  clientSession_->setMoqSettings(moqSettings);

  folly::coro::Baton releaseHandler;
  bool serverSawUnsubscribe = false;
  std::shared_ptr<MockSubscriptionHandle> serverHandle;
  EXPECT_CALL(*serverPublisher, subscribe(_, _))
      .WillOnce([&](auto sub, auto /*pub*/) -> TaskSubscribeResult {
        co_await releaseHandler;
        serverHandle = makeSubscribeOkResult(sub);
        EXPECT_CALL(*serverHandle, unsubscribe(testing::_)).WillRepeatedly([&] {
          serverSawUnsubscribe = true;
        });
        co_return serverHandle;
      });
  EXPECT_CALL(
      *clientSubscriberStatsCallback_,
      onSubscribeError(SubscribeErrorCode::TIMEOUT));
  auto consumer = std::make_shared<testing::StrictMock<MockTrackConsumer>>();
  std::weak_ptr<TrackConsumer> weakConsumer = consumer;

  auto res = co_await clientSession_->subscribe(
      getSubscribe(kTestTrackName), std::move(consumer));
  EXPECT_TRUE(res.hasError());
  if (res.hasError()) {
    EXPECT_EQ(res.error().errorCode, SubscribeErrorCode::TIMEOUT);
  }
  releaseHandler.post();
  co_await folly::coro::sleep(std::chrono::milliseconds(200));

  EXPECT_TRUE(weakConsumer.expired());
  EXPECT_TRUE(serverSawUnsubscribe);
  EXPECT_FALSE(clientSession_->isClosed());
  if (serverHandle) {
    testing::Mock::VerifyAndClearExpectations(serverHandle.get());
  }
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(MoQSessionTest, SubscribeRepliedWithinRequestTimeout) {
  co_await setupMoQSession();
  MoQSettings moqSettings;
  moqSettings.requestTimeout = std::chrono::seconds(5);
  clientSession_->setMoqSettings(moqSettings);
  expectSubscribe([](auto sub, auto pub) -> TaskSubscribeResult {
    pub->publishDone(getTrackEndedPublishDone(sub.requestID));
    co_return makeSubscribeOkResult(sub);
  });
  expectPublishDone();

  auto res = co_await clientSession_->subscribe(
      getSubscribe(kTestTrackName), subscribeCallback_);

  EXPECT_FALSE(res.hasError());
  co_await publishDone_;
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
