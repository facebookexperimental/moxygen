/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <folly/coro/BlockingWait.h>
#include <folly/portability/GMock.h>
#include <folly/portability/GTest.h>
#include <moxygen/MoQFilters.h>
#include <moxygen/test/Mocks.h>

using namespace moxygen;
using testing::_;
using testing::Eq;
using testing::Field;
using testing::Optional;
using testing::Return;

namespace {

constexpr auto kCode = ResetStreamErrorCode::EXCESSIVE_LOAD;
const RequestID kRequestID{7};

Goaway makeGoaway() {
  return Goaway{.newSessionUri = "moqt://elsewhere", .requestID = std::nullopt};
}

auto goawayMatcher() {
  return Field(&Goaway::newSessionUri, Eq("moqt://elsewhere"));
}

RequestUpdate makeRequestUpdate() {
  RequestUpdate update;
  update.requestID = kRequestID;
  return update;
}

auto requestUpdateMatcher() {
  return Field(&RequestUpdate::requestID, Eq(kRequestID));
}

folly::Expected<RequestOk, RequestError> requestOk() {
  RequestOk ok;
  ok.requestID = kRequestID;
  return ok;
}

class MockCancelFillHandle : public MockSubscriptionHandle {
 public:
  using MockSubscriptionHandle::MockSubscriptionHandle;
  MOCK_METHOD(void, cancelFill, (RequestID, ResetStreamErrorCode), (override));
};

// MockNamespacePublishHandle does not mock the Namespace overload.
class MockNamespaceParamsHandle : public Publisher::NamespacePublishHandle {
 public:
  MOCK_METHOD(void, namespaceMsg, (const Namespace&), (override));
  MOCK_METHOD(void, namespaceMsg, (const TrackNamespace&), (override));
  MOCK_METHOD(void, namespaceDoneMsg, (const TrackNamespace&), (override));
  MOCK_METHOD(
      void,
      subscribeNamespaceDone,
      (std::optional<ResetStreamErrorCode>),
      (override));
};

class MockTracksPublishHandle : public Publisher::TracksPublishHandle {
 public:
  MOCK_METHOD(
      void,
      publishBlocked,
      (const TrackNamespace&, const std::string&),
      (override));
  MOCK_METHOD(
      void,
      subscribeTracksDone,
      (std::optional<ResetStreamErrorCode>),
      (override));
};

class MockGoawaySubscriber : public MockSubscriber {
 public:
  MOCK_METHOD(void, goaway, (Goaway), (override));
};

} // namespace

TEST(MoQFiltersTest, TrackConsumerFilterForwardsFillAndGoaway) {
  auto downstream = std::make_shared<testing::StrictMock<MockTrackConsumer>>();
  TrackConsumerFilter filter(downstream);

  EXPECT_CALL(*downstream, beginFill(kRequestID))
      .WillOnce(Return(std::make_shared<MockFetchConsumer>()));
  EXPECT_TRUE(filter.beginFill(kRequestID).hasValue());

  EXPECT_CALL(*downstream, goaway(goawayMatcher()));
  filter.goaway(makeGoaway());
}

TEST(MoQFiltersTest, FetchConsumerFilterForwardsEveryMethod) {
  auto downstream = std::make_shared<testing::StrictMock<MockFetchConsumer>>();
  FetchConsumerFilter filter(downstream);

  EXPECT_CALL(*downstream, object(1, 2, 3, _, _, true, true))
      .WillOnce(Return(folly::unit));
  EXPECT_TRUE(filter.object(1, 2, 3, nullptr, noExtensions(), true, true));
  EXPECT_CALL(*downstream, checkpoint());
  filter.checkpoint();
  EXPECT_CALL(*downstream, beginObject(1, 2, 3, 10, _, _))
      .WillOnce(Return(folly::unit));
  EXPECT_TRUE(filter.beginObject(1, 2, 3, 10, nullptr));
  EXPECT_CALL(*downstream, objectPayload(_, true))
      .WillOnce(Return(ObjectPublishStatus::DONE));
  EXPECT_EQ(
      filter.objectPayload(nullptr, true).value(), ObjectPublishStatus::DONE);
  EXPECT_CALL(*downstream, endOfGroup(1, 2, 3, true))
      .WillOnce(Return(folly::unit));
  EXPECT_TRUE(filter.endOfGroup(1, 2, 3, true));
  EXPECT_CALL(*downstream, endOfTrackAndGroup(1, 2, 3))
      .WillOnce(Return(folly::unit));
  EXPECT_TRUE(filter.endOfTrackAndGroup(1, 2, 3));
  EXPECT_CALL(*downstream, endOfFetch()).WillOnce(Return(folly::unit));
  EXPECT_TRUE(filter.endOfFetch());
  EXPECT_CALL(*downstream, reset(kCode));
  filter.reset(kCode);
  EXPECT_CALL(*downstream, goaway(goawayMatcher()));
  filter.goaway(makeGoaway());
  EXPECT_CALL(*downstream, awaitReadyToConsume())
      .WillOnce(Return(folly::makeSemiFuture<uint64_t>(5)));
  EXPECT_TRUE(filter.awaitReadyToConsume().hasValue());
  EXPECT_CALL(*downstream, endOfUnknownRange(1, 3, true))
      .WillOnce(Return(folly::unit));
  EXPECT_TRUE(filter.endOfUnknownRange(1, 3, true));
}

TEST(MoQFiltersTest, PublisherFilterForwardsEveryMethod) {
  auto downstream = std::make_shared<testing::StrictMock<MockPublisher>>();
  PublisherFilter filter(downstream);

  EXPECT_CALL(
      *downstream, trackStatus(Field(&TrackStatus::requestID, kRequestID)))
      .WillOnce(
          [](auto) -> folly::coro::movable_task<Publisher::TrackStatusResult> {
            co_return folly::makeUnexpected(TrackStatusError{});
          });
  TrackStatus trackStatus;
  trackStatus.requestID = kRequestID;
  EXPECT_TRUE(
      folly::coro::blockingWait(filter.trackStatus(trackStatus)).hasError());

  auto consumer = std::make_shared<MockTrackConsumer>();
  EXPECT_CALL(
      *downstream,
      subscribe(Field(&SubscribeRequest::requestID, kRequestID), Eq(consumer)))
      .WillOnce(
          [](auto,
             auto) -> folly::coro::movable_task<Publisher::SubscribeResult> {
            co_return folly::makeUnexpected(SubscribeError{});
          });
  SubscribeRequest sub;
  sub.requestID = kRequestID;
  EXPECT_TRUE(
      folly::coro::blockingWait(filter.subscribe(sub, consumer)).hasError());

  auto fetchConsumer = std::make_shared<MockFetchConsumer>();
  EXPECT_CALL(
      *downstream,
      fetch(Field(&Fetch::requestID, kRequestID), Eq(fetchConsumer)))
      .WillOnce(
          [](auto, auto) -> folly::coro::movable_task<Publisher::FetchResult> {
            co_return folly::makeUnexpected(FetchError{});
          });
  Fetch fetch;
  fetch.requestID = kRequestID;
  EXPECT_TRUE(
      folly::coro::blockingWait(filter.fetch(fetch, fetchConsumer)).hasError());

  auto nsHandle = std::make_shared<MockNamespacePublishHandle>();
  EXPECT_CALL(
      *downstream,
      subscribeNamespace(
          Field(&SubscribeNamespace::requestID, kRequestID), Eq(nsHandle)))
      .WillOnce(
          [](auto, auto) -> folly::coro::movable_task<
                             Publisher::SubscribeNamespaceResult> {
            co_return folly::makeUnexpected(SubscribeNamespaceError{});
          });
  SubscribeNamespace subNs;
  subNs.requestID = kRequestID;
  EXPECT_TRUE(
      folly::coro::blockingWait(filter.subscribeNamespace(subNs, nsHandle))
          .hasError());

  auto tracksHandle = std::make_shared<MockTracksPublishHandle>();
  EXPECT_CALL(
      *downstream,
      subscribeTracks(
          Field(&SubscribeTracks::requestID, kRequestID), Eq(tracksHandle)))
      .WillOnce(
          [](auto, auto)
              -> folly::coro::movable_task<Publisher::SubscribeTracksResult> {
            co_return folly::makeUnexpected(SubscribeTracksError{});
          });
  SubscribeTracks subTracks;
  subTracks.requestID = kRequestID;
  EXPECT_TRUE(
      folly::coro::blockingWait(filter.subscribeTracks(subTracks, tracksHandle))
          .hasError());

  EXPECT_CALL(*downstream, goaway(goawayMatcher()));
  filter.goaway(makeGoaway());
}

TEST(MoQFiltersTest, SubscriberFilterForwardsEveryMethod) {
  auto downstream =
      std::make_shared<testing::StrictMock<MockGoawaySubscriber>>();
  SubscriberFilter filter(downstream);

  auto callback = std::make_shared<MockPublishNamespaceCallback>();
  EXPECT_CALL(
      *downstream,
      publishNamespace(
          Field(&PublishNamespace::requestID, kRequestID), Eq(callback)))
      .WillOnce(
          [](auto, auto)
              -> folly::coro::movable_task<Subscriber::PublishNamespaceResult> {
            co_return folly::makeUnexpected(PublishNamespaceError{});
          });
  PublishNamespace pubNs;
  pubNs.requestID = kRequestID;
  EXPECT_TRUE(
      folly::coro::blockingWait(filter.publishNamespace(pubNs, callback))
          .hasError());

  auto handle = std::make_shared<MockSubscriptionHandle>(SubscribeOk{});
  EXPECT_CALL(
      *downstream,
      publish(Field(&PublishRequest::requestID, kRequestID), Eq(handle)))
      .WillOnce(Return(folly::makeUnexpected(PublishError{})));
  PublishRequest pub;
  pub.requestID = kRequestID;
  EXPECT_TRUE(filter.publish(pub, handle).hasError());

  EXPECT_CALL(*downstream, goaway(goawayMatcher()));
  filter.goaway(makeGoaway());
}

TEST(MoQFiltersTest, SubscriptionHandleFilterForwardsEveryMethod) {
  SubscribeOk ok;
  ok.requestID = kRequestID;
  auto downstream =
      std::make_shared<testing::StrictMock<MockCancelFillHandle>>(ok);
  SubscriptionHandleFilter filter(downstream);

  EXPECT_TRUE(filter.hasSubscribeOk());
  EXPECT_EQ(filter.subscribeOk().requestID, kRequestID);
  EXPECT_CALL(*downstream, unsubscribe(kCode));
  filter.unsubscribe(kCode);
  EXPECT_CALL(*downstream, cancelFill(RequestID{9}, kCode));
  filter.cancelFill(RequestID{9}, kCode);
  EXPECT_CALL(*downstream, requestUpdateCalled(requestUpdateMatcher()));
  EXPECT_CALL(*downstream, requestUpdateResult()).WillOnce(Return(requestOk()));
  EXPECT_TRUE(
      folly::coro::blockingWait(filter.requestUpdate(makeRequestUpdate())));
}

TEST(MoQFiltersTest, FetchHandleFilterForwardsEveryMethod) {
  FetchOk ok;
  ok.requestID = kRequestID;
  auto downstream = std::make_shared<testing::StrictMock<MockFetchHandle>>(ok);
  FetchHandleFilter filter(downstream);

  EXPECT_EQ(filter.fetchOk().requestID, kRequestID);
  EXPECT_CALL(*downstream, fetchCancel(kCode));
  filter.fetchCancel(kCode);
  EXPECT_CALL(*downstream, requestUpdateCalled(requestUpdateMatcher()));
  EXPECT_CALL(*downstream, requestUpdateResult()).WillOnce(Return(requestOk()));
  EXPECT_TRUE(
      folly::coro::blockingWait(filter.requestUpdate(makeRequestUpdate())));
}

TEST(MoQFiltersTest, SubscribeNamespaceHandleFilterForwardsEveryMethod) {
  SubscribeNamespaceOk ok;
  ok.requestID = kRequestID;
  auto downstream =
      std::make_shared<testing::StrictMock<MockSubscribeNamespaceHandle>>(ok);
  SubscribeNamespaceHandleFilter filter(downstream);

  EXPECT_EQ(filter.subscribeNamespaceOk().requestID, kRequestID);
  EXPECT_CALL(*downstream, unsubscribeNamespace(kCode));
  filter.unsubscribeNamespace(kCode);
  EXPECT_CALL(*downstream, requestUpdateCalled(requestUpdateMatcher()));
  EXPECT_CALL(*downstream, requestUpdateResult()).WillOnce(Return(requestOk()));
  EXPECT_TRUE(
      folly::coro::blockingWait(filter.requestUpdate(makeRequestUpdate())));
}

TEST(MoQFiltersTest, NamespacePublishHandleFilterForwardsEveryMethod) {
  auto downstream =
      std::make_shared<testing::StrictMock<MockNamespaceParamsHandle>>();
  NamespacePublishHandleFilter filter(downstream);
  const TrackNamespace suffix{{"a", "b"}};

  Namespace ns;
  ns.trackNamespaceSuffix = suffix;
  EXPECT_CALL(
      *downstream,
      namespaceMsg(
          testing::Matcher<const Namespace&>(
              Field(&Namespace::trackNamespaceSuffix, suffix))));
  filter.namespaceMsg(ns);
  EXPECT_CALL(
      *downstream,
      namespaceMsg(testing::Matcher<const TrackNamespace&>(suffix)));
  filter.namespaceMsg(suffix);
  EXPECT_CALL(*downstream, namespaceDoneMsg(suffix));
  filter.namespaceDoneMsg(suffix);
  EXPECT_CALL(*downstream, subscribeNamespaceDone(Optional(kCode)));
  filter.subscribeNamespaceDone(kCode);
}

TEST(MoQFiltersTest, SubscribeTracksHandleFilterForwardsEveryMethod) {
  SubscribeTracksOk ok;
  ok.requestID = kRequestID;
  auto downstream =
      std::make_shared<testing::StrictMock<MockSubscribeTracksHandle>>(ok);
  SubscribeTracksHandleFilter filter(downstream);

  EXPECT_EQ(filter.subscribeTracksOk().requestID, kRequestID);
  EXPECT_CALL(*downstream, unsubscribeTracks(kCode));
  filter.unsubscribeTracks(kCode);
  EXPECT_CALL(*downstream, requestUpdateCalled(requestUpdateMatcher()));
  EXPECT_CALL(*downstream, requestUpdateResult()).WillOnce(Return(requestOk()));
  EXPECT_TRUE(
      folly::coro::blockingWait(filter.requestUpdate(makeRequestUpdate())));
}

TEST(MoQFiltersTest, TracksPublishHandleFilterForwardsEveryMethod) {
  auto downstream =
      std::make_shared<testing::StrictMock<MockTracksPublishHandle>>();
  TracksPublishHandleFilter filter(downstream);
  const TrackNamespace suffix{{"a"}};

  EXPECT_CALL(*downstream, publishBlocked(suffix, "track"));
  filter.publishBlocked(suffix, "track");
  EXPECT_CALL(*downstream, subscribeTracksDone(Optional(kCode)));
  filter.subscribeTracksDone(kCode);
}

TEST(MoQFiltersTest, PublishNamespaceHandleFilterForwardsEveryMethod) {
  PublishNamespaceOk ok;
  ok.requestID = kRequestID;
  auto downstream =
      std::make_shared<testing::StrictMock<MockPublishNamespaceHandle>>(ok);
  PublishNamespaceHandleFilter filter(downstream);

  EXPECT_EQ(filter.publishNamespaceOk().requestID, kRequestID);
  EXPECT_CALL(*downstream, publishNamespaceDone(kCode));
  filter.publishNamespaceDone(kCode);
  EXPECT_CALL(*downstream, requestUpdateCalled(requestUpdateMatcher()));
  EXPECT_CALL(*downstream, requestUpdateResult()).WillOnce(Return(requestOk()));
  EXPECT_TRUE(
      folly::coro::blockingWait(filter.requestUpdate(makeRequestUpdate())));
}

TEST(MoQFiltersTest, PublishNamespaceCallbackFilterForwardsCancel) {
  auto downstream =
      std::make_shared<testing::StrictMock<MockPublishNamespaceCallback>>();
  PublishNamespaceCallbackFilter filter(downstream);

  EXPECT_CALL(*downstream, publishNamespaceCancel(Optional(kCode)));
  filter.publishNamespaceCancel(kCode);
  EXPECT_CALL(*downstream, publishNamespaceCancel(Eq(std::nullopt)));
  filter.publishNamespaceCancel();
}
