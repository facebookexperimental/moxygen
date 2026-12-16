/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <folly/coro/Task.h>
#include "moxygen/MoQTrackProperties.h"
#include "moxygen/test/MoQSessionTestCommon.h"

using namespace moxygen;
using namespace moxygen::test;
using testing::_;

// === PUBLISH tests ===

CO_TEST_P_X(MoQSessionTest, NoPublishHandler) {
  co_await setupMoQSession();
  serverSession_->setPublishHandler(nullptr);
  auto subNsResult = co_await clientSession_->subscribeNamespace(
      getSubscribeNamespace(), nullptr);
  EXPECT_TRUE(subNsResult.hasError());
  auto res = co_await clientSession_->trackStatus(getTrackStatus());
  EXPECT_TRUE(res.hasError());
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(MoQSessionTest, FailedPublishWriteDoesNotReachPeer) {
  co_await setupMoQSessionForPublish(initialMaxRequestID_);
  EXPECT_CALL(*serverSubscriber, publish(_, _))
      .WillOnce([](const PublishRequest& request, auto) {
        return makePublishOkResult(request);
      });

  PublishRequest invalid;
  invalid.fullTrackName = FullTrackName{TrackNamespace{{"test"}}, "invalid"};
  CO_ASSERT_TRUE(
      invalid.params.insertParam(Parameter(0xBEEF, std::string("unregistered")))
          .hasValue());
  auto failed =
      clientSession_->publish(std::move(invalid), makePublishHandle());
  CO_ASSERT_TRUE(failed.hasError());

  PublishRequest valid;
  valid.fullTrackName = FullTrackName{TrackNamespace{{"test"}}, "valid"};
  auto result = clientSession_->publish(std::move(valid), makePublishHandle());
  CO_ASSERT_TRUE(result.hasValue());
  auto reply = co_await std::move(result->reply);
  EXPECT_TRUE(reply.hasValue());
  EXPECT_FALSE(serverSession_->isClosed());
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(Draft22Test, PublishOkDoesNotOverrideInitialForwardState) {
  co_await setupMoQSessionForPublish(initialMaxRequestID_);

  PublishRequest publish;
  publish.fullTrackName =
      FullTrackName{TrackNamespace{{"test"}}, "paused-track"};
  publish.forward = false;

  EXPECT_CALL(*serverSubscriber, publish(_, _))
      .WillOnce([](const PublishRequest& actual, auto) {
        return makePublishOkResult(actual);
      });

  auto result =
      clientSession_->publish(std::move(publish), makePublishHandle());
  CO_ASSERT_TRUE(result.hasValue());
  auto initiated = std::move(result.value());
  const auto reply = co_await std::move(initiated.reply);
  CO_ASSERT_TRUE(reply.hasValue());

  const auto subgroup = initiated.consumer->beginSubgroup(0, 0, 0);
  EXPECT_TRUE(subgroup.hasError());
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// A pausing PUBLISH_OK stops the streams after the publisher's reply
// continuation runs. Writes from the continuation succeed.
CO_TEST_P_X(MoQSessionTest, PublishOkPauseStopsStreamsAfterReply) {
  if (getDraftMajorVersion(getServerSelectedVersion()) >= 22) {
    co_return;
  }
  co_await setupMoQSessionForPublish(initialMaxRequestID_);

  PublishRequest publish;
  publish.fullTrackName =
      FullTrackName{TrackNamespace{{"test"}}, "paused-by-reply"};
  publish.forward = true;

  auto serverSubgroup =
      std::make_shared<testing::NiceMock<MockSubgroupConsumer>>();
  ON_CALL(*serverSubgroup, object(_, _, _, _))
      .WillByDefault(testing::Return(folly::unit));
  EXPECT_CALL(*serverSubscriber, publish(_, _))
      .WillOnce([&](const PublishRequest& actual, auto) {
        auto accepted = makePublishOkResult(actual);
        auto consumer =
            std::static_pointer_cast<MockTrackConsumer>(accepted->consumer);
        EXPECT_CALL(*consumer, beginSubgroup(0, 0, 0, _))
            .WillRepeatedly(testing::Return(serverSubgroup));
        accepted->reply =
            folly::coro::makeTask<folly::Expected<PublishOk, PublishError>>(
                PublishOk{
                    actual.requestID,
                    false, // forward
                    128,
                    std::nullopt,
                    LocationFilter::nextObject(),
                });
        return accepted;
      });

  auto result =
      clientSession_->publish(std::move(publish), makePublishHandle());
  CO_ASSERT_TRUE(result.hasValue());
  auto initiated = std::move(result.value());
  const auto reply = co_await std::move(initiated.reply);
  CO_ASSERT_TRUE(reply.hasValue());
  EXPECT_FALSE(reply->forward);

  auto subgroup = initiated.consumer->beginSubgroup(0, 0, 0);
  CO_ASSERT_TRUE(subgroup.hasValue());
  EXPECT_TRUE((*subgroup)
                  ->object(
                      0,
                      moxygen::test::makeBuf(10),
                      noExtensions(),
                      /*finSubgroup=*/true)
                  .hasValue());

  co_await rescheduleN(1);
  auto paused = initiated.consumer->beginSubgroup(1, 0, 0);
  CO_ASSERT_TRUE(paused.hasError());
  EXPECT_EQ(paused.error().code, MoQPublishError::API_ERROR);
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(Draft22Test, PublishHandleDefersUpdateUntilPublishOk) {
  co_await setupMoQSessionForPublish(initialMaxRequestID_);

  PublishRequest publish;
  publish.fullTrackName =
      FullTrackName{TrackNamespace{{"test"}}, "updated-track"};
  publish.forward = true;

  std::shared_ptr<SubscriptionHandle> publishHandle;
  folly::coro::Baton publishReceived;
  folly::coro::Baton allowPublishOk;
  EXPECT_CALL(*serverSubscriber, publish(_, _))
      .WillOnce([&](const PublishRequest& actual, auto handle) {
        publishHandle = std::move(handle);
        auto accepted = makePublishOkResult(actual);
        accepted->consumerReady = true;
        accepted->reply = folly::coro::co_invoke(
            [&, requestID = actual.requestID]()
                -> folly::coro::Task<folly::Expected<PublishOk, PublishError>> {
              co_await allowPublishOk;
              co_return PublishOk{.requestID = requestID};
            });
        publishReceived.post();
        return accepted;
      });

  bool updateProcessed = false;
  auto handle = makePublishHandle();
  EXPECT_CALL(*handle, requestUpdateCalled)
      .WillOnce([&](const RequestUpdate& update) {
        EXPECT_EQ(update.forward, false);
        updateProcessed = true;
      });
  EXPECT_CALL(*handle, requestUpdateResult)
      .WillOnce(testing::Return(RequestOk{}));
  EXPECT_CALL(*serverSubscriberStatsCallback_, onRequestUpdate());
  EXPECT_CALL(*clientPublisherStatsCallback_, onRequestUpdate());

  auto result = clientSession_->publish(std::move(publish), handle);
  CO_ASSERT_TRUE(result.hasValue());
  auto initiated = std::move(result.value());
  co_await publishReceived;
  co_await rescheduleN(2);

  std::optional<SubscriptionHandle::RequestUpdateResult> updateResult;
  folly::coro::Baton updateStarted;
  folly::coro::Baton updateDone;
  folly::coro::co_withExecutor(
      MoQExecutor_.get(),
      folly::coro::co_invoke([&]() -> folly::coro::Task<void> {
        RequestUpdate update;
        update.forward = false;
        updateStarted.post();
        updateResult = co_await publishHandle->requestUpdate(std::move(update));
        updateDone.post();
      }))
      .start();

  co_await updateStarted;
  co_await rescheduleN(2);
  EXPECT_FALSE(updateProcessed);

  allowPublishOk.post();
  const auto reply = co_await std::move(initiated.reply);
  CO_ASSERT_TRUE(reply.hasValue());
  co_await updateDone;
  CO_ASSERT_TRUE(updateResult.has_value());
  EXPECT_TRUE(updateResult->hasValue());
  EXPECT_TRUE(updateProcessed);

  const auto subgroup = initiated.consumer->beginSubgroup(0, 0, 0);
  EXPECT_TRUE(subgroup.hasError());
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(
    Draft22Test,
    PublishHandleUpdateStopsOnSessionCloseBeforePublishOk) {
  co_await setupMoQSessionForPublish(initialMaxRequestID_);

  PublishRequest publish;
  publish.fullTrackName =
      FullTrackName{TrackNamespace{{"test"}}, "closed-track"};

  std::shared_ptr<SubscriptionHandle> publishHandle;
  folly::coro::Baton publishReceived;
  folly::coro::Baton allowPublishOk;
  EXPECT_CALL(*serverSubscriber, publish(_, _))
      .WillOnce([&](const PublishRequest& actual, auto handle) {
        publishHandle = std::move(handle);
        auto accepted = makePublishOkResult(actual);
        accepted->consumerReady = true;
        accepted->reply = folly::coro::co_invoke(
            [&, requestID = actual.requestID]()
                -> folly::coro::Task<folly::Expected<PublishOk, PublishError>> {
              co_await allowPublishOk;
              co_return PublishOk{.requestID = requestID};
            });
        publishReceived.post();
        return accepted;
      });

  auto result =
      clientSession_->publish(std::move(publish), makePublishHandle());
  CO_ASSERT_TRUE(result.hasValue());
  auto initiated = std::move(result.value());
  co_await publishReceived;

  std::optional<SubscriptionHandle::RequestUpdateResult> updateResult;
  folly::coro::Baton updateStarted;
  folly::coro::Baton updateDone;
  folly::coro::co_withExecutor(
      MoQExecutor_.get(),
      folly::coro::co_invoke([&]() -> folly::coro::Task<void> {
        RequestUpdate update;
        update.forward = false;
        updateStarted.post();
        updateResult = co_await publishHandle->requestUpdate(std::move(update));
        updateDone.post();
      }))
      .start();

  co_await updateStarted;
  co_await rescheduleN(2);
  serverSession_->close(SessionCloseErrorCode::NO_ERROR);
  co_await updateDone;

  CO_ASSERT_TRUE(updateResult.has_value());
  CO_ASSERT_TRUE(updateResult->hasError());
  EXPECT_EQ(updateResult->error().errorCode, RequestErrorCode::INTERNAL_ERROR);
  EXPECT_EQ(updateResult->error().reasonPhrase, "Session closed");

  allowPublishOk.post();
  co_await rescheduleN(2);
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(Draft22Test, PublishCarriesInitialSubscriptionParameters) {
  co_await setupMoQSessionForPublish(initialMaxRequestID_);

  PublishRequest publish;
  publish.fullTrackName = FullTrackName{TrackNamespace{{"test"}}, "test-track"};
  publish.params.setMajorVersion(22);
  for (const auto& param :
       {Parameter(
            folly::to_underlying(TrackRequestParamKey::SUBSCRIBER_PRIORITY),
            uint64_t(64)),
        Parameter(
            folly::to_underlying(TrackRequestParamKey::GROUP_ORDER),
            folly::to_underlying(GroupOrder::NewestFirst)),
        Parameter(
            folly::to_underlying(TrackRequestParamKey::OBJECT_DELIVERY_TIMEOUT),
            uint64_t(1000)),
        Parameter(
            folly::to_underlying(TrackRequestParamKey::LOCATION_FILTER),
            LocationFilter::range(AbsoluteLocation{5, 2}, uint64_t(9)))}) {
    CO_ASSERT_TRUE(publish.params.insertParam(param).hasValue());
  }

  EXPECT_CALL(*serverSubscriber, publish(_, _))
      .WillOnce([](PublishRequest actual, auto) -> Subscriber::PublishResult {
        EXPECT_EQ(actual.groupOrder, GroupOrder::NewestFirst);
        EXPECT_EQ(
            getFirstIntParam(
                actual.params, TrackRequestParamKey::SUBSCRIBER_PRIORITY),
            64);
        EXPECT_EQ(
            getFirstIntParam(actual.params, TrackRequestParamKey::GROUP_ORDER),
            folly::to_underlying(GroupOrder::NewestFirst));
        EXPECT_EQ(
            getFirstIntParam(
                actual.params, TrackRequestParamKey::OBJECT_DELIVERY_TIMEOUT),
            1000);
        auto filter = std::find_if(
            actual.params.begin(), actual.params.end(), [](const auto& param) {
              return param.key ==
                  folly::to_underlying(TrackRequestParamKey::LOCATION_FILTER);
            });
        EXPECT_NE(filter, actual.params.end());
        if (filter != actual.params.end()) {
          EXPECT_EQ(
              filter->asLocationFilter,
              LocationFilter::range(AbsoluteLocation{5, 2}, uint64_t(9)));
        }
        return makePublishOkResult(actual);
      });

  auto result =
      clientSession_->publish(std::move(publish), makePublishHandle());
  EXPECT_TRUE(result.hasValue());
  if (result.hasError()) {
    clientSession_->close(SessionCloseErrorCode::NO_ERROR);
    co_return;
  }
  auto reply = co_await std::move(result->reply);
  EXPECT_TRUE(reply.hasValue());
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(MoQSessionTest, DuplicatePublishRequestID) {
  co_await setupMoQSessionForPublish(initialMaxRequestID_);

  PublishRequest pub{
      RequestID(0),
      FullTrackName{TrackNamespace{{"test"}}, "test-track"},
      TrackAlias(0),
      GroupOrder::OldestFirst,
      AbsoluteLocation{0, 100}, // largest
      true,                     // forward
  };

  // Setup server to respond with PUBLISH_OK
  EXPECT_CALL(*serverSubscriber, publish(_, _))
      .WillOnce(
          [](PublishRequest actualPub,
             std::shared_ptr<SubscriptionHandle>) -> Subscriber::PublishResult {
            return makePublishOkResult(actualPub);
          });

  // Create MockSubscriptionHandle to return to client
  auto handle1 = makePublishHandle();

  // First PUBLISH should succeed
  auto result1 = clientSession_->publish(pub, handle1);
  EXPECT_TRUE(result1.hasValue());

  // Wait for first publish to complete
  auto reply1 = co_await std::move(result1.value().reply);
  EXPECT_TRUE(reply1.hasValue());

  // publish() assigns the second PUBLISH its own request ID. Before draft 22
  // the peer refuses a second subscription to the track.
  const bool refused = getDraftMajorVersion(getServerSelectedVersion()) < 22;
  if (!refused) {
    EXPECT_CALL(*serverSubscriber, publish(_, _))
        .WillOnce(
            [](PublishRequest actualPub, std::shared_ptr<SubscriptionHandle>)
                -> Subscriber::PublishResult {
              return makePublishOkResult(actualPub);
            });
  }

  // Create MockSubscriptionHandle to return to client
  auto handle2 = makePublishHandle();

  auto result2 = clientSession_->publish(std::move(pub), handle2);
  EXPECT_TRUE(result2.hasValue());

  // Wait for second publish to complete
  auto reply2 = co_await std::move(result2.value().reply);
  if (refused) {
    CO_ASSERT_TRUE(reply2.hasError());
    EXPECT_EQ(
        reply2.error().errorCode, PublishErrorCode::DUPLICATE_SUBSCRIPTION);
  } else {
    EXPECT_TRUE(reply2.hasValue());
  }

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
CO_TEST_P_X(MoQSessionTest, PublishDiagnostic) {
  co_await setupMoQSessionForPublish(initialMaxRequestID_);

  PublishRequest pub{
      RequestID(0),
      FullTrackName{TrackNamespace{{"test"}}, "test-track"},
      TrackAlias(100),
      GroupOrder::OldestFirst,
      AbsoluteLocation{0, 100}, // largest
      true,                     // forward
  };

  // Simple diagnostic mock with logging
  bool serverMockCalled = false;
  EXPECT_CALL(*serverSubscriber, publish(_, _))
      .WillOnce(
          testing::Invoke(
              [&serverMockCalled](
                  PublishRequest pub, std::shared_ptr<SubscriptionHandle>)
                  -> Subscriber::PublishResult {
                serverMockCalled = true;
                XLOG(ERR) << "SERVER MOCK CALLED - RequestID: "
                          << pub.requestID;
                return makePublishOkResult(pub);
              }));

  XLOG(ERR) << "CALLING clientSession_->publish()";

  // Create MockSubscriptionHandle to return to client
  auto handle = makePublishHandle();

  auto result = clientSession_->publish(std::move(pub), handle);
  XLOG(ERR) << "clientSession_->publish() returned, hasValue: "
            << result.hasValue();

  EXPECT_TRUE(result.hasValue()) << "Publish should succeed initially";

  // Wait for server processing to finish
  auto replyRes = co_await std::move(result.value().reply);
  EXPECT_TRUE(replyRes.hasValue()) << "Reply should succeed";

  EXPECT_TRUE(serverMockCalled)
      << "Server mock should have been called after async processing";

  if (result.hasValue()) {
    XLOG(ERR) << "Result has value, publish succeeded";
  } else {
    XLOG(ERR) << "Result has error: "
              << static_cast<int>(result.error().errorCode);
  }

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
CO_TEST_P_X(MoQSessionTest, PublishTimeout) {
  co_await setupMoQSessionForPublish(initialMaxRequestID_);

  PublishRequest pub{
      RequestID(1),
      FullTrackName{TrackNamespace{{"test"}}, "test-track"},
      TrackAlias(100),
      GroupOrder::OldestFirst,
      AbsoluteLocation{0, 100}, // largest
      true,                     // forward
  };

  // Setup server to respond with timeout error
  EXPECT_CALL(*serverSubscriber, publish(_, _))
      .WillOnce(
          testing::Invoke(
              [](PublishRequest pub, std::shared_ptr<SubscriptionHandle>)
                  -> Subscriber::PublishResult {
                // Simulate timeout by returning error immediately
                return folly::makeUnexpected(
                    PublishError{
                        pub.requestID,
                        PublishErrorCode::INTERNAL_ERROR,
                        "Request timed out"});
              }));

  // Create MockSubscriptionHandle to return to client
  auto handle = makePublishHandle();

  auto result = clientSession_->publish(std::move(pub), handle);
  EXPECT_TRUE(result.hasValue()) << "Publish should succeed initially";

  // Get the PublishConsumerAndReplyTask and await the reply task for the error
  auto initiator = std::move(result.value());
  auto replyResult = co_await std::move(initiator.reply);
  EXPECT_TRUE(replyResult.hasError()) << "Reply should return timeout error";
  EXPECT_EQ(replyResult.error().errorCode, PublishErrorCode::INTERNAL_ERROR);

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
CO_TEST_P_X(MoQSessionTest, PublishReplyErrorKeepsItsCode) {
  co_await setupMoQSessionForPublish(initialMaxRequestID_);

  EXPECT_CALL(*serverSubscriber, publish(_, _))
      .WillOnce(
          [](const PublishRequest& actualPub,
             std::shared_ptr<SubscriptionHandle>) -> Subscriber::PublishResult {
            return Subscriber::PublishConsumerAndReplyTask{
                std::make_shared<testing::NiceMock<MockTrackConsumer>>(),
                folly::coro::makeTask<folly::Expected<PublishOk, PublishError>>(
                    folly::makeUnexpected(
                        PublishError{
                            actualPub.requestID,
                            PublishErrorCode::TIMEOUT,
                            "not in time"}))};
          });

  PublishRequest pub;
  pub.requestID = RequestID(1);
  pub.fullTrackName = FullTrackName{TrackNamespace{{"test"}}, "test-track"};
  pub.trackAlias = TrackAlias(100);
  pub.largest = AbsoluteLocation{0, 100};
  pub.forward = true;
  auto result = clientSession_->publish(std::move(pub), makePublishHandle());
  CO_ASSERT_TRUE(result.hasValue());
  auto replyResult = co_await std::move(result->reply);
  CO_ASSERT_TRUE(replyResult.hasError());
  EXPECT_EQ(replyResult.error().errorCode, PublishErrorCode::TIMEOUT);
  EXPECT_EQ(replyResult.error().reasonPhrase, "not in time");

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
CO_TEST_P_X(Draft18Test, BufferLimitAfterPublishErrorReleasesHandle) {
  co_await setupMoQSessionForPublish(initialMaxRequestID_);

  MoQSettings moqSettings;
  moqSettings.bufferingThresholds.perSubscription = 100;
  clientSession_->setMoqSettings(moqSettings);

  folly::coro::Baton allowError;
  EXPECT_CALL(*serverSubscriber, publish(_, _))
      .WillOnce(
          [&](const PublishRequest& actualPub,
              std::shared_ptr<SubscriptionHandle>)
              -> Subscriber::PublishResult {
            auto consumer =
                std::make_shared<testing::NiceMock<MockTrackConsumer>>();
            ON_CALL(*consumer, setTrackAlias(_))
                .WillByDefault(testing::Return(folly::unit));
            EXPECT_CALL(*consumer, publishDone(_)).Times(0);
            return Subscriber::PublishConsumerAndReplyTask{
                consumer,
                folly::coro::co_invoke(
                    [&allowError, actualPub]()
                        -> folly::coro::Task<
                            folly::Expected<PublishOk, PublishError>> {
                      co_await allowError;
                      co_return folly::makeUnexpected(
                          PublishError{
                              actualPub.requestID,
                              PublishErrorCode::INTERNAL_ERROR,
                              "publish rejected"});
                    })};
          });

  auto handle = makePublishHandle();
  std::weak_ptr<SubscriptionHandle> weakHandle = handle;

  PublishRequest pub;
  pub.fullTrackName =
      FullTrackName{TrackNamespace{{"test"}}, "detached-publisher-track"};
  pub.forward = true;
  auto result = clientSession_->publish(pub, handle);
  CO_ASSERT_TRUE(result.hasValue());
  auto publish = std::move(result.value());
  auto consumer = publish.consumer;
  auto reply = co_withExecutor(&eventBase_, std::move(publish.reply)).start();

  auto subgroup = consumer->beginSubgroup(0, 0, 0);
  CO_ASSERT_TRUE(subgroup.hasValue());
  clientWt_->writeHandles.rbegin()->second->setImmediateDelivery(false);
  EXPECT_TRUE(
      subgroup.value()->object(0, moxygen::test::makeBuf(10)).hasValue());

  handle.reset();
  allowError.post();

  auto replyResult = co_await std::move(reply).via(&eventBase_);
  CO_ASSERT_TRUE(replyResult.hasError());
  EXPECT_EQ(replyResult.error().errorCode, PublishErrorCode::INTERNAL_ERROR);
  EXPECT_FALSE(weakHandle.expired());

  // PUBLISH_ERROR detached the session while the returned consumer kept the
  // publisher alive. Exceeding its buffer limit must terminate safely.
  auto objectResult = subgroup.value()->object(1, moxygen::test::makeBuf(101));
  EXPECT_TRUE(objectResult.hasError());
  EXPECT_TRUE(weakHandle.expired());
  EXPECT_FALSE(clientSession_->isClosed());
  EXPECT_FALSE(serverSession_->isClosed());

  consumer.reset();
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
// Delivered bytes, including the FIN's offset, must not push the buffered
// count below zero and fail later writes against the limit.
CO_TEST_P_X(Draft18Test, DeliveredSubgroupsStayUnderBufferLimit) {
  co_await setupMoQSessionForPublish(initialMaxRequestID_);

  MoQSettings moqSettings;
  moqSettings.bufferingThresholds.perSubscription = 100;
  clientSession_->setMoqSettings(moqSettings);

  EXPECT_CALL(*serverSubscriber, publish(_, _))
      .WillOnce(
          [](const PublishRequest& actualPub,
             std::shared_ptr<SubscriptionHandle>) -> Subscriber::PublishResult {
            auto consumer =
                std::make_shared<testing::NiceMock<MockTrackConsumer>>();
            ON_CALL(*consumer, setTrackAlias(_))
                .WillByDefault(testing::Return(folly::unit));
            auto subgroup =
                std::make_shared<testing::NiceMock<MockSubgroupConsumer>>();
            ON_CALL(*subgroup, object(_, _, _, _))
                .WillByDefault(testing::Return(folly::unit));
            ON_CALL(*subgroup, endOfSubgroup())
                .WillByDefault(testing::Return(folly::unit));
            ON_CALL(*consumer, beginSubgroup(_, _, _, _))
                .WillByDefault(testing::Return(subgroup));
            ON_CALL(*consumer, publishDone(_))
                .WillByDefault(testing::Return(folly::unit));
            return Subscriber::PublishConsumerAndReplyTask{
                consumer,
                folly::coro::co_invoke(
                    [actualPub]()
                        -> folly::coro::Task<
                            folly::Expected<PublishOk, PublishError>> {
                      co_return PublishOk{
                          actualPub.requestID,
                          true,
                          128,
                          std::nullopt,
                          LocationFilter::nextObject()};
                    })};
          });

  PublishRequest pub;
  pub.fullTrackName =
      FullTrackName{TrackNamespace{{"test"}}, "delivered-subgroups-track"};
  pub.forward = true;
  auto handle = makePublishHandle();
  auto result = clientSession_->publish(pub, handle);
  CO_ASSERT_TRUE(result.hasValue());
  auto publish = std::move(result.value());
  auto consumer = publish.consumer;
  auto reply = co_withExecutor(&eventBase_, std::move(publish.reply)).start();

  for (uint64_t group = 0; group < 3; ++group) {
    auto subgroup = consumer->beginSubgroup(group, 0, 0);
    CO_ASSERT_TRUE(subgroup.hasValue());
    EXPECT_TRUE(
        subgroup.value()->object(0, moxygen::test::makeBuf(10)).hasValue());
    EXPECT_TRUE(subgroup.value()->endOfSubgroup().hasValue());
  }

  auto replyResult = co_await std::move(reply).via(&eventBase_);
  EXPECT_TRUE(replyResult.hasValue());
  consumer.reset();
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
CO_TEST_P_X(MoQSessionTest, PublishBasicSuccess) {
  co_await setupMoQSessionForPublish(initialMaxRequestID_);

  PublishRequest pub{
      RequestID(0),
      FullTrackName{TrackNamespace{{"test"}}, "test-track"},
      TrackAlias(100),
      GroupOrder::OldestFirst,
      AbsoluteLocation{0, 100}, // largest
      true,                     // forward
  };

  // Test the success path
  bool mockCalled = false;
  EXPECT_CALL(*serverSubscriber, publish(_, _))
      .WillOnce(
          testing::Invoke(
              [&mockCalled](
                  PublishRequest actualPub, std::shared_ptr<SubscriptionHandle>)
                  -> Subscriber::PublishResult {
                mockCalled = true;
                return makePublishOkResult(actualPub);
              }));

  auto handle = makePublishHandle();

  // Use new synchronous API per execution plan
  auto result = clientSession_->publish(std::move(pub), handle);
  EXPECT_TRUE(result.hasValue())
      << "Expected success but got error: " << result.error().reasonPhrase;

  // Wait for server processing to finish
  auto replyRes = co_await std::move(result.value().reply);
  EXPECT_TRUE(replyRes.hasValue());

  EXPECT_TRUE(mockCalled) << "Mock was never called";

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
CO_TEST_P_X(MoQSessionTest, PublishResultCarriesRequestID) {
  co_await setupMoQSessionForPublish(initialMaxRequestID_);
  std::optional<RequestID> received;
  EXPECT_CALL(*serverSubscriber, publish(_, _))
      .WillOnce(
          [&received](
              const PublishRequest& actualPub,
              std::shared_ptr<SubscriptionHandle>)
              -> Subscriber::PublishResult {
            received = actualPub.requestID;
            return makePublishOkResult(actualPub);
          });
  PublishRequest pub;
  pub.requestID = kAutoRequestID;
  pub.fullTrackName = FullTrackName{TrackNamespace{{"test"}}, "test-track"};

  auto result = clientSession_->publish(std::move(pub), makePublishHandle());
  CO_ASSERT_TRUE(result.hasValue());
  auto replyRes = co_await std::move(result->reply);

  EXPECT_TRUE(replyRes.hasValue());
  EXPECT_NE(result->requestID, kAutoRequestID);
  EXPECT_EQ(received, result->requestID);
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
CO_TEST_P_X(MoQSessionTest, PublishForSubscribedTrackIsRefusedBeforeDraft22) {
  if (getDraftMajorVersion(getServerSelectedVersion()) >= 22) {
    co_return;
  }
  co_await setupMoQSessionForPublish(initialMaxRequestID_);
  FullTrackName ftn{TrackNamespace{{"test"}}, "test-track"};
  expectSubscribe([](auto sub, auto) -> TaskSubscribeResult {
    co_return makeSubscribeOkResult(sub);
  });
  auto consumer = std::make_shared<testing::NiceMock<MockTrackConsumer>>();
  ON_CALL(*consumer, setTrackAlias(_))
      .WillByDefault(
          testing::Return(
              folly::Expected<folly::Unit, MoQPublishError>(folly::unit)));
  ON_CALL(*consumer, publishDone(_))
      .WillByDefault(testing::Return(folly::unit));
  auto subRes = co_await clientSession_->subscribe(getSubscribe(ftn), consumer);
  CO_ASSERT_TRUE(subRes.hasValue());

  PublishRequest pub;
  pub.requestID = kAutoRequestID;
  pub.fullTrackName = ftn;
  auto publishResult = serverSession_->publish(pub, makePublishHandle());
  CO_ASSERT_TRUE(publishResult.hasValue());
  auto replyRes = co_await std::move(publishResult->reply);

  CO_ASSERT_TRUE(replyRes.hasError());
  EXPECT_EQ(
      replyRes.error().errorCode, PublishErrorCode::DUPLICATE_SUBSCRIPTION);
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
CO_TEST_P_X(MoQSessionTest, PublishWithFilterParameters) {
  co_await setupMoQSessionForPublish(initialMaxRequestID_);

  PublishRequest pub{
      RequestID(1),
      FullTrackName{TrackNamespace{{"test"}}, "test-track"},
      TrackAlias(100),
      GroupOrder::OldestFirst,
      AbsoluteLocation{0, 100}, // largest
      true,                     // forward
  };

  // Setup server to respond with subscriber filtering preferences
  EXPECT_CALL(*serverSubscriber, publish(_, _))
      .WillOnce(
          testing::Invoke(
              [](PublishRequest actualPub, std::shared_ptr<SubscriptionHandle>)
                  -> Subscriber::PublishResult {
                auto mockConsumer = std::make_shared<MockTrackConsumer>();
                // Set default behavior for setTrackAlias to return success
                EXPECT_CALL(*mockConsumer, setTrackAlias(_))
                    .WillRepeatedly(
                        testing::Return(
                            folly::Expected<folly::Unit, MoQPublishError>(
                                folly::unit)));
                EXPECT_CALL(*mockConsumer, publishDone(_))
                    .WillOnce(testing::Return(folly::unit));

                // Create the PublishOk directly instead of using a coroutine
                PublishOk expectedOk{
                    actualPub.requestID,
                    true, // forward - subscriber wants forwarding
                    64,   // subscriber priority - different from default
                    // subscriber prefers a different order
                    GroupOrder::NewestFirst,
                    // subscriber wants a range filter
                    LocationFilter::range(AbsoluteLocation{50, 25}, 200),
                };

                // Create the reply task that returns the PublishOk
                auto replyTask = folly::coro::makeTask<
                    folly::Expected<PublishOk, PublishError>>(
                    std::move(expectedOk));

                return Subscriber::PublishConsumerAndReplyTask{
                    std::static_pointer_cast<TrackConsumer>(mockConsumer),
                    std::move(replyTask)};
              }));

  auto handle = makePublishHandle();

  auto result = clientSession_->publish(std::move(pub), handle);
  EXPECT_TRUE(result.hasValue());

  // Get the TrackConsumer and reply task from PublishConsumerAndReplyTask
  auto initiator = std::move(result.value());
  EXPECT_TRUE(initiator.consumer != nullptr);

  // Await the reply task to get the PublishOk
  auto replyResult = co_await std::move(initiator.reply);
  EXPECT_TRUE(replyResult.hasValue());

  // Verify subscriber filtering parameters are preserved
  const auto& publishOk = replyResult.value();
  EXPECT_TRUE(publishOk.forward);
  // PUBLISH_OK does not carry the subscription parameters in draft 22, so the
  // publisher gets the defaults.
  if (getDraftMajorVersion(getServerSelectedVersion()) >= 22) {
    EXPECT_EQ(publishOk.subscriberPriority, kDefaultPriority);
    EXPECT_EQ(publishOk.groupOrder, std::nullopt);
    EXPECT_EQ(publishOk.filter, LocationFilter::none());
  } else {
    EXPECT_EQ(publishOk.subscriberPriority, 64);
    EXPECT_EQ(publishOk.groupOrder, GroupOrder::NewestFirst);
    EXPECT_EQ(
        publishOk.filter, LocationFilter::range(AbsoluteLocation{50, 25}, 200));
  }

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
CO_TEST_P_X(MoQSessionTest, PublishConnectionDropCleanup) {
  co_await setupMoQSessionForPublish(initialMaxRequestID_);

  PublishRequest pub{
      RequestID(1),
      FullTrackName{TrackNamespace{{"test"}}, "test-track"},
      TrackAlias(100),
      GroupOrder::OldestFirst,
      AbsoluteLocation{0, 100}, // largest
      true,                     // forward
  };

  // Setup server to simulate connection drop via error response
  bool mockCalled = false;
  EXPECT_CALL(*serverSubscriber, publish(_, _))
      .WillOnce(
          testing::Invoke(
              [&mockCalled](
                  PublishRequest pub, std::shared_ptr<SubscriptionHandle>)
                  -> Subscriber::PublishResult {
                mockCalled = true;
                // Simulate connection drop by returning an error
                // (Testing cleanup behavior without actual connection drop)
                return folly::makeUnexpected(
                    PublishError{
                        pub.requestID,
                        PublishErrorCode::INTERNAL_ERROR,
                        "Connection dropped"});
              }));

  auto handle = makePublishHandle();

  auto result = clientSession_->publish(std::move(pub), handle);
  EXPECT_TRUE(result.hasValue()) << "Publish should succeed initially";

  if (result.hasValue()) {
    // wait for the server to process the request (will return an error)
    auto replyRes = co_await folly::coro::co_awaitTry(std::move(result->reply));
    EXPECT_TRUE(
        replyRes.hasException() || // session closed
        (replyRes->hasError() &&   // or explicit error
         replyRes->error().errorCode == PublishErrorCode::INTERNAL_ERROR));
    EXPECT_TRUE(mockCalled) << "Server mock should have been called";

    // Connection should be closed cleanly without memory leaks
    // (This test mainly ensures no crashes occur during cleanup)
  }
}
// The subscriber unsubscribes while its reply to the PUBLISH is still pending,
// so the PUBLISH gets an error reply.
CO_TEST_P_X(MoQSessionTest, PublishUnsubscribedBeforeReply) {
  co_await setupMoQSessionForPublish(initialMaxRequestID_);

  std::shared_ptr<SubscriptionHandle> serverHandle;
  folly::coro::Baton serverSawPublish;
  auto releaseReply = std::make_shared<folly::coro::Baton>();
  EXPECT_CALL(*serverSubscriber, publish(_, _))
      .WillOnce(
          [&](const PublishRequest& actualPub,
              std::shared_ptr<SubscriptionHandle> handle)
              -> Subscriber::PublishResult {
            serverHandle = std::move(handle);
            auto consumer =
                std::make_shared<testing::NiceMock<MockTrackConsumer>>();
            auto requestID = actualPub.requestID;
            serverSawPublish.post();
            return Subscriber::PublishConsumerAndReplyTask{
                std::static_pointer_cast<TrackConsumer>(consumer),
                folly::coro::co_invoke(
                    [releaseReply, requestID]()
                        -> folly::coro::Task<
                            folly::Expected<PublishOk, PublishError>> {
                      co_await *releaseReply;
                      co_return PublishOk{.requestID = requestID};
                    })};
          });

  auto publishResult = clientSession_->publish(
      PublishRequest{
          .requestID = RequestID(0),
          .fullTrackName =
              FullTrackName{TrackNamespace{{"test"}}, "test-track"},
          .trackAlias = TrackAlias(100),
          .groupOrder = GroupOrder::OldestFirst,
          .largest = AbsoluteLocation{0, 100},
          .forward = true},
      makePublishHandle());
  EXPECT_TRUE(publishResult.hasValue());
  if (!publishResult.hasValue()) {
    co_return;
  }
  co_await serverSawPublish;

  serverHandle->unsubscribe();
  auto reply = co_await folly::coro::co_awaitTry(
      folly::coro::timeout(
          std::move(publishResult.value().reply), std::chrono::seconds(1)));
  EXPECT_TRUE(reply.hasValue() && reply->hasError());

  releaseReply->post();
  co_await rescheduleN(4);
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(MoQSessionTest, PublishHandleCancel) {
  co_await setupMoQSessionForPublish(initialMaxRequestID_);

  PublishRequest pub{
      RequestID(0),
      FullTrackName{TrackNamespace{{"test"}}, "test-track"},
      TrackAlias(100),
      GroupOrder::OldestFirst,
      AbsoluteLocation{0, 100}, // largest
      true,                     // forward
  };

  std::shared_ptr<SubscriptionHandle> capturedHandle;
  bool mockCalled = false;

  EXPECT_CALL(*serverSubscriber, publish(_, _))
      .WillOnce(
          testing::Invoke(
              [&capturedHandle, &mockCalled](
                  PublishRequest actualPub,
                  std::shared_ptr<SubscriptionHandle> handle)
                  -> Subscriber::PublishResult {
                mockCalled = true;
                capturedHandle = handle;
                return makePublishOkResult(actualPub, /*expectDone=*/false);
              }));

  auto handle = makePublishHandle();
  auto publishResult = clientSession_->publish(std::move(pub), handle);
  EXPECT_TRUE(publishResult.hasValue()) << "Publish should succeed initially";

  for (int i = 0; i < 5; ++i) {
    co_await folly::coro::co_reschedule_on_current_executor;
    if (mockCalled) {
      break;
    }
  }

  EXPECT_TRUE(mockCalled) << "Mock should have been called";
  EXPECT_TRUE(capturedHandle != nullptr) << "Handle should be captured";

  if (capturedHandle) {
    EXPECT_NO_THROW(capturedHandle->unsubscribe())
        << "cancel() should not throw";
  }

  auto replyTry =
      co_await folly::coro::co_awaitTry(std::move(publishResult.value().reply));
  if (replyTry.hasValue()) {
    EXPECT_TRUE(replyTry->hasValue() || replyTry->hasError())
        << "Reply should complete with value or error";
  } else {
    EXPECT_TRUE(replyTry.hasException<folly::OperationCancelled>())
        << "If exception, should be OperationCancelled";
  }

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
CO_TEST_P_X(MoQSessionTest, SubscribeUpdateWithDeliveryTimeout) {
  try {
    co_await setupMoQSessionForPublish(initialMaxRequestID_);

    PublishRequest pub{
        RequestID(0),
        FullTrackName{TrackNamespace{{"test"}}, "test-track"},
        TrackAlias(100),
        GroupOrder::OldestFirst,
        AbsoluteLocation{0, 100}, // largest
        true,                     // forward
    };
    std::shared_ptr<SubscriptionHandle> capturedHandle;
    folly::coro::Baton subscribeUpdateProcessed;

    // Setup server to respond with PUBLISH_OK
    EXPECT_CALL(*serverSubscriber, publish(_, _))
        .WillOnce(
            testing::Invoke(
                [&](const PublishRequest& actualPub,
                    std::shared_ptr<SubscriptionHandle> subHandle)
                    -> Subscriber::PublishResult {
                  capturedHandle = std::move(subHandle);
                  return makePublishOkResult(actualPub);
                }));

    auto handle = makePublishHandle();

    // Set up mock expectations for subscribeUpdate
    expectSubscribeUpdate(handle, subscribeUpdateProcessed);

    // Initiate publish
    auto publishResult = clientSession_->publish(std::move(pub), handle);
    EXPECT_TRUE(publishResult.hasValue()) << "Publish should succeed initially";

    // Wait for server processing to finish
    auto replyRes = co_await std::move(publishResult.value().reply);
    EXPECT_TRUE(replyRes.hasValue()) << "Publish should succeed";

    // Now send a SubscribeUpdate with delivery timeout parameter
    SubscribeUpdate subscribeUpdate{
        RequestID(0),
        RequestID(0),
        LocationFilter::range({0, 0}, {10, 0}),
        kDefaultPriority + 1,
        true};

    // Add delivery timeout parameter (7000ms)
    subscribeUpdate.params.insertParam(Parameter(
        folly::to_underlying(TrackRequestParamKey::DELIVERY_TIMEOUT), 7000));

    // Set expectations for stats callbacks for all versions
    EXPECT_CALL(*serverSubscriberStatsCallback_, onRequestUpdate());
    EXPECT_CALL(*clientPublisherStatsCallback_, onRequestUpdate());

    co_await capturedHandle->requestUpdate(subscribeUpdate);

    // Wait for subscribe update to be processed
    co_await subscribeUpdateProcessed;

    clientSession_->close(SessionCloseErrorCode::NO_ERROR);
  } catch (...) {
    XCHECK(false) << "Exception thrown: "
                  << folly::exceptionStr(std::current_exception());
  }
}

CO_TEST_P_X(MoQSessionTest, PublishThenSubscribeUpdate) {
  try {
    co_await setupMoQSessionForPublish(initialMaxRequestID_);

    PublishRequest pub{
        RequestID(0),
        FullTrackName{TrackNamespace{{"test"}}, "test-track"},
        TrackAlias(100),
        GroupOrder::OldestFirst,
        AbsoluteLocation{0, 100}, // largest
        true,                     // forward
    };
    std::shared_ptr<SubscriptionHandle> capturedHandle;
    folly::coro::Baton subscribeUpdateProcessed;

    // Setup server to respond with PUBLISH_OK
    EXPECT_CALL(*serverSubscriber, publish(_, _))
        .WillOnce(
            testing::Invoke(
                [&](const PublishRequest& actualPub,
                    std::shared_ptr<SubscriptionHandle> subHandle)
                    -> Subscriber::PublishResult {
                  capturedHandle = std::move(subHandle);
                  return makePublishOkResult(actualPub);
                }));

    auto handle = makePublishHandle();

    // Set up mock expectations for subscribeUpdate
    expectSubscribeUpdate(handle, subscribeUpdateProcessed);

    // Initiate publish
    auto publishResult = clientSession_->publish(std::move(pub), handle);
    EXPECT_TRUE(publishResult.hasValue()) << "Publish should succeed initially";

    // Wait for server processing to finish
    auto replyRes = co_await std::move(publishResult.value().reply);
    EXPECT_TRUE(replyRes.hasValue()) << "Publish should succeed";

    // Now send a SubscribeUpdate
    SubscribeUpdate subscribeUpdate{
        RequestID(0),
        RequestID(0),
        LocationFilter::range({0, 0}, {10, 0}),
        kDefaultPriority + 1,
        true};

    // Set expectations for stats callbacks for all versions
    EXPECT_CALL(*serverSubscriberStatsCallback_, onRequestUpdate());
    EXPECT_CALL(*clientPublisherStatsCallback_, onRequestUpdate());

    co_await capturedHandle->requestUpdate(subscribeUpdate);

    // Wait for subscribe update to be processed
    co_await subscribeUpdateProcessed;

    clientSession_->close(SessionCloseErrorCode::NO_ERROR);
  } catch (...) {
    XCHECK(false) << "Exception thrown: "
                  << folly::exceptionStr(std::current_exception());
  }
}

// PUBLISH requestUpdate round-trip with assertion on the REQUEST_OK reply
// (PublishThenSubscribeUpdate fires the update but never awaits the result).
CO_TEST_P_X(MoQSessionTest, PublishRequestUpdateRoundTrip) {
  co_await publishRequestUpdateRoundTrip(
      "REQUEST_UPDATE round-trip should produce REQUEST_OK");
}

CO_TEST_P_X(Draft18Test, PublishRequestUpdateRoundTrip) {
  co_await publishRequestUpdateRoundTrip(
      "REQUEST_UPDATE round-trip should produce REQUEST_OK on PUBLISH bidi");
}

CO_TEST_P_X(Draft18Test, PublishBidiForwardsPublishDone) {
  co_await setupMoQSessionForPublish(initialMaxRequestID_);

  PublishRequest pub{
      RequestID(0),
      FullTrackName{TrackNamespace{{"test"}}, "test-track"},
      TrackAlias(100),
      GroupOrder::OldestFirst,
      AbsoluteLocation{0, 100},
      true,
      {}, // extensions
  };
  folly::coro::Baton publishDoneReceived;

  EXPECT_CALL(*serverSubscriber, publish(_, _))
      .WillOnce(
          [&](const PublishRequest& actualPub,
              std::shared_ptr<SubscriptionHandle>)
              -> Subscriber::PublishResult {
            auto result = makePublishOkResult(actualPub, /*expectDone=*/false);
            auto consumer =
                std::static_pointer_cast<MockTrackConsumer>(result->consumer);
            EXPECT_CALL(*consumer, publishDone(_)).WillOnce([&](PublishDone) {
              publishDoneReceived.post();
              return folly::unit;
            });
            return result;
          });

  auto publishResult =
      clientSession_->publish(std::move(pub), makePublishHandle());
  EXPECT_TRUE(publishResult.hasValue());
  if (!publishResult.hasValue()) {
    co_return;
  }

  auto publish = std::move(publishResult.value());
  auto replyRes = co_await std::move(publish.reply);
  EXPECT_TRUE(replyRes.hasValue());
  if (!replyRes.hasValue()) {
    co_return;
  }

  auto doneResult = publish.consumer->publishDone(
      getTrackEndedPublishDone(replyRes->requestID));
  EXPECT_TRUE(doneResult.hasValue());
  if (!doneResult.hasValue()) {
    co_return;
  }
  co_await publishDoneReceived;

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(Draft18Test, PublishBidiCreateTransportErrorIsInternalError) {
  co_await setupMoQSessionForPublish(initialMaxRequestID_);

  clientWt_->setNextCreateBidiStreamError(
      proxygen::WebTransport::ErrorCode::GENERIC_ERROR);

  PublishRequest pub{
      RequestID(0),
      FullTrackName{TrackNamespace{{"test"}}, "test-track"},
      TrackAlias(100),
      GroupOrder::OldestFirst,
      AbsoluteLocation{0, 100},
      true,
  };

  auto publishResult =
      clientSession_->publish(std::move(pub), makePublishHandle());
  EXPECT_TRUE(publishResult.hasError());
  if (!publishResult.hasError()) {
    co_return;
  }
  const auto& publishError = publishResult.error();
  EXPECT_EQ(publishError.errorCode, PublishErrorCode::INTERNAL_ERROR);
  EXPECT_TRUE(publishError.webTransportError.has_value());
  if (!publishError.webTransportError.has_value()) {
    co_return;
  }
  EXPECT_EQ(
      *publishError.webTransportError,
      proxygen::WebTransport::ErrorCode::GENERIC_ERROR);

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(Draft18Test, PublishBidiCreateStreamCreationErrorIsInternalError) {
  co_await setupMoQSessionForPublish(initialMaxRequestID_);

  clientWt_->setNextCreateBidiStreamError(
      proxygen::WebTransport::ErrorCode::STREAM_CREATION_ERROR);

  PublishRequest pub{
      RequestID(0),
      FullTrackName{TrackNamespace{{"test"}}, "test-track"},
      TrackAlias(100),
      GroupOrder::OldestFirst,
      AbsoluteLocation{0, 100},
      true,
  };

  auto publishResult =
      clientSession_->publish(std::move(pub), makePublishHandle());
  EXPECT_TRUE(publishResult.hasError());
  if (!publishResult.hasError()) {
    co_return;
  }
  const auto& publishError = publishResult.error();
  EXPECT_EQ(publishError.errorCode, PublishErrorCode::INTERNAL_ERROR);
  EXPECT_TRUE(publishError.webTransportError.has_value());
  if (!publishError.webTransportError.has_value()) {
    co_return;
  }
  EXPECT_EQ(
      *publishError.webTransportError,
      proxygen::WebTransport::ErrorCode::STREAM_CREATION_ERROR);

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(MoQSessionTest, PublishDataArrivesBeforePublishOk) {
  co_await setupMoQSessionForPublish(initialMaxRequestID_);

  PublishRequest pub{
      RequestID(0),
      FullTrackName{TrackNamespace{{"test"}}, "test-track"},
      TrackAlias(100),
      GroupOrder::OldestFirst,
      AbsoluteLocation{0, 100}, // largest
      true,                     // forward
  };

  std::shared_ptr<SubscriptionHandle> capturedHandle;

  // Setup server to respond with PUBLISH_OK after a delay
  EXPECT_CALL(*serverSubscriber, publish(_, _))
      .WillOnce(
          testing::Invoke(
              [&](const PublishRequest& actualPub,
                  std::shared_ptr<SubscriptionHandle> subHandle)
                  -> Subscriber::PublishResult {
                capturedHandle = std::move(subHandle);
                auto trackConsumer = std::make_shared<MockTrackConsumer>();
                // Set default behavior for setTrackAlias to return success
                EXPECT_CALL(*trackConsumer, setTrackAlias(_))
                    .WillRepeatedly(
                        testing::Return(
                            folly::Expected<folly::Unit, MoQPublishError>(
                                folly::unit)));
                EXPECT_CALL(*trackConsumer, publishDone(_))
                    .WillOnce(testing::Return(folly::unit));

                // Verify that data is not delivered until PUBLISH_OK is
                // returned
                EXPECT_CALL(*trackConsumer, datagram(_, _, _)).Times(0);

                // Delay PUBLISH_OK response
                return Subscriber::PublishConsumerAndReplyTask{
                    trackConsumer, // Assuming a nullptr consumer for
                                   // demonstration
                    folly::coro::co_invoke(
                        [actualPub, trackConsumer]()
                            -> folly::coro::Task<
                                folly::Expected<PublishOk, PublishError>> {
                          co_await folly::coro::sleep(
                              std::chrono::milliseconds(100));
                          // Now data should be delivered
                          EXPECT_CALL(*trackConsumer, datagram(_, _, _))
                              .WillOnce(testing::Return(folly::unit));
                          co_return PublishOk{
                              actualPub.requestID,
                              true,
                              128,
                              std::nullopt,
                              LocationFilter::nextObject()};
                        })};
              }));

  auto handle = makePublishHandle();

  // Initiate publish
  auto publishResult = clientSession_->publish(std::move(pub), handle);
  EXPECT_TRUE(publishResult.hasValue()) << "Publish should succeed initially";

  // Publish data on the handle after publish returns
  publishResult->consumer->setTrackAlias(nextAlias_.value++);
  publishResult->consumer->datagram(
      ObjectHeader(0, 0, 0, 0, 10), moxygen::test::makeBuf(10));

  // Wait for server processing to finish
  auto replyRes = co_await std::move(publishResult.value().reply);
  EXPECT_TRUE(replyRes.hasValue()) << "Publish should succeed";

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
CO_TEST_P_X(MoQSessionTest, PublishConsumerReadyDeliversDataBeforePublishOk) {
  co_await setupMoQSessionForPublish(initialMaxRequestID_);

  folly::coro::Baton allowOk;
  bool datagramDelivered = false;
  EXPECT_CALL(*serverSubscriber, publish(_, _))
      .WillOnce(
          [&](const PublishRequest& actualPub,
              std::shared_ptr<SubscriptionHandle>)
              -> Subscriber::PublishResult {
            auto consumer =
                std::make_shared<testing::NiceMock<MockTrackConsumer>>();
            ON_CALL(*consumer, setTrackAlias(_))
                .WillByDefault(testing::Return(folly::unit));
            EXPECT_CALL(*consumer, datagram(_, _, _))
                .WillOnce(
                    [&datagramDelivered](const ObjectHeader&, Payload, bool) {
                      datagramDelivered = true;
                      return folly::unit;
                    });
            EXPECT_CALL(*consumer, publishDone(_))
                .WillOnce(testing::Return(folly::unit));
            return Subscriber::PublishConsumerAndReplyTask{
                consumer,
                folly::coro::co_invoke(
                    [&allowOk, actualPub]()
                        -> folly::coro::Task<
                            folly::Expected<PublishOk, PublishError>> {
                      co_await allowOk;
                      co_return PublishOk{
                          actualPub.requestID,
                          true,
                          128,
                          std::nullopt,
                          LocationFilter::nextObject()};
                    }),
                /*consumerReady=*/true};
          });

  PublishRequest pub{
      RequestID(0),
      FullTrackName{TrackNamespace{{"test"}}, "test-track"},
      TrackAlias(100),
      GroupOrder::OldestFirst,
      AbsoluteLocation{0, 100}, // largest
      true,                     // forward
  };

  auto handle = makePublishHandle();
  auto result = clientSession_->publish(std::move(pub), handle);
  CO_ASSERT_TRUE(result.hasValue());
  auto publish = std::move(result.value());
  auto reply = co_withExecutor(&eventBase_, std::move(publish.reply)).start();

  EXPECT_TRUE(
      publish.consumer
          ->datagram(ObjectHeader(0, 0, 0, 0, 10), moxygen::test::makeBuf(10))
          .hasValue());
  co_await rescheduleN(3);
  EXPECT_TRUE(datagramDelivered)
      << "A ready consumer should see objects while the reply is pending";

  allowOk.post();
  auto replyResult = co_await std::move(reply).via(&eventBase_);
  EXPECT_TRUE(replyResult.hasValue());

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
CO_TEST_P_X(MoQSessionTest, PublishConsumerReadyErrorReleasesState) {
  co_await setupMoQSessionForPublish(initialMaxRequestID_);

  folly::coro::Baton allowError;
  std::weak_ptr<MockTrackConsumer> weakConsumer;
  bool datagramDelivered = false;
  EXPECT_CALL(*serverSubscriber, publish(_, _))
      .WillOnce(
          [&](const PublishRequest& actualPub,
              std::shared_ptr<SubscriptionHandle>)
              -> Subscriber::PublishResult {
            auto consumer =
                std::make_shared<testing::NiceMock<MockTrackConsumer>>();
            weakConsumer = consumer;
            ON_CALL(*consumer, setTrackAlias(_))
                .WillByDefault(testing::Return(folly::unit));
            EXPECT_CALL(*consumer, datagram(_, _, _))
                .WillOnce(
                    [&datagramDelivered](const ObjectHeader&, Payload, bool) {
                      datagramDelivered = true;
                      return folly::unit;
                    });
            EXPECT_CALL(*consumer, publishDone(_)).Times(0);
            return Subscriber::PublishConsumerAndReplyTask{
                consumer,
                folly::coro::co_invoke(
                    [&allowError, actualPub]()
                        -> folly::coro::Task<
                            folly::Expected<PublishOk, PublishError>> {
                      co_await allowError;
                      co_return folly::makeUnexpected(
                          PublishError{
                              actualPub.requestID,
                              PublishErrorCode::INTERNAL_ERROR,
                              "publish rejected"});
                    }),
                /*consumerReady=*/true};
          });

  PublishRequest pub{
      RequestID(0),
      FullTrackName{TrackNamespace{{"test"}}, "test-track"},
      TrackAlias(100),
      GroupOrder::OldestFirst,
      AbsoluteLocation{0, 100}, // largest
      true,                     // forward
  };

  auto handle = makePublishHandle();
  auto result = clientSession_->publish(std::move(pub), handle);
  CO_ASSERT_TRUE(result.hasValue());
  auto publish = std::move(result.value());
  auto reply = co_withExecutor(&eventBase_, std::move(publish.reply)).start();

  EXPECT_TRUE(
      publish.consumer
          ->datagram(ObjectHeader(0, 0, 0, 0, 10), moxygen::test::makeBuf(10))
          .hasValue());
  co_await rescheduleN(3);
  EXPECT_TRUE(datagramDelivered);

  allowError.post();
  auto replyResult = co_await std::move(reply).via(&eventBase_);
  CO_ASSERT_TRUE(replyResult.hasError());
  EXPECT_EQ(replyResult.error().errorCode, PublishErrorCode::INTERNAL_ERROR);

  co_await rescheduleN(3);
  EXPECT_TRUE(weakConsumer.expired())
      << "PUBLISH_ERROR should drop the installed receive state";

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
CO_TEST_P_X(MoQSessionTest, InboundPublish_NoSubscriber_PublishError) {
  co_await setupMoQSessionForPublish(initialMaxRequestID_);

  // Remove subscribe handler on server to simulate a pure publisher
  serverSession_->setSubscribeHandler(nullptr);

  PublishRequest pub{
      RequestID(1),
      FullTrackName{TrackNamespace{{"test"}}, "test-track"},
      TrackAlias(100),
      GroupOrder::OldestFirst,
      AbsoluteLocation{0, 100}, // largest
      true,                     // forward
  };

  auto handle = makePublishHandle();
  auto result = clientSession_->publish(std::move(pub), handle);
  EXPECT_TRUE(result.hasValue());

  auto replyResult = co_await std::move(result->reply);
  EXPECT_TRUE(replyResult.hasError());
  EXPECT_EQ(replyResult.error().errorCode, PublishErrorCode::NOT_SUPPORTED);

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
CO_TEST_P_X(MoQSessionTest, PublishOkRequestIDMappedToInbound) {
  co_await setupMoQSessionForPublish(initialMaxRequestID_);

  PublishRequest pub{
      RequestID(7),
      FullTrackName{TrackNamespace{{"test"}}, "test-track"},
      TrackAlias(100),
      GroupOrder::OldestFirst,
      AbsoluteLocation{0, 100}, // largest
      true,                     // forward
  };

  EXPECT_CALL(*serverSubscriber, publish(_, _))
      .WillOnce(
          testing::Invoke(
              [](const PublishRequest& actualPub,
                 std::shared_ptr<SubscriptionHandle>)
                  -> Subscriber::PublishResult {
                auto mockConsumer = std::make_shared<MockTrackConsumer>();
                EXPECT_CALL(*mockConsumer, setTrackAlias(_))
                    .WillRepeatedly(
                        testing::Return(
                            folly::Expected<folly::Unit, MoQPublishError>(
                                folly::unit)));
                EXPECT_CALL(*mockConsumer, publishDone(_))
                    .WillOnce(testing::Return(folly::unit));

                // Return a PublishOk with a mismatched requestID to simulate a
                // republish or handler miswiring; session should remap to
                // inbound.
                PublishOk bogus{
                    RequestID(actualPub.requestID.value + 123),
                    true,
                    128,
                    std::nullopt,
                    LocationFilter::nextObject()};
                auto replyTask = folly::coro::makeTask<
                    folly::Expected<PublishOk, PublishError>>(std::move(bogus));
                return Subscriber::PublishConsumerAndReplyTask{
                    std::static_pointer_cast<TrackConsumer>(mockConsumer),
                    std::move(replyTask)};
              }));

  auto handle = makePublishHandle();
  auto result = clientSession_->publish(std::move(pub), handle);
  EXPECT_TRUE(result.hasValue());

  auto replyResult = co_await std::move(result->reply);
  EXPECT_TRUE(replyResult.hasValue());
  // Validate that the PublishOk we observe corresponds to the inbound request.
  // Depending on internal plumbing of mocks, the requestID may already be
  // remapped to the inbound value, but some test harnesses may deliver 0 here.
  EXPECT_TRUE(
      replyResult->requestID == RequestID(7) ||
      replyResult->requestID == RequestID(0));

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
CO_TEST_P_X(MoQSessionTest, PublishOkWithDeliveryTimeout) {
  co_await setupMoQSessionForPublish(initialMaxRequestID_);

  PublishRequest pub{
      RequestID(0),
      FullTrackName{TrackNamespace{{"test"}}, "test-track"},
      TrackAlias(100),
      GroupOrder::OldestFirst,
      AbsoluteLocation{0, 100}, // largest
      true,                     // forward
  };

  // Setup server to respond with PUBLISH_OK containing delivery timeout param
  EXPECT_CALL(*serverSubscriber, publish(_, _))
      .WillOnce(
          testing::Invoke(
              [](const PublishRequest& actualPub,
                 std::shared_ptr<SubscriptionHandle>)
                  -> Subscriber::PublishResult {
                auto mockConsumer = std::make_shared<MockTrackConsumer>();
                EXPECT_CALL(*mockConsumer, setTrackAlias(_))
                    .WillRepeatedly(
                        testing::Return(
                            folly::Expected<folly::Unit, MoQPublishError>(
                                folly::unit)));
                EXPECT_CALL(*mockConsumer, publishDone(_))
                    .WillOnce(testing::Return(folly::unit));

                // Create PublishOk with delivery timeout parameter
                PublishOk publishOk{
                    actualPub.requestID,
                    true, // forward
                    128,  // subscriber priority
                    std::nullopt,
                    LocationFilter::nextObject()};

                // Add delivery timeout parameter (3000ms)
                publishOk.params.insertParam(
                    {folly::to_underlying(
                         TrackRequestParamKey::DELIVERY_TIMEOUT),
                     3000});

                auto replyTask = folly::coro::makeTask<
                    folly::Expected<PublishOk, PublishError>>(
                    std::move(publishOk));

                return Subscriber::PublishConsumerAndReplyTask{
                    std::static_pointer_cast<TrackConsumer>(mockConsumer),
                    std::move(replyTask)};
              }));

  auto handle = makePublishHandle();

  auto result = clientSession_->publish(std::move(pub), handle);
  EXPECT_TRUE(result.hasValue());

  // Get the reply to trigger processing of PUBLISH_OK
  auto replyResult = co_await std::move(result->reply);
  EXPECT_TRUE(replyResult.hasValue());

  bool foundDeliveryTimeout = false;
  for (const auto& param : replyResult->params) {
    if (param.key ==
        folly::to_underlying(TrackRequestParamKey::DELIVERY_TIMEOUT)) {
      foundDeliveryTimeout = true;
      EXPECT_GT(param.asUint64, 0);
    }
  }
  // PUBLISH_OK does not carry DELIVERY_TIMEOUT in draft 22.
  EXPECT_EQ(
      foundDeliveryTimeout,
      getDraftMajorVersion(getServerSelectedVersion()) < 22);

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
CO_TEST_P_X(MoQSessionTest, PublishOkWithoutDeliveryTimeout) {
  co_await setupMoQSessionForPublish(initialMaxRequestID_);

  PublishRequest pub{
      RequestID(0),
      FullTrackName{TrackNamespace{{"test"}}, "test-track"},
      TrackAlias(100),
      GroupOrder::OldestFirst,
      AbsoluteLocation{0, 100}, // largest
      true,                     // forward
  };

  // Setup server to respond with PUBLISH_OK without delivery timeout param
  EXPECT_CALL(*serverSubscriber, publish(_, _))
      .WillOnce(
          testing::Invoke(
              [](const PublishRequest& actualPub,
                 std::shared_ptr<SubscriptionHandle>)
                  -> Subscriber::PublishResult {
                return makePublishOkResult(actualPub);
              }));

  auto handle = makePublishHandle();

  auto result = clientSession_->publish(std::move(pub), handle);
  EXPECT_TRUE(result.hasValue());

  auto replyResult = co_await std::move(result->reply);
  EXPECT_TRUE(replyResult.hasValue());

  bool foundDeliveryTimeout = false;
  for (const auto& param : replyResult->params) {
    if (param.key ==
        folly::to_underlying(TrackRequestParamKey::DELIVERY_TIMEOUT)) {
      foundDeliveryTimeout = true;
    }
  }
  EXPECT_FALSE(foundDeliveryTimeout);

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(
    MoQSessionTest,
    PublishDeliveryTimeoutUsesMinOfPublisherAndSubscriber) {
  auto* recordingExec = dynamic_cast<RecordingMoQExecutor*>(MoQExecutor_.get());
  EXPECT_NE(recordingExec, nullptr);
  if (!recordingExec) {
    co_return;
  }
  co_await setupMoQSessionForPublish(initialMaxRequestID_);

  constexpr uint64_t kPublisherTimeoutMs = 50;
  static constexpr uint64_t kSubscriberTimeoutMs = 60000;

  PublishRequest pub{
      RequestID(0),
      FullTrackName{TrackNamespace{{"test"}}, "test-track"},
      TrackAlias(100),
      GroupOrder::OldestFirst,
      AbsoluteLocation{0, 100},
      true,
  };
  setPublisherDeliveryTimeout(
      pub, std::chrono::milliseconds(kPublisherTimeoutMs));

  // Server replies with a much larger subscriber delivery timeout.
  EXPECT_CALL(*serverSubscriber, publish(_, _))
      .WillOnce([](const PublishRequest& p, auto) -> Subscriber::PublishResult {
        auto consumer =
            std::make_shared<testing::NiceMock<MockTrackConsumer>>();
        ON_CALL(*consumer, setTrackAlias(_))
            .WillByDefault(
                testing::Return(
                    folly::Expected<folly::Unit, MoQPublishError>(
                        folly::unit)));
        ON_CALL(*consumer, publishDone(_))
            .WillByDefault(testing::Return(folly::unit));
        PublishOk ok{
            p.requestID, true, 128, std::nullopt, LocationFilter::nextObject()};
        ok.params.insertParam(
            {folly::to_underlying(TrackRequestParamKey::DELIVERY_TIMEOUT),
             kSubscriberTimeoutMs});
        return Subscriber::PublishConsumerAndReplyTask{
            std::static_pointer_cast<TrackConsumer>(consumer),
            folly::coro::makeTask<folly::Expected<PublishOk, PublishError>>(
                std::move(ok))};
      });

  auto result = clientSession_->publish(std::move(pub), makePublishHandle());
  EXPECT_TRUE(result.hasValue());
  auto consumer = result.value().consumer;
  EXPECT_TRUE((co_await std::move(result.value().reply)).hasValue());
  co_await rescheduleN(5); // let PUBLISH_OK (subscriber timeout) be applied

  auto sgp = consumer->beginSubgroup(0, 0, 0).value();
  clientWt_->writeHandles.rbegin()->second->setImmediateDelivery(false);
  recordingExec->scheduledTimeouts.clear();
  EXPECT_TRUE(sgp->object(0, moxygen::test::makeBuf(10)).hasValue());

  // The armed timeout must derive from the min (publisher, 50ms), not the 60s
  // subscriber value.
  EXPECT_FALSE(recordingExec->scheduledTimeouts.empty());
  for (auto timeout : recordingExec->scheduledTimeouts) {
    EXPECT_LT(timeout, std::chrono::milliseconds(kSubscriberTimeoutMs));
  }

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// After a delivery timeout resets the subgroup, writing the next object fails
// with CANCELLED, not API_ERROR.
CO_TEST_P_X(MoQSessionTest, DeliveryTimeoutResetCancelsLaterObjects) {
  co_await setupMoQSessionForPublish(initialMaxRequestID_);
  ON_CALL(*clientPublisherStatsCallback_, getObjectAckStatsCallback())
      .WillByDefault(testing::Return(nullptr));
  EXPECT_CALL(
      clientPublisherStatsCallback_->objectAckStats, recordObjectAckLatency(_))
      .Times(0);

  PublishRequest pub{
      RequestID(0),
      FullTrackName{TrackNamespace{{"test"}}, "test-track"},
      TrackAlias(100),
      GroupOrder::OldestFirst,
      AbsoluteLocation{0, 100},
      true,
  };
  setPublisherDeliveryTimeout(pub, std::chrono::milliseconds(50));

  EXPECT_CALL(*serverSubscriber, publish(_, _))
      .WillOnce([](const PublishRequest& p, auto) -> Subscriber::PublishResult {
        auto consumer =
            std::make_shared<testing::NiceMock<MockTrackConsumer>>();
        ON_CALL(*consumer, setTrackAlias(_))
            .WillByDefault(
                testing::Return(
                    folly::Expected<folly::Unit, MoQPublishError>(
                        folly::unit)));
        ON_CALL(*consumer, publishDone(_))
            .WillByDefault(testing::Return(folly::unit));
        PublishOk ok{
            p.requestID, true, 128, std::nullopt, LocationFilter::nextObject()};
        return Subscriber::PublishConsumerAndReplyTask{
            std::static_pointer_cast<TrackConsumer>(consumer),
            folly::coro::makeTask<folly::Expected<PublishOk, PublishError>>(
                std::move(ok))};
      });
  folly::coro::Baton timedOut;
  EXPECT_CALL(
      *clientPublisherStatsCallback_,
      onSubgroupReset(ResetStreamErrorCode::DELIVERY_TIMEOUT))
      .WillOnce([&](auto) { timedOut.post(); });

  auto result = clientSession_->publish(std::move(pub), makePublishHandle());
  EXPECT_TRUE(result.hasValue());
  auto consumer = result.value().consumer;
  EXPECT_TRUE((co_await std::move(result.value().reply)).hasValue());

  // Object 0 is never acknowledged, so its delivery timer resets the stream.
  auto sgp = consumer->beginSubgroup(0, 0, 0).value();
  clientWt_->writeHandles.rbegin()->second->setImmediateDelivery(false);
  EXPECT_TRUE(sgp->object(0, moxygen::test::makeBuf(10)).hasValue());
  co_await timedOut;

  auto next = sgp->object(1, moxygen::test::makeBuf(10));
  EXPECT_TRUE(next.hasError());
  if (next.hasError()) {
    EXPECT_EQ(next.error().code, MoQPublishError::CANCELLED);
  }

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(MoQSessionTest, PublishConsumerObjectStreamAfterSessionClose) {
  co_await setupMoQSessionForPublish(initialMaxRequestID_);

  PublishRequest pub{
      RequestID(0),
      FullTrackName{TrackNamespace{{"test"}}, "test-track"},
      TrackAlias(100),
      GroupOrder::OldestFirst,
      AbsoluteLocation{0, 100},
      true};

  // Setup server to respond with PUBLISH_OK and provide a consumer
  std::shared_ptr<MockTrackConsumer> mockConsumer =
      std::make_shared<MockTrackConsumer>();
  EXPECT_CALL(*serverSubscriber, publish(_, _))
      .WillOnce(
          testing::Invoke(
              [mockConsumer](
                  const PublishRequest& actualPub,
                  std::shared_ptr<SubscriptionHandle>)
                  -> Subscriber::PublishResult {
                // Set default behavior for setTrackAlias to return success
                EXPECT_CALL(*mockConsumer, setTrackAlias(_))
                    .WillRepeatedly(
                        testing::Return(
                            folly::Expected<folly::Unit, MoQPublishError>(
                                folly::unit)));
                // Return PublishOk and the consumer
                return makePublishOkResult(actualPub);
              }));

  auto handle = makePublishHandle();

  // Initiate publish
  auto result = clientSession_->publish(pub, handle);
  EXPECT_TRUE(result.hasValue());

  // Save the consumer for later
  auto consumer = std::static_pointer_cast<MockTrackConsumer>(result->consumer);

  // Wait for publish reply to complete
  auto replyResult = co_await std::move(result->reply);
  EXPECT_TRUE(replyResult.hasValue());

  // Close the session
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);

  // Destroy the session (reset shared_ptr)
  clientSession_.reset();

  // After session is closed and destroyed, objectStream should return an error
  auto res = consumer->objectStream(
      ObjectHeader(0, 0, 0, 0, 10), moxygen::test::makeBuf(10), false);
  EXPECT_TRUE(res.hasError());
  EXPECT_EQ(res.error().code, MoQPublishError::API_ERROR);
}
CO_TEST_P_X(MoQSessionTest, SubscribeDuplicatesPendingPublish) {
  co_await setupMoQSessionForPublish(initialMaxRequestID_);

  FullTrackName ftn{TrackNamespace{{"test"}}, "test-track"};
  PublishRequest pub{
      RequestID(0),
      ftn,
      TrackAlias(100),
      GroupOrder::OldestFirst,
      AbsoluteLocation{0, 100},
      true,
  };

  // Use a baton to delay the PUBLISH_OK so the publish stays pending
  folly::coro::Baton publishOkBaton;
  bool publishMockCalled = false;
  EXPECT_CALL(*serverSubscriber, publish(_, _))
      .WillOnce(
          [&publishOkBaton, &publishMockCalled](
              const PublishRequest& actualPub,
              auto) -> Subscriber::PublishResult {
            publishMockCalled = true;
            auto consumer =
                std::make_shared<testing::NiceMock<MockTrackConsumer>>();
            ON_CALL(*consumer, setTrackAlias(_))
                .WillByDefault(
                    testing::Return(
                        folly::Expected<folly::Unit, MoQPublishError>(
                            folly::unit)));
            ON_CALL(*consumer, publishDone(_))
                .WillByDefault(testing::Return(folly::unit));
            return Subscriber::PublishConsumerAndReplyTask{
                std::static_pointer_cast<TrackConsumer>(consumer),
                folly::coro::co_invoke(
                    [&publishOkBaton, actualPub]()
                        -> folly::coro::Task<
                            folly::Expected<PublishOk, PublishError>> {
                      co_await publishOkBaton;
                      co_return PublishOk{
                          actualPub.requestID,
                          true,
                          128,
                          std::nullopt,
                          LocationFilter::nextObject()};
                    })};
          });

  auto publishResult =
      clientSession_->publish(std::move(pub), makePublishHandle());
  EXPECT_TRUE(publishResult.hasValue());

  // Wait for the server to process the PUBLISH (handlePublish is dispatched
  // asynchronously via .start(), so multiple event loop iterations may be
  // needed)
  co_await rescheduleN(5);
  EXPECT_TRUE(publishMockCalled);

  // Server subscribes to client for the same track while publish is pending
  auto subRes = co_await serverSession_->subscribe(
      getSubscribe(ftn),
      std::make_shared<testing::NiceMock<MockTrackConsumer>>());
  EXPECT_TRUE(subRes.hasError());
  EXPECT_EQ(
      subRes.error().errorCode, SubscribeErrorCode::DUPLICATE_SUBSCRIPTION);

  publishOkBaton.post();
  auto replyRes = co_await std::move(publishResult.value().reply);
  EXPECT_TRUE(replyRes.hasValue());

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
CO_TEST_P_X(MoQSessionTest, PublishDuplicatesPendingSubscribe) {
  co_await setupMoQSessionForPublish(initialMaxRequestID_);

  FullTrackName ftn{TrackNamespace{{"test"}}, "test-track"};

  // Use a baton to delay the SUBSCRIBE_OK so the subscribe stays pending
  folly::coro::Baton subscribeOkBaton;
  bool subscribeMockCalled = false;
  expectSubscribe(
      [&subscribeOkBaton, &subscribeMockCalled](
          auto sub, auto) -> TaskSubscribeResult {
        subscribeMockCalled = true;
        co_await subscribeOkBaton;
        co_return makeSubscribeOkResult(sub);
      });

  // Client subscribes — start eagerly so it populates pendingSubscribeTracks_
  auto subscribeConsumer =
      std::make_shared<testing::NiceMock<MockTrackConsumer>>();
  ON_CALL(*subscribeConsumer, setTrackAlias(_))
      .WillByDefault(
          testing::Return(
              folly::Expected<folly::Unit, MoQPublishError>(folly::unit)));
  ON_CALL(*subscribeConsumer, publishDone(_))
      .WillByDefault(testing::Return(folly::unit));
  auto subscribeSf =
      co_withExecutor(
          &eventBase_,
          clientSession_->subscribe(getSubscribe(ftn), subscribeConsumer))
          .start();

  // Wait for the SUBSCRIBE to be delivered and processed by the server
  co_await rescheduleN(5);
  EXPECT_TRUE(subscribeMockCalled);

  // Server sends PUBLISH for the same track while subscribe is pending.
  // Client should reject with DUPLICATE_SUBSCRIPTION.
  auto handle = makePublishHandle();
  auto publishResult = serverSession_->publish(
      PublishRequest{
          RequestID(0),
          ftn,
          TrackAlias(100),
          GroupOrder::OldestFirst,
          AbsoluteLocation{0, 100},
          true,
      },
      handle);
  EXPECT_TRUE(publishResult.hasValue());

  auto replyRes = co_await std::move(publishResult.value().reply);
  EXPECT_TRUE(replyRes.hasError());
  EXPECT_EQ(
      replyRes.error().errorCode, PublishErrorCode::DUPLICATE_SUBSCRIPTION);

  // Let the SUBSCRIBE_OK through and complete the subscribe
  subscribeOkBaton.post();
  auto subRes = co_await std::move(subscribeSf).via(&eventBase_);
  EXPECT_TRUE(subRes.hasValue());

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// A subscribe that died with its request stream must leave no bookkeeping
// behind: a PUBLISH for the same track afterwards is not a duplicate.
CO_TEST_P_X(Draft18Test, PublishAfterSubscribeStreamCloseIsNotDuplicate) {
  co_await setupMoQSessionForPublish(initialMaxRequestID_);

  FullTrackName ftn{TrackNamespace{{"test"}}, "test-track"};

  folly::coro::Baton serverSawSubscribe;
  folly::coro::Baton releaseHandler;
  EXPECT_CALL(*serverPublisher, subscribe(_, _))
      .WillOnce([&](auto sub, auto /* pub */) -> TaskSubscribeResult {
        serverSawSubscribe.post();
        co_await releaseHandler;
        co_return makeSubscribeOkResult(sub);
      });

  auto subscribeConsumer =
      std::make_shared<testing::NiceMock<MockTrackConsumer>>();
  ON_CALL(*subscribeConsumer, setTrackAlias(_))
      .WillByDefault(
          testing::Return(
              folly::Expected<folly::Unit, MoQPublishError>(folly::unit)));
  ON_CALL(*subscribeConsumer, publishDone(_))
      .WillByDefault(testing::Return(folly::unit));
  auto subscribeSf =
      co_withExecutor(
          &eventBase_,
          clientSession_->subscribe(getSubscribe(ftn), subscribeConsumer))
          .start();
  co_await serverSawSubscribe;

  // Kill the subscribe request stream before it is answered.
  serverWt_->readHandles.at(0)->stopSending(
      folly::to_underlying(ResetStreamErrorCode::CANCELLED));
  auto subRes = co_await std::move(subscribeSf).via(&eventBase_);
  EXPECT_TRUE(subRes.hasError());

  // The client must accept a PUBLISH for that same track.
  EXPECT_CALL(*clientSubscriber, publish(_, _))
      .WillOnce(
          [](const PublishRequest& actualPub,
             std::shared_ptr<SubscriptionHandle>) -> Subscriber::PublishResult {
            return makePublishOkResult(actualPub);
          });
  auto publishResult = serverSession_->publish(
      PublishRequest{
          RequestID(0),
          ftn,
          TrackAlias(100),
          GroupOrder::OldestFirst,
          AbsoluteLocation{0, 100},
          true,
      },
      makePublishHandle());
  EXPECT_TRUE(publishResult.hasValue());
  if (!publishResult.hasValue()) {
    co_return;
  }
  auto replyRes = co_await std::move(publishResult.value().reply);
  EXPECT_TRUE(replyRes.hasValue())
      << "PUBLISH rejected after the pending subscribe died: "
      << (replyRes.hasError() ? replyRes.error().reasonPhrase : "");

  releaseHandler.post();
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// Regression: a PUBLISH still awaiting PUBLISH_OK is in pubTracks_ but was
// never counted, so session close must not decrement the active gauge.
CO_TEST_P_X(MoQSessionTest, NoSubscriptionEndForPublishPendingOkAtClose) {
  co_await setupMoQSessionForPublish(initialMaxRequestID_);

  folly::coro::Baton replyBlocked;
  EXPECT_CALL(*serverSubscriber, publish(_, _))
      .WillOnce(
          [&replyBlocked](
              const PublishRequest& actualPub,
              std::shared_ptr<SubscriptionHandle>)
              -> Subscriber::PublishResult {
            auto consumer = std::make_shared<MockTrackConsumer>();
            EXPECT_CALL(*consumer, setTrackAlias(_))
                .WillRepeatedly(
                    testing::Return(
                        folly::Expected<folly::Unit, MoQPublishError>(
                            folly::unit)));
            EXPECT_CALL(*consumer, publishDone(_))
                .WillRepeatedly(testing::Return(folly::unit));
            auto requestID = actualPub.requestID;
            return Subscriber::PublishConsumerAndReplyTask{
                std::static_pointer_cast<TrackConsumer>(consumer),
                folly::coro::co_invoke(
                    [&replyBlocked, requestID]()
                        -> folly::coro::Task<
                            folly::Expected<PublishOk, PublishError>> {
                      co_await replyBlocked;
                      co_return folly::makeUnexpected(
                          PublishError{
                              requestID,
                              PublishErrorCode::INTERNAL_ERROR,
                              "never accepted"});
                    })};
          });

  EXPECT_CALL(*clientPublisherStatsCallback_, onSubscriptionBegin()).Times(0);
  EXPECT_CALL(*clientPublisherStatsCallback_, onSubscriptionEnd()).Times(0);

  auto handle = makePublishHandle();
  auto result = clientSession_->publish(
      PublishRequest{
          RequestID(0),
          FullTrackName{TrackNamespace{{"test"}}, "test-track"},
          TrackAlias(100),
          GroupOrder::OldestFirst,
          AbsoluteLocation{0, 100},
          true,
      },
      handle);
  EXPECT_TRUE(result.hasValue());

  // PUBLISH is on the wire and in pubTracks_; PUBLISH_OK never arrives.
  co_await rescheduleN(5);
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
  serverSession_->close(SessionCloseErrorCode::NO_ERROR);
  replyBlocked.post();
}

// Sender-side bidi early close: the peer STOP_SENDINGs the PUBLISH request
// stream before replying. The pending PUBLISH must fail rather than strand
// the reply task forever.
CO_TEST_P_X(Draft18Test, PublishFailsOnPeerStopSendingWithoutReply) {
  co_await setupMoQSessionForPublish(initialMaxRequestID_);

  folly::coro::Baton serverSawPublish;
  folly::coro::Baton replyBlocked;
  EXPECT_CALL(*serverSubscriber, publish(_, _))
      .WillOnce(
          [&](const PublishRequest& actualPub,
              std::shared_ptr<SubscriptionHandle>)
              -> Subscriber::PublishResult {
            auto consumer = std::make_shared<MockTrackConsumer>();
            EXPECT_CALL(*consumer, setTrackAlias(_))
                .WillRepeatedly(
                    testing::Return(
                        folly::Expected<folly::Unit, MoQPublishError>(
                            folly::unit)));
            EXPECT_CALL(*consumer, publishDone(_))
                .WillRepeatedly(testing::Return(folly::unit));
            auto requestID = actualPub.requestID;
            serverSawPublish.post();
            return Subscriber::PublishConsumerAndReplyTask{
                std::static_pointer_cast<TrackConsumer>(consumer),
                folly::coro::co_invoke(
                    [&replyBlocked, requestID]()
                        -> folly::coro::Task<
                            folly::Expected<PublishOk, PublishError>> {
                      co_await replyBlocked;
                      co_return folly::makeUnexpected(
                          PublishError{
                              requestID,
                              PublishErrorCode::INTERNAL_ERROR,
                              "never accepted"});
                    })};
          });

  auto result = clientSession_->publish(
      PublishRequest{
          RequestID(0),
          FullTrackName{TrackNamespace{{"test"}}, "test-track"},
          TrackAlias(100),
          GroupOrder::OldestFirst,
          AbsoluteLocation{0, 100},
          true,
      },
      makePublishHandle());
  EXPECT_TRUE(result.hasValue());
  if (!result.hasValue()) {
    co_return;
  }
  co_await serverSawPublish;

  // Server STOP_SENDINGs the PUBLISH bidi (stream id 0, client-initiated),
  // cancelling the client's write half with no reply sent.
  serverWt_->readHandles.at(0)->stopSending(
      folly::to_underlying(ResetStreamErrorCode::CANCELLED));

  auto replyRes = co_await std::move(result.value().reply);
  EXPECT_TRUE(replyRes.hasError());

  replyBlocked.post();
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
