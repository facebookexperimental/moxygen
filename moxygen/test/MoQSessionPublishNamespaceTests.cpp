/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "moxygen/test/MoQSessionTestCommon.h"

#include <folly/coro/Collect.h>

using namespace moxygen;
using namespace moxygen::test;
using testing::_;

// === PUBLISH_NAMESPACE tests ===

CO_TEST_P_X(MoQSessionTest, PublishNamespace) {
  co_await setupMoQSession();

  EXPECT_CALL(*serverSubscriber, publishNamespace(_, _))
      .WillOnce(
          testing::Invoke(
              [](auto pubNs, auto /* publishNamespaceCallback */)
                  -> folly::coro::movable_task<
                      Subscriber::PublishNamespaceResult> {
                co_return makePublishNamespaceOkResult(pubNs);
              }));

  EXPECT_CALL(*clientPublisherStatsCallback_, onPublishNamespaceSuccess());
  EXPECT_CALL(*serverSubscriberStatsCallback_, onPublishNamespaceSuccess());
  EXPECT_CALL(*clientPublisherStatsCallback_, recordPublishNamespaceLatency(_));
  auto publishNamespaceResult =
      co_await clientSession_->publishNamespace(getPublishNamespace());
  EXPECT_FALSE(publishNamespaceResult.hasError());
  co_await folly::coro::co_reschedule_on_current_executor;
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// The subscriber clears its handler while answering the first of two
// PUBLISH_NAMESPACEs. The second gets an error.
CO_TEST_P_X(MoQSessionTest, PublishNamespaceAfterSubscribeHandlerCleared) {
  co_await setupMoQSession();
  EXPECT_CALL(*serverSubscriber, publishNamespace(_, _))
      .WillOnce(
          [this](
              auto pubNs,
              auto) -> folly::coro::Task<Subscriber::PublishNamespaceResult> {
            serverSession_->setSubscribeHandler(nullptr);
            co_return folly::makeUnexpected(
                PublishNamespaceError{
                    pubNs.requestID,
                    PublishNamespaceErrorCode::INTERNAL_ERROR,
                    "first"});
          });

  auto second = getPublishNamespace();
  second.trackNamespace = TrackNamespace{{"other"}};
  auto [firstRes, secondRes] = co_await folly::coro::collectAll(
      clientSession_->publishNamespace(getPublishNamespace()),
      clientSession_->publishNamespace(std::move(second)));
  EXPECT_TRUE(firstRes.hasError());
  EXPECT_TRUE(secondRes.hasError());
  EXPECT_FALSE(serverSession_->isClosed());
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(MoQSessionTest, FailedPublishNamespaceWriteDoesNotReachPeer) {
  co_await setupMoQSession();
  EXPECT_CALL(*serverSubscriber, publishNamespace(_, _))
      .WillOnce(
          [](auto request, auto)
              -> folly::coro::movable_task<Subscriber::PublishNamespaceResult> {
            co_return makePublishNamespaceOkResult(request);
          });

  auto invalid = getPublishNamespace();
  CO_ASSERT_TRUE(
      invalid.params.insertParam(Parameter(0xBEEF, std::string("unregistered")))
          .hasValue());
  auto failed = co_await clientSession_->publishNamespace(std::move(invalid));
  CO_ASSERT_TRUE(failed.hasError());

  auto valid = co_await clientSession_->publishNamespace(getPublishNamespace());
  EXPECT_TRUE(valid.hasValue());
  EXPECT_FALSE(serverSession_->isClosed());
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(MoQSessionTest, PublishNamespaceDone) {
  co_await setupMoQSession();

  std::shared_ptr<MockPublishNamespaceHandle> mockPublishNamespaceHandle;
  EXPECT_CALL(*serverSubscriber, publishNamespace(_, _))
      .WillOnce(
          testing::Invoke(
              [&mockPublishNamespaceHandle](
                  auto pubNs, auto /* publishNamespaceCallback */)
                  -> folly::coro::movable_task<
                      Subscriber::PublishNamespaceResult> {
                mockPublishNamespaceHandle =
                    std::make_shared<MockPublishNamespaceHandle>(
                        PublishNamespaceOk(
                            {.requestID = pubNs.requestID,
                             .requestSpecificParams = {}}));
                Subscriber::PublishNamespaceResult publishNamespaceResult(
                    mockPublishNamespaceHandle);
                co_return publishNamespaceResult;
              }));

  EXPECT_CALL(*clientPublisherStatsCallback_, onPublishNamespaceSuccess());
  EXPECT_CALL(*serverSubscriberStatsCallback_, onPublishNamespaceSuccess());
  auto publishNamespaceResult =
      co_await clientSession_->publishNamespace(getPublishNamespace());
  EXPECT_FALSE(publishNamespaceResult.hasError());
  auto publishNamespaceHandle = publishNamespaceResult.value();
  EXPECT_CALL(*clientPublisherStatsCallback_, onPublishNamespaceDone());
  EXPECT_CALL(*serverSubscriberStatsCallback_, onPublishNamespaceDone());

  folly::coro::Baton barricade;
  EXPECT_CALL(*mockPublishNamespaceHandle, publishNamespaceDone(testing::_))
      .WillOnce(testing::Invoke([&barricade]() { barricade.post(); }));
  publishNamespaceHandle->publishNamespaceDone();
  co_await barricade;
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(MoQSessionTest, PublishNamespaceDoneDeliversErrorCode) {
  co_await setupMoQSession();
  std::shared_ptr<MockPublishNamespaceHandle> serverHandle;
  EXPECT_CALL(*serverSubscriber, publishNamespace(_, _))
      .WillOnce(
          [&serverHandle](auto pubNs, auto)
              -> folly::coro::movable_task<Subscriber::PublishNamespaceResult> {
            serverHandle =
                std::make_shared<MockPublishNamespaceHandle>(PublishNamespaceOk(
                    {.requestID = pubNs.requestID,
                     .requestSpecificParams = {}}));
            co_return serverHandle;
          });
  auto res = co_await clientSession_->publishNamespace(getPublishNamespace());
  CO_ASSERT_TRUE(res.hasValue());

  // The draft 16 PUBLISH_NAMESPACE_DONE frame has no code field.
  auto expected = getDraftMajorVersion(getServerSelectedVersion()) >= 18
      ? ResetStreamErrorCode::EXCESSIVE_LOAD
      : ResetStreamErrorCode::CANCELLED;
  folly::coro::Baton done;
  EXPECT_CALL(*serverHandle, publishNamespaceDone(expected)).WillOnce([&done] {
    done.post();
  });
  res.value()->publishNamespaceDone(ResetStreamErrorCode::EXCESSIVE_LOAD);
  co_await done;
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
CO_TEST_P_X(MoQSessionTest, PublishNamespaceCancel) {
  co_await setupMoQSession();

  std::shared_ptr<MockPublishNamespaceHandle> mockPublishNamespaceHandle;
  std::shared_ptr<moxygen::Subscriber::PublishNamespaceCallback>
      publishNamespaceCallback;
  EXPECT_CALL(*serverSubscriber, publishNamespace(_, _))
      .WillOnce(
          testing::Invoke(
              [&mockPublishNamespaceHandle, &publishNamespaceCallback](
                  auto pubNs, auto publishNamespaceCallbackIn)
                  -> folly::coro::movable_task<
                      Subscriber::PublishNamespaceResult> {
                publishNamespaceCallback = publishNamespaceCallbackIn;
                mockPublishNamespaceHandle =
                    std::make_shared<MockPublishNamespaceHandle>(
                        PublishNamespaceOk(
                            {.requestID = pubNs.requestID,
                             .requestSpecificParams = {}}));
                Subscriber::PublishNamespaceResult publishNamespaceResult(
                    mockPublishNamespaceHandle);
                co_return publishNamespaceResult;
              }));

  EXPECT_CALL(*clientPublisherStatsCallback_, onPublishNamespaceSuccess());
  EXPECT_CALL(*serverSubscriberStatsCallback_, onPublishNamespaceSuccess());
  auto mockPublishNamespaceCallback =
      std::make_shared<MockPublishNamespaceCallback>();
  auto publishNamespaceResult = co_await clientSession_->publishNamespace(
      getPublishNamespace(), mockPublishNamespaceCallback);
  EXPECT_FALSE(publishNamespaceResult.hasError());
  EXPECT_CALL(*clientPublisherStatsCallback_, onPublishNamespaceCancel());
  EXPECT_CALL(*serverSubscriberStatsCallback_, onPublishNamespaceCancel());

  folly::coro::Baton barricade;
  EXPECT_CALL(*mockPublishNamespaceCallback, publishNamespaceCancel(_))
      .WillOnce(
          testing::Invoke(
              [&barricade](std::optional<moxygen::ResetStreamErrorCode>) {
                barricade.post();
                return;
              }));
  publishNamespaceCallback->publishNamespaceCancel(
      ResetStreamErrorCode::CANCELLED);

  co_await barricade;
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
// The publisher's callback receives the subscriber's value. The draft 16
// PUBLISH_NAMESPACE_CANCEL frame does not carry it, so it arrives as CANCELLED.
CO_TEST_P_X(MoQSessionTest, PublishNamespaceCancelDeliversError) {
  co_await setupMoQSession();
  std::vector<std::shared_ptr<Subscriber::PublishNamespaceCallback>>
      serverCallbacks;
  EXPECT_CALL(*serverSubscriber, publishNamespace(_, _))
      .Times(2)
      .WillRepeatedly([&serverCallbacks](const auto& pubNs, auto callback) {
        serverCallbacks.push_back(std::move(callback));
        return folly::coro::makeTask(
            Subscriber::PublishNamespaceResult(
                std::make_shared<MockPublishNamespaceHandle>(PublishNamespaceOk(
                    {.requestID = pubNs.requestID,
                     .requestSpecificParams = {}}))));
      });
  auto cleanCallback = std::make_shared<MockPublishNamespaceCallback>();
  auto codeCallback = std::make_shared<MockPublishNamespaceCallback>();
  auto clean = co_await clientSession_->publishNamespace(
      getPublishNamespace(), cleanCallback);
  auto coded = co_await clientSession_->publishNamespace(
      getPublishNamespace(), codeCallback);
  CO_ASSERT_TRUE(clean.hasValue());
  CO_ASSERT_TRUE(coded.hasValue());
  CO_ASSERT_EQ(serverCallbacks.size(), 2);

  std::optional<ResetStreamErrorCode> expectedClean;
  std::optional<ResetStreamErrorCode> expectedCode =
      ResetStreamErrorCode::EXCESSIVE_LOAD;
  if (getDraftMajorVersion(getServerSelectedVersion()) < 18) {
    expectedClean = expectedCode = ResetStreamErrorCode::CANCELLED;
  }
  folly::coro::Baton cleanCancelled;
  folly::coro::Baton codeCancelled;
  EXPECT_CALL(*cleanCallback, publishNamespaceCancel(expectedClean))
      .WillOnce([&cleanCancelled] { cleanCancelled.post(); });
  EXPECT_CALL(*codeCallback, publishNamespaceCancel(expectedCode))
      .WillOnce([&codeCancelled] { codeCancelled.post(); });
  serverCallbacks[0]->publishNamespaceCancel();
  serverCallbacks[1]->publishNamespaceCancel(
      ResetStreamErrorCode::EXCESSIVE_LOAD);
  co_await cleanCancelled;
  co_await codeCancelled;
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
// Draft 18+ subscriber-initiated withdrawal: subscriber tears down the
// PUBLISH_NAMESPACE bidi, the peer's read loop synthesizes
// onPublishNamespaceDone. Mirror of the publisher-initiated path above.
CO_TEST_P_X(Draft18Test, SubscriberCancelsPublishNamespace) {
  co_await setupMoQSession();

  std::shared_ptr<MockPublishNamespaceHandle> mockPublishNamespaceHandle;
  EXPECT_CALL(*serverSubscriber, publishNamespace(_, _))
      .WillOnce(
          [&mockPublishNamespaceHandle](
              auto pubNs, auto /* publishNamespaceCallback */)
              -> folly::coro::movable_task<Subscriber::PublishNamespaceResult> {
            mockPublishNamespaceHandle =
                std::make_shared<MockPublishNamespaceHandle>(PublishNamespaceOk(
                    {.requestID = pubNs.requestID,
                     .requestSpecificParams = {}}));
            co_return Subscriber::PublishNamespaceResult(
                mockPublishNamespaceHandle);
          });

  EXPECT_CALL(*clientPublisherStatsCallback_, onPublishNamespaceSuccess());
  EXPECT_CALL(*serverSubscriberStatsCallback_, onPublishNamespaceSuccess());
  auto publishNamespaceResult =
      co_await clientSession_->publishNamespace(getPublishNamespace());
  EXPECT_FALSE(publishNamespaceResult.hasError());

  // STOP_SENDING the bidi read half → server fires its close callback,
  // synthesizing onPublishNamespaceDone.
  folly::coro::Baton doneBaton;
  EXPECT_CALL(*serverSubscriberStatsCallback_, onPublishNamespaceDone());
  EXPECT_CALL(*mockPublishNamespaceHandle, publishNamespaceDone(testing::_))
      .WillOnce([&] { doneBaton.post(); });
  serverWt_->readHandles.at(0)->stopSending(
      folly::to_underlying(ResetStreamErrorCode::CANCELLED));
  co_await doneBaton;

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// A bare FIN says the publisher will send no more REQUEST_UPDATEs. Only a
// cancel withdraws the announcement.
CO_TEST_P_X(Draft18Test, PublishNamespaceSurvivesPeerFin) {
  co_await setupMoQSession();

  std::shared_ptr<MockPublishNamespaceHandle> mockPublishNamespaceHandle;
  EXPECT_CALL(*serverSubscriber, publishNamespace(_, _))
      .WillOnce(
          [&mockPublishNamespaceHandle](
              auto ann, auto /* publishNamespaceCallback */)
              -> folly::coro::movable_task<Subscriber::PublishNamespaceResult> {
            mockPublishNamespaceHandle =
                std::make_shared<MockPublishNamespaceHandle>(PublishNamespaceOk(
                    {.requestID = ann.requestID, .requestSpecificParams = {}}));
            co_return Subscriber::PublishNamespaceResult(
                mockPublishNamespaceHandle);
          });

  EXPECT_CALL(*clientPublisherStatsCallback_, onPublishNamespaceSuccess());
  EXPECT_CALL(*serverSubscriberStatsCallback_, onPublishNamespaceSuccess());
  auto publishNamespaceResult =
      co_await clientSession_->publishNamespace(getPublishNamespace());
  EXPECT_FALSE(publishNamespaceResult.hasError());

  bool doneCalled = false;
  folly::coro::Baton doneBaton;
  EXPECT_CALL(*serverSubscriberStatsCallback_, onPublishNamespaceDone());
  EXPECT_CALL(*mockPublishNamespaceHandle, publishNamespaceDone(testing::_))
      .WillOnce([&] {
        doneCalled = true;
        doneBaton.post();
      });

  // PUBLISH_NAMESPACE bidi is the client-initiated stream id 0.
  clientWt_->writeHandles.at(0)->writeStreamData(
      nullptr, /*fin=*/true, nullptr);
  for (int i = 0; i < 5; i++) {
    co_await folly::coro::co_reschedule_on_current_executor;
  }
  EXPECT_FALSE(doneCalled);

  // The FIN closed the request direction, so the withdrawal has to arrive as
  // STOP_SENDING on the response direction.
  clientWt_->readHandles.at(0)->stopSending(
      folly::to_underlying(ResetStreamErrorCode::CANCELLED));
  co_await doneBaton;

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(MoQSessionTest, PublishNamespaceError) {
  co_await setupMoQSession();

  EXPECT_CALL(*serverSubscriber, publishNamespace(_, _))
      .WillOnce(
          testing::Invoke(
              [](auto pubNs, auto /* publishNamespaceCallback */)
                  -> folly::coro::movable_task<
                      Subscriber::PublishNamespaceResult> {
                co_return folly::makeUnexpected(
                    PublishNamespaceError{
                        pubNs.requestID,
                        PublishNamespaceErrorCode::UNAUTHORIZED,
                        "Unauthorized"});
              }));

  EXPECT_CALL(
      *clientPublisherStatsCallback_,
      onPublishNamespaceError(PublishNamespaceErrorCode::UNAUTHORIZED));
  EXPECT_CALL(
      *serverSubscriberStatsCallback_,
      onPublishNamespaceError(PublishNamespaceErrorCode::UNAUTHORIZED));

  auto publishNamespaceResult =
      co_await clientSession_->publishNamespace(getPublishNamespace());
  EXPECT_TRUE(publishNamespaceResult.hasError());
  EXPECT_EQ(
      publishNamespaceResult.error().errorCode,
      PublishNamespaceErrorCode::UNAUTHORIZED);

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// Sender: peer FINs the PUBLISH_NAMESPACE bidi before REQUEST_OK/ERROR —
// publishNamespace must fail rather than strand.
CO_TEST_P_X(Draft18Test, PublishNamespaceFailsOnPeerFinWithoutReply) {
  co_await setupMoQSession();

  folly::coro::Baton serverSawPubNs;
  folly::coro::Baton releaseHandler;
  EXPECT_CALL(*serverSubscriber, publishNamespace(_, _))
      .WillOnce(
          [&](auto pubNs, auto /*cb*/)
              -> folly::coro::movable_task<Subscriber::PublishNamespaceResult> {
            serverSawPubNs.post();
            co_await releaseHandler;
            co_return makePublishNamespaceOkResult(pubNs);
          });

  std::optional<PublishNamespaceErrorCode> errorCode;
  folly::coro::Baton done;
  folly::coro::co_withExecutor(
      MoQExecutor_.get(),
      folly::coro::co_invoke([&]() -> folly::coro::movable_task<void> {
        auto result =
            co_await clientSession_->publishNamespace(getPublishNamespace());
        if (result.hasError()) {
          errorCode = result.error().errorCode;
        }
        done.post();
      }))
      .start();

  co_await serverSawPubNs;
  // PUBLISH_NAMESPACE bidi is the client-initiated stream id 0.
  serverWt_->writeHandles.at(0)->writeStreamData(
      nullptr, /*fin=*/true, nullptr);

  co_await done;
  EXPECT_TRUE(errorCode.has_value());

  releaseHandler.post();
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// A publishNamespace whose caller is cancelled before the reply must release
// the caller's callback and withdraw the namespace at the peer.
CO_TEST_P_X(MoQSessionTest, PublishNamespaceCallerCancelledBeforeOk) {
  co_await setupMoQSession();

  folly::coro::Baton serverSawPublishNamespace;
  folly::coro::Baton releaseHandler;
  bool serverSawDone = false;
  std::shared_ptr<MockPublishNamespaceHandle> serverHandle;
  EXPECT_CALL(*serverSubscriber, publishNamespace(_, _))
      .WillOnce(
          [&](auto pubNs, auto /* publishNamespaceCallback */)
              -> folly::coro::movable_task<Subscriber::PublishNamespaceResult> {
            serverSawPublishNamespace.post();
            co_await releaseHandler;
            serverHandle =
                std::make_shared<MockPublishNamespaceHandle>(PublishNamespaceOk(
                    {.requestID = pubNs.requestID,
                     .requestSpecificParams = {}}));
            EXPECT_CALL(*serverHandle, publishNamespaceDone(testing::_))
                .WillRepeatedly([&] { serverSawDone = true; });
            co_return serverHandle;
          });

  auto callback =
      std::make_shared<testing::StrictMock<MockPublishNamespaceCallback>>();
  std::weak_ptr<Subscriber::PublishNamespaceCallback> weakCallback = callback;
  folly::CancellationSource cancelSource;
  auto publishNamespaceFut =
      folly::coro::co_withExecutor(
          &eventBase_,
          folly::coro::co_withCancellation(
              cancelSource.getToken(),
              clientSession_->publishNamespace(
                  getPublishNamespace(), std::move(callback))))
          .start()
          .via(&eventBase_);
  co_await serverSawPublishNamespace;

  cancelSource.requestCancellation();
  EXPECT_THROW(
      co_await std::move(publishNamespaceFut), folly::OperationCancelled);
  releaseHandler.post();
  co_await folly::coro::sleep(std::chrono::milliseconds(200));

  EXPECT_TRUE(weakCallback.expired());
  EXPECT_TRUE(serverSawDone);
  if (serverHandle) {
    testing::Mock::VerifyAndClearExpectations(serverHandle.get());
  }
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// The PUBLISH_NAMESPACE reply is read in the same event-loop turn in which the
// caller is cancelled, so it is processed before the caller resumes. The
// cancellation must still release the caller's callback and withdraw the
// namespace at the peer.
CO_TEST_P_X(MoQSessionTest, PublishNamespaceCancelledWhileOkQueued) {
  co_await setupMoQSession();

  folly::coro::Baton serverSawPublishNamespace;
  folly::coro::Baton releaseHandler;
  bool serverSawDone = false;
  std::shared_ptr<MockPublishNamespaceHandle> serverHandle;
  EXPECT_CALL(*serverSubscriber, publishNamespace(_, _))
      .WillOnce(
          [&](auto pubNs, auto /* publishNamespaceCallback */)
              -> folly::coro::movable_task<Subscriber::PublishNamespaceResult> {
            serverSawPublishNamespace.post();
            co_await releaseHandler;
            serverHandle =
                std::make_shared<MockPublishNamespaceHandle>(PublishNamespaceOk(
                    {.requestID = pubNs.requestID,
                     .requestSpecificParams = {}}));
            EXPECT_CALL(*serverHandle, publishNamespaceDone(testing::_))
                .WillRepeatedly([&] { serverSawDone = true; });
            co_return serverHandle;
          });

  auto callback =
      std::make_shared<testing::StrictMock<MockPublishNamespaceCallback>>();
  std::weak_ptr<Subscriber::PublishNamespaceCallback> weakCallback = callback;
  folly::CancellationSource cancelSource;
  auto publishNamespaceFut =
      folly::coro::co_withExecutor(
          &eventBase_,
          folly::coro::co_withCancellation(
              cancelSource.getToken(),
              clientSession_->publishNamespace(
                  getPublishNamespace(), std::move(callback))))
          .start()
          .via(&eventBase_);
  co_await serverSawPublishNamespace;

  // The reply arrives on the newest client-initiated bidi: the control stream
  // before draft 18, the request's own stream from draft 18.
  std::shared_ptr<proxygen::test::FakeStreamHandle> replyStream;
  for (const auto& [id, handle] : serverWt_->writeHandles) {
    if (id % 4 == 0) {
      replyStream = handle;
    }
  }
  EXPECT_NE(replyStream, nullptr);
  if (!replyStream) {
    clientSession_->close(SessionCloseErrorCode::NO_ERROR);
    co_return;
  }
  replyStream->setImmediateDelivery(false);
  releaseHandler.post();
  for (int i = 0; i < 10 && replyStream->inflightBuf_.empty(); ++i) {
    co_await folly::coro::co_reschedule_on_current_executor;
  }
  EXPECT_FALSE(replyStream->inflightBuf_.empty());
  replyStream->setImmediateDelivery(true);
  replyStream->deliverInflightData();
  cancelSource.requestCancellation();
  EXPECT_THROW(
      co_await std::move(publishNamespaceFut), folly::OperationCancelled);
  co_await folly::coro::sleep(std::chrono::milliseconds(200));

  EXPECT_TRUE(weakCallback.expired());
  EXPECT_TRUE(serverSawDone);
  if (serverHandle) {
    testing::Mock::VerifyAndClearExpectations(serverHandle.get());
  }
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
