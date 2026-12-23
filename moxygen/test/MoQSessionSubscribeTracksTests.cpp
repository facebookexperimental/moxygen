/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "moxygen/MoQVersions.h"
#include "moxygen/ReplyContext.h"
#include "moxygen/test/MoQSessionTestCommon.h"

#include <folly/coro/Collect.h>

#include <optional>
#include <vector>

using namespace moxygen;
using namespace moxygen::test;
using testing::_;

namespace {

class CapturingReplyContext : public ReplyContext {
 public:
  CapturingReplyContext() : ReplyContext(folly::CancellationToken()) {}

  folly::IOBufQueue& writeBuf() override {
    return writeBuf_;
  }

  const MoQFrameWriter& writer() const override {
    return writer_;
  }

  void flush(bool fin = false) override {
    flushedBuf_.append(writeBuf_.move());
    fin_ = fin;
  }

  void cancel(ResetStreamErrorCode code) override {
    cancelCode_ = code;
  }

  bool empty() const {
    return flushedBuf_.empty();
  }

  bool fin() const {
    return fin_;
  }

  std::optional<ResetStreamErrorCode> cancelCode() const {
    return cancelCode_;
  }

  std::unique_ptr<folly::IOBuf> moveFlushed() {
    return flushedBuf_.move();
  }

 private:
  folly::IOBufQueue writeBuf_{folly::IOBufQueue::cacheChainLength()};
  folly::IOBufQueue flushedBuf_{folly::IOBufQueue::cacheChainLength()};
  bool fin_{false};
  std::optional<ResetStreamErrorCode> cancelCode_;
  MoQFrameWriter writer_{kVersionDraft18};
};

class RecordingControlCallback : public MoQControlCodec::ControlCallback {
 public:
  void onRequestOk(RequestOk ok, FrameType frameType) override {
    requestOk = std::move(ok);
    requestOkFrameType = frameType;
    callbacks.push_back(FrameType::REQUEST_OK);
  }

  void onPublishBlocked(PublishBlocked blocked) override {
    this->publishBlocked = std::move(blocked);
    callbacks.push_back(FrameType::PUBLISH_BLOCKED);
  }

  void onConnectionError(ErrorCode error) override {
    connectionError = error;
  }

  std::vector<FrameType> callbacks;
  std::optional<RequestOk> requestOk;
  std::optional<FrameType> requestOkFrameType;
  std::optional<PublishBlocked> publishBlocked;
  std::optional<ErrorCode> connectionError;
};

} // namespace

TEST(SubscribeTracksReplyTest, PublishBlockedBeforeOkIsSentAfterOk) {
  auto replyContext = std::make_shared<CapturingReplyContext>();
  SubscribeTracksReply reply(replyContext);
  const TrackNamespace suffix(std::vector<std::string>{"sports"});

  reply.publishBlocked(suffix, "highlights");
  EXPECT_TRUE(replyContext->empty());

  ASSERT_TRUE(reply.ok(RequestOk{.requestID = RequestID(7)}).hasValue());
  EXPECT_FALSE(replyContext->fin());

  auto serialized = replyContext->moveFlushed();
  ASSERT_NE(serialized, nullptr);

  RecordingControlCallback callback;
  MoQBidiStreamCodec bidiCodec(
      kVersionDraft18,
      &callback,
      /*allowedFrames=*/{FrameType::PUBLISH_BLOCKED},
      /*requestID=*/RequestID(7),
      /*okType=*/FrameType::REQUEST_OK);

  auto res = bidiCodec.onIngress(std::move(serialized), false);
  ASSERT_EQ(res, MoQCodec::ParseResult::CONTINUE);
  EXPECT_FALSE(callback.connectionError.has_value());

  ASSERT_EQ(callback.callbacks.size(), 2);
  EXPECT_EQ(callback.callbacks[0], FrameType::REQUEST_OK);
  EXPECT_EQ(callback.callbacks[1], FrameType::PUBLISH_BLOCKED);

  ASSERT_TRUE(callback.requestOk.has_value());
  EXPECT_EQ(callback.requestOk->requestID, RequestID(7));
  EXPECT_EQ(callback.requestOkFrameType, FrameType::REQUEST_OK);

  ASSERT_TRUE(callback.publishBlocked.has_value());
  EXPECT_EQ(callback.publishBlocked->trackNamespaceSuffix, suffix);
  EXPECT_EQ(callback.publishBlocked->trackName, "highlights");
}

TEST(SubscribeTracksReplyTest, ErrorAfterErrorIsRejected) {
  auto replyContext = std::make_shared<CapturingReplyContext>();
  SubscribeTracksReply reply(replyContext);
  const SubscribeTracksError error{
      RequestID(7), SubscribeTracksErrorCode::INTERNAL_ERROR, "boom"};

  ASSERT_TRUE(reply.error(error).hasValue());
  EXPECT_TRUE(replyContext->fin());

  auto secondError = reply.error(error);
  ASSERT_TRUE(secondError.hasError());
  EXPECT_EQ(secondError.error(), quic::TransportErrorCode::PROTOCOL_VIOLATION);
}

TEST(SubscribeTracksReplyTest, DoneBeforeOkFinsAfterOk) {
  auto replyContext = std::make_shared<CapturingReplyContext>();
  SubscribeTracksReply reply(replyContext);
  int onEndCalls = 0;
  reply.responderEnd().setOnEnd([&onEndCalls] { ++onEndCalls; });

  reply.subscribeTracksDone();
  reply.subscribeTracksDone(ResetStreamErrorCode::EXCESSIVE_LOAD);
  EXPECT_EQ(onEndCalls, 1);
  EXPECT_TRUE(replyContext->empty());
  EXPECT_FALSE(replyContext->fin());

  ASSERT_TRUE(reply.ok(RequestOk{.requestID = RequestID(7)}).hasValue());
  EXPECT_FALSE(replyContext->empty());
  EXPECT_TRUE(replyContext->fin());
  EXPECT_FALSE(replyContext->cancelCode().has_value());
}

TEST(SubscribeTracksReplyTest, DoneWithCodeBeforeOkResetsAfterOk) {
  auto replyContext = std::make_shared<CapturingReplyContext>();
  SubscribeTracksReply reply(replyContext);

  reply.subscribeTracksDone(ResetStreamErrorCode::EXCESSIVE_LOAD);
  EXPECT_FALSE(replyContext->cancelCode().has_value());

  ASSERT_TRUE(reply.ok(RequestOk{.requestID = RequestID(7)}).hasValue());
  EXPECT_FALSE(replyContext->empty());
  EXPECT_EQ(replyContext->cancelCode(), ResetStreamErrorCode::EXCESSIVE_LOAD);
}

TEST(SubscribeTracksReplyTest, DoneWithSessionCodeResetsWithInternalError) {
  auto replyContext = std::make_shared<CapturingReplyContext>();
  SubscribeTracksReply reply(replyContext);
  ASSERT_TRUE(reply.ok(RequestOk{.requestID = RequestID(7)}).hasValue());

  reply.subscribeTracksDone(ResetStreamErrorCode::SESSION_CLOSED);
  EXPECT_EQ(replyContext->cancelCode(), ResetStreamErrorCode::INTERNAL_ERROR);
}

// Draft 18+ only: SUBSCRIBE_TRACKS is a new message split out of
// SUBSCRIBE_NAMESPACE in draft 18.
using V18PlusSubscribeTracksTest = MoQSessionTest;

CO_TEST_P_X(Draft22Test, SubscribeTracksCarriesIncludePropertiesFalse) {
  co_await setupMoQSession();

  std::shared_ptr<MockSubscribeTracksHandle> mockHandle;
  EXPECT_CALL(*serverPublisher, subscribeTracks(_, _))
      .WillOnce(
          [&mockHandle](SubscribeTracks subTracks, auto /*tracksPublishHandle*/)
              -> folly::coro::movable_task<Publisher::SubscribeTracksResult> {
            EXPECT_FALSE(subTracks.includeProperties);
            mockHandle = std::make_shared<MockSubscribeTracksHandle>(
                SubscribeTracksOk({.requestID = subTracks.requestID}));
            co_return mockHandle;
          });

  auto request = getSubscribeTracks();
  request.includeProperties = false;
  auto result = co_await clientSession_->subscribeTracks(request);
  EXPECT_TRUE(result.hasValue());
  if (result.hasError()) {
    clientSession_->close(SessionCloseErrorCode::NO_ERROR);
    co_return;
  }

  folly::coro::Baton unsubscribed;
  EXPECT_CALL(*mockHandle, unsubscribeTracks(testing::_))
      .WillOnce([&unsubscribed]() { unsubscribed.post(); });
  result.value()->unsubscribeTracks();
  co_await unsubscribed;
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// The publisher clears its handler while answering the first of two
// SUBSCRIBE_TRACKS. The second gets an error.
CO_TEST_P_X(
    V18PlusSubscribeTracksTest,
    SubscribeTracksAfterPublishHandlerCleared) {
  co_await setupMoQSession();
  EXPECT_CALL(*serverPublisher, subscribeTracks(_, _))
      .WillOnce(
          [this](
              SubscribeTracks subTracks,
              auto) -> folly::coro::Task<Publisher::SubscribeTracksResult> {
            serverSession_->setPublishHandler(nullptr);
            co_return folly::makeUnexpected(
                SubscribeTracksError{
                    subTracks.requestID,
                    SubscribeTracksErrorCode::INTERNAL_ERROR,
                    "first"});
          });

  auto first = getSubscribeTracks();
  first.trackNamespacePrefix = TrackNamespace{{"first"}};
  auto second = getSubscribeTracks();
  second.trackNamespacePrefix = TrackNamespace{{"second"}};
  auto [firstRes, secondRes] = co_await folly::coro::collectAll(
      clientSession_->subscribeTracks(std::move(first)),
      clientSession_->subscribeTracks(std::move(second)));
  EXPECT_TRUE(firstRes.hasError());
  EXPECT_TRUE(secondRes.hasError());
  EXPECT_FALSE(serverSession_->isClosed());
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(V18PlusSubscribeTracksTest, SubscribeAndUnsubscribeTracks) {
  co_await setupMoQSession();

  std::shared_ptr<MockSubscribeTracksHandle> mockSubscribeTracksHandle;
  EXPECT_CALL(*serverPublisher, subscribeTracks(_, _))
      .WillOnce(
          testing::Invoke(
              [&mockSubscribeTracksHandle](
                  auto subTracks, auto tracksPublishHandle)
                  -> folly::coro::movable_task<
                      Publisher::SubscribeTracksResult> {
                EXPECT_NE(tracksPublishHandle, nullptr);
                if (tracksPublishHandle) {
                  tracksPublishHandle->publishBlocked(
                      TrackNamespace(std::vector<std::string>{"sports"}),
                      "highlights");
                }
                mockSubscribeTracksHandle =
                    std::make_shared<MockSubscribeTracksHandle>(
                        SubscribeTracksOk(
                            {.requestID = subTracks.requestID,
                             .requestSpecificParams = {}}));
                co_return mockSubscribeTracksHandle;
              }));

  auto result = co_await clientSession_->subscribeTracks(getSubscribeTracks());
  EXPECT_FALSE(result.hasError());

  folly::coro::Baton barricade;
  EXPECT_CALL(*mockSubscribeTracksHandle, unsubscribeTracks(testing::_))
      .WillOnce(testing::Invoke([&barricade]() { barricade.post(); }));
  result.value()->unsubscribeTracks();
  co_await barricade;
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(V18PlusSubscribeTracksTest, UnsubscribeTracksDeliversErrorCode) {
  co_await setupMoQSession();
  std::shared_ptr<MockSubscribeTracksHandle> serverHandle;
  EXPECT_CALL(*serverPublisher, subscribeTracks(_, _))
      .WillOnce(
          [&serverHandle](auto subTracks, auto)
              -> folly::coro::movable_task<Publisher::SubscribeTracksResult> {
            serverHandle =
                std::make_shared<MockSubscribeTracksHandle>(SubscribeTracksOk(
                    {.requestID = subTracks.requestID,
                     .requestSpecificParams = {}}));
            co_return serverHandle;
          });
  auto result = co_await clientSession_->subscribeTracks(getSubscribeTracks());
  CO_ASSERT_TRUE(result.hasValue());

  folly::coro::Baton unsubscribed;
  EXPECT_CALL(
      *serverHandle, unsubscribeTracks(ResetStreamErrorCode::EXCESSIVE_LOAD))
      .WillOnce([&unsubscribed] { unsubscribed.post(); });
  result.value()->unsubscribeTracks(ResetStreamErrorCode::EXCESSIVE_LOAD);
  co_await unsubscribed;
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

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

// Unsubscribing must release the caller's TracksPublishHandle without
// waiting for the peer to close its half of the stream.
CO_TEST_P_X(
    V18PlusSubscribeTracksTest,
    UnsubscribeTracksReleasesTracksPublishHandle) {
  co_await setupMoQSession();

  folly::coro::Baton serverSawUnsubscribe;
  std::shared_ptr<MockSubscribeTracksHandle> serverHandle;
  EXPECT_CALL(*serverPublisher, subscribeTracks(_, _))
      .WillOnce(
          [&](auto subTracks, auto /* tracksPublishHandle */)
              -> folly::coro::movable_task<Publisher::SubscribeTracksResult> {
            serverHandle =
                std::make_shared<MockSubscribeTracksHandle>(SubscribeTracksOk(
                    {.requestID = subTracks.requestID,
                     .requestSpecificParams = {}}));
            EXPECT_CALL(*serverHandle, unsubscribeTracks(testing::_))
                .WillOnce([&] { serverSawUnsubscribe.post(); });
            co_return serverHandle;
          });

  auto clientHandle =
      std::make_shared<testing::StrictMock<MockTracksPublishHandle>>();
  std::weak_ptr<Publisher::TracksPublishHandle> weakClientHandle = clientHandle;
  auto result = co_await clientSession_->subscribeTracks(
      getSubscribeTracks(), std::move(clientHandle));
  EXPECT_FALSE(result.hasError());
  if (result.hasValue()) {
    result.value()->unsubscribeTracks();
  }
  co_await serverSawUnsubscribe;
  co_await folly::coro::sleep(std::chrono::milliseconds(200));

  EXPECT_TRUE(weakClientHandle.expired());
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(
    V18PlusSubscribeTracksTest,
    SubscribeTracksNotSupportedNoPublisher) {
  // Don't install a publish handler on the server side — the relay should
  // reply with NOT_SUPPORTED.
  co_await setupMoQSession();
  serverSession_->setPublishHandler(nullptr);

  auto result = co_await clientSession_->subscribeTracks(getSubscribeTracks());
  EXPECT_TRUE(result.hasError());
  if (result.hasError()) {
    EXPECT_EQ(
        result.error().errorCode, SubscribeTracksErrorCode::NOT_SUPPORTED);
  }

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(V18PlusSubscribeTracksTest, SubscribeTracksAppReturnsError) {
  co_await setupMoQSession();

  EXPECT_CALL(*serverPublisher, subscribeTracks(_, _))
      .WillOnce(
          testing::Invoke(
              [](auto subTracks, auto /*tracksPublishHandle*/)
                  -> folly::coro::movable_task<
                      Publisher::SubscribeTracksResult> {
                co_return folly::makeUnexpected(
                    SubscribeTracksError{
                        subTracks.requestID,
                        SubscribeTracksErrorCode::INTERNAL_ERROR,
                        "boom"});
              }));

  auto result = co_await clientSession_->subscribeTracks(getSubscribeTracks());
  EXPECT_TRUE(result.hasError());
  if (result.hasError()) {
    EXPECT_EQ(
        result.error().errorCode, SubscribeTracksErrorCode::INTERNAL_ERROR);
    EXPECT_EQ(result.error().reasonPhrase, "boom");
  }

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(V18PlusSubscribeTracksTest, SubscribeTracksAppThrows) {
  co_await setupMoQSession();

  EXPECT_CALL(*serverPublisher, subscribeTracks(_, _))
      .WillOnce(
          testing::Invoke(
              [](auto /*subTracks*/, auto /*tracksPublishHandle*/)
                  -> folly::coro::movable_task<
                      Publisher::SubscribeTracksResult> {
                throw std::runtime_error("kaboom");
                co_return folly::makeUnexpected(SubscribeTracksError{});
              }));

  auto result = co_await clientSession_->subscribeTracks(getSubscribeTracks());
  EXPECT_TRUE(result.hasError());
  if (result.hasError()) {
    EXPECT_EQ(
        result.error().errorCode, SubscribeTracksErrorCode::INTERNAL_ERROR);
  }

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(V18PlusSubscribeTracksTest, UnsubscribeTracksAfterSessionClosed) {
  co_await setupMoQSession();

  EXPECT_CALL(*serverPublisher, subscribeTracks(_, _))
      .WillOnce(
          testing::Invoke(
              [](auto subTracks, auto /*tracksPublishHandle*/)
                  -> folly::coro::movable_task<
                      Publisher::SubscribeTracksResult> {
                co_return std::make_shared<MockSubscribeTracksHandle>(
                    SubscribeTracksOk(
                        {.requestID = subTracks.requestID,
                         .requestSpecificParams = {}}));
              }));

  auto result = co_await clientSession_->subscribeTracks(getSubscribeTracks());
  EXPECT_FALSE(result.hasError());

  // Closing the session first then unsubscribing should be a no-op (not a
  // crash).
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
  EXPECT_NO_THROW(result.value()->unsubscribeTracks());
}

// A subscribeTracks whose caller is cancelled before the reply must release
// the caller's handle and end the subscription at the peer.
CO_TEST_P_X(
    V18PlusSubscribeTracksTest,
    SubscribeTracksCallerCancelledBeforeOk) {
  co_await setupMoQSession();

  folly::coro::Baton serverSawSubscribeTracks;
  folly::coro::Baton releaseHandler;
  bool serverSawUnsubscribe = false;
  std::shared_ptr<MockSubscribeTracksHandle> serverHandle;
  EXPECT_CALL(*serverPublisher, subscribeTracks(_, _))
      .WillOnce(
          [&](auto subTracks, auto /* tracksPublishHandle */)
              -> folly::coro::movable_task<Publisher::SubscribeTracksResult> {
            serverSawSubscribeTracks.post();
            co_await releaseHandler;
            serverHandle =
                std::make_shared<MockSubscribeTracksHandle>(SubscribeTracksOk(
                    {.requestID = subTracks.requestID,
                     .requestSpecificParams = {}}));
            EXPECT_CALL(*serverHandle, unsubscribeTracks(testing::_))
                .WillRepeatedly([&] { serverSawUnsubscribe = true; });
            co_return serverHandle;
          });

  auto clientHandle =
      std::make_shared<testing::StrictMock<MockTracksPublishHandle>>();
  std::weak_ptr<Publisher::TracksPublishHandle> weakClientHandle = clientHandle;
  folly::CancellationSource cancelSource;
  auto subscribeTracksFut =
      folly::coro::co_withExecutor(
          &eventBase_,
          folly::coro::co_withCancellation(
              cancelSource.getToken(),
              clientSession_->subscribeTracks(
                  getSubscribeTracks(), std::move(clientHandle))))
          .start()
          .via(&eventBase_);
  co_await serverSawSubscribeTracks;

  cancelSource.requestCancellation();
  EXPECT_THROW(
      co_await std::move(subscribeTracksFut), folly::OperationCancelled);
  releaseHandler.post();
  co_await folly::coro::sleep(std::chrono::milliseconds(200));

  EXPECT_TRUE(weakClientHandle.expired());
  EXPECT_TRUE(serverSawUnsubscribe);
  if (serverHandle) {
    testing::Mock::VerifyAndClearExpectations(serverHandle.get());
  }
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// The SUBSCRIBE_TRACKS reply is read in the same event-loop turn in which the
// caller is cancelled, so it is processed before the caller resumes. The
// cancellation must still release the caller's handle and end the
// subscription at the peer.
CO_TEST_P_X(V18PlusSubscribeTracksTest, SubscribeTracksCancelledWhileOkQueued) {
  co_await setupMoQSession();

  folly::coro::Baton serverSawSubscribeTracks;
  folly::coro::Baton releaseHandler;
  bool serverSawUnsubscribe = false;
  std::shared_ptr<MockSubscribeTracksHandle> serverHandle;
  EXPECT_CALL(*serverPublisher, subscribeTracks(_, _))
      .WillOnce(
          [&](auto subTracks, auto /* tracksPublishHandle */)
              -> folly::coro::movable_task<Publisher::SubscribeTracksResult> {
            serverSawSubscribeTracks.post();
            co_await releaseHandler;
            serverHandle =
                std::make_shared<MockSubscribeTracksHandle>(SubscribeTracksOk(
                    {.requestID = subTracks.requestID,
                     .requestSpecificParams = {}}));
            EXPECT_CALL(*serverHandle, unsubscribeTracks(testing::_))
                .WillRepeatedly([&] { serverSawUnsubscribe = true; });
            co_return serverHandle;
          });

  auto clientHandle =
      std::make_shared<testing::StrictMock<MockTracksPublishHandle>>();
  std::weak_ptr<Publisher::TracksPublishHandle> weakClientHandle = clientHandle;
  folly::CancellationSource cancelSource;
  auto subscribeTracksFut =
      folly::coro::co_withExecutor(
          &eventBase_,
          folly::coro::co_withCancellation(
              cancelSource.getToken(),
              clientSession_->subscribeTracks(
                  getSubscribeTracks(), std::move(clientHandle))))
          .start()
          .via(&eventBase_);
  co_await serverSawSubscribeTracks;

  // The request's own bidi is the only client-initiated one on draft 18.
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
      co_await std::move(subscribeTracksFut), folly::OperationCancelled);
  co_await folly::coro::sleep(std::chrono::milliseconds(200));

  EXPECT_TRUE(weakClientHandle.expired());
  EXPECT_TRUE(serverSawUnsubscribe);
  if (serverHandle) {
    testing::Mock::VerifyAndClearExpectations(serverHandle.get());
  }
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// The subscriber's handle receives the publisher's value: nullopt for a clean
// end and the code for a cancel. The publisher's handle does not see either
// end as an unsubscribe.
CO_TEST_P_X(V18PlusSubscribeTracksTest, SubscribeTracksDoneDeliversError) {
  co_await setupMoQSession();
  std::vector<std::shared_ptr<Publisher::TracksPublishHandle>>
      serverPublishHandles;
  EXPECT_CALL(*serverPublisher, subscribeTracks(_, _))
      .Times(2)
      .WillRepeatedly([&serverPublishHandles](
                          const auto& subTracks, auto tracksPublishHandle) {
        serverPublishHandles.push_back(std::move(tracksPublishHandle));
        auto handle =
            std::make_shared<MockSubscribeTracksHandle>(SubscribeTracksOk(
                {.requestID = subTracks.requestID,
                 .requestSpecificParams = {}}));
        EXPECT_CALL(*handle, unsubscribeTracks(_)).Times(0);
        return folly::coro::makeTask(
            Publisher::SubscribeTracksResult(std::move(handle)));
      });
  auto cleanHandle = std::make_shared<MockTracksPublishHandle>();
  auto codeHandle = std::make_shared<MockTracksPublishHandle>();
  auto clean = co_await clientSession_->subscribeTracks(
      getSubscribeTracks(), cleanHandle);
  auto coded = co_await clientSession_->subscribeTracks(
      getSubscribeTracks(), codeHandle);
  CO_ASSERT_TRUE(clean.hasValue());
  CO_ASSERT_TRUE(coded.hasValue());
  CO_ASSERT_EQ(serverPublishHandles.size(), 2);

  folly::coro::Baton cleanEnded;
  folly::coro::Baton codeEnded;
  EXPECT_CALL(
      *cleanHandle, subscribeTracksDone(std::optional<ResetStreamErrorCode>()))
      .WillOnce([&cleanEnded] { cleanEnded.post(); });
  EXPECT_CALL(
      *codeHandle,
      subscribeTracksDone(
          std::optional<ResetStreamErrorCode>(
              ResetStreamErrorCode::EXCESSIVE_LOAD)))
      .WillOnce([&codeEnded] { codeEnded.post(); });
  serverPublishHandles[0]->subscribeTracksDone();
  serverPublishHandles[1]->subscribeTracksDone(
      ResetStreamErrorCode::EXCESSIVE_LOAD);
  co_await cleanEnded;
  co_await codeEnded;
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// A publisher that ends the request while answering it still sends the OK,
// followed by the end.
CO_TEST_P_X(V18PlusSubscribeTracksTest, SubscribeTracksDoneBeforeOk) {
  co_await setupMoQSession();
  EXPECT_CALL(*serverPublisher, subscribeTracks(_, _))
      .WillOnce(
          [](auto subTracks, auto tracksPublishHandle)
              -> folly::coro::movable_task<Publisher::SubscribeTracksResult> {
            tracksPublishHandle->subscribeTracksDone();
            auto handle =
                std::make_shared<MockSubscribeTracksHandle>(SubscribeTracksOk(
                    {.requestID = subTracks.requestID,
                     .requestSpecificParams = {}}));
            EXPECT_CALL(*handle, unsubscribeTracks(_)).Times(0);
            co_return handle;
          });
  auto clientHandle = std::make_shared<MockTracksPublishHandle>();
  folly::coro::Baton ended;
  EXPECT_CALL(
      *clientHandle, subscribeTracksDone(std::optional<ResetStreamErrorCode>()))
      .WillOnce([&ended] { ended.post(); });
  auto res = co_await clientSession_->subscribeTracks(
      getSubscribeTracks(), clientHandle);
  EXPECT_TRUE(res.hasValue());
  co_await ended;
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(
    V18PlusSubscribeTracksTest,
    SessionCloseEndsSubscribeTracksConsumer) {
  co_await setupMoQSession();
  EXPECT_CALL(*serverPublisher, subscribeTracks(_, _))
      .WillOnce(
          [](auto subTracks, auto)
              -> folly::coro::movable_task<Publisher::SubscribeTracksResult> {
            co_return std::make_shared<MockSubscribeTracksHandle>(
                SubscribeTracksOk(
                    {.requestID = subTracks.requestID,
                     .requestSpecificParams = {}}));
          });
  auto clientHandle = std::make_shared<MockTracksPublishHandle>();
  auto res = co_await clientSession_->subscribeTracks(
      getSubscribeTracks(), clientHandle);
  CO_ASSERT_TRUE(res.hasValue());

  EXPECT_CALL(
      *clientHandle,
      subscribeTracksDone(
          std::optional<ResetStreamErrorCode>(
              ResetStreamErrorCode::SESSION_CLOSED)));
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// Before draft 18, subscribeTracks rides SUBSCRIBE_NAMESPACE, and the
// publisher's end of that reaches the TracksPublishHandle.
CO_TEST_P_X(PreDraft18Test, SubscribeTracksFallbackDeliversDone) {
  co_await setupMoQSession();
  std::shared_ptr<Publisher::NamespacePublishHandle> serverPublishHandle;
  EXPECT_CALL(*serverPublisher, subscribeNamespace(_, _))
      .WillOnce(
          [&serverPublishHandle](auto subNs, auto publishHandle)
              -> folly::coro::movable_task<
                  Publisher::SubscribeNamespaceResult> {
            serverPublishHandle = std::move(publishHandle);
            co_return std::make_shared<MockSubscribeNamespaceHandle>(
                SubscribeNamespaceOk(
                    {.requestID = subNs.requestID,
                     .requestSpecificParams = {}}));
          });
  auto clientHandle = std::make_shared<MockTracksPublishHandle>();
  auto res = co_await clientSession_->subscribeTracks(
      getSubscribeTracks(), clientHandle);
  CO_ASSERT_TRUE(res.hasValue());

  folly::coro::Baton ended;
  EXPECT_CALL(
      *clientHandle,
      subscribeTracksDone(
          std::optional<ResetStreamErrorCode>(
              ResetStreamErrorCode::EXCESSIVE_LOAD)))
      .WillOnce([&ended] { ended.post(); });
  serverPublishHandle->subscribeNamespaceDone(
      ResetStreamErrorCode::EXCESSIVE_LOAD);
  co_await ended;
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

INSTANTIATE_TEST_SUITE_P(
    V18PlusSubscribeTracksTest,
    V18PlusSubscribeTracksTest,
    testing::Values(
        VersionParams{{kVersionDraft18}, kVersionDraft18},
        VersionParams{{kVersionDraft22}, kVersionDraft22}),
    versionParamsName);
