/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "moxygen/MoQTrackProperties.h"
#include "moxygen/test/MoQSessionTestCommon.h"
#include "moxygen/test/MockMoQSession.h"

using namespace moxygen;
using namespace moxygen::test;
using testing::_;

// === TRACK STATUS tests ===

class TrackStatusTest : public MoQSessionTest {};
class Draft16TrackStatusTest : public MoQSessionTest {};

CO_TEST_P_X(Draft22Test, TrackStatusOmitsUnrequestedTrackProperties) {
  co_await setupMoQSession();
  EXPECT_CALL(*serverPublisherStatsCallback_, onTrackStatus());
  EXPECT_CALL(*clientSubscriberStatsCallback_, onTrackStatus());
  EXPECT_CALL(*serverPublisher, trackStatus(_))
      .WillOnce(
          [](TrackStatus request)
              -> folly::coro::movable_task<Publisher::TrackStatusResult> {
            EXPECT_FALSE(request.includeProperties);
            auto ok = makeTrackStatusOkResult(request, AbsoluteLocation{0, 0});
            ok.trackProperties.insertMutableExtension(
                Extension{kPublisherPriorityExtensionType, 100});
            co_return ok;
          });

  auto request = getTrackStatus();
  request.includeProperties = false;
  auto result = co_await clientSession_->trackStatus(request);
  EXPECT_TRUE(result.hasValue());
  if (result.hasError()) {
    clientSession_->close(SessionCloseErrorCode::NO_ERROR);
    co_return;
  }
  EXPECT_TRUE(result->trackProperties.empty());

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(TrackStatusTest, TrackStatusOk) {
  co_await setupMoQSession();
  EXPECT_CALL(*serverPublisherStatsCallback_, onTrackStatus());
  EXPECT_CALL(*clientSubscriberStatsCallback_, onTrackStatus());
  EXPECT_CALL(*serverPublisher, trackStatus(_))
      .WillOnce(
          testing::Invoke(
              [](TrackStatus request)
                  -> folly::coro::movable_task<Publisher::TrackStatusResult> {
                co_return makeTrackStatusOkResult(
                    request, AbsoluteLocation{0, 0});
              }));
  auto res = co_await clientSession_->trackStatus(getTrackStatus());
  EXPECT_FALSE(res.hasError());
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(TrackStatusTest, FailedWriteDoesNotReachPeer) {
  co_await setupMoQSession();
  EXPECT_CALL(*serverPublisherStatsCallback_, onTrackStatus());
  EXPECT_CALL(*clientSubscriberStatsCallback_, onTrackStatus()).Times(2);
  EXPECT_CALL(*serverPublisher, trackStatus(_))
      .WillOnce(
          [](TrackStatus request)
              -> folly::coro::movable_task<Publisher::TrackStatusResult> {
            co_return makeTrackStatusOkResult(request, AbsoluteLocation{0, 0});
          });

  auto invalid = getTrackStatus();
  CO_ASSERT_TRUE(
      invalid.params.insertParam(Parameter(0xBEEF, std::string("unregistered")))
          .hasValue());
  auto failed = co_await clientSession_->trackStatus(std::move(invalid));
  EXPECT_TRUE(failed.hasError());

  auto valid = co_await clientSession_->trackStatus(getTrackStatus());
  EXPECT_TRUE(valid.hasValue());
  EXPECT_FALSE(serverSession_->isClosed());
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(Draft16TrackStatusTest, TrackStatusExceptionReleasesRequestID) {
  co_await setupMoQSession();
  auto initialMaxRequestID = serverSession_->maxRequestID();
  EXPECT_CALL(*serverPublisherStatsCallback_, onTrackStatus());
  EXPECT_CALL(*clientSubscriberStatsCallback_, onTrackStatus());
  // Publisher throws an exception — handleTrackStatus must not crash and
  // must still retire the request ID.
  EXPECT_CALL(*serverPublisher, trackStatus(_))
      .WillOnce(
          testing::Invoke(
              [](TrackStatus)
                  -> folly::coro::movable_task<Publisher::TrackStatusResult> {
                co_yield folly::coro::co_error(
                    std::runtime_error("trackStatus exploded"));
              }));
  auto res = co_await clientSession_->trackStatus(getTrackStatus());
  EXPECT_TRUE(res.hasError());
  co_await folly::coro::co_reschedule_on_current_executor;
  // The server should have retired the request ID despite the exception.
  EXPECT_GT(serverSession_->maxRequestID(), initialMaxRequestID);
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
// Draft-18 mirror of TrackStatusExceptionReleasesRequestID: when the
// publisher throws, the trackStatus bidi must reach terminal state on both
// halves so the QUIC bidi-stream credit is returned and a subsequent request
// can be issued under a tight stream limit.
CO_TEST_P_X(Draft18Test, TrackStatusExceptionReleasesBidiStreamCredit) {
  clientWt_->setMaxLocalBidiStreams(1);
  co_await setupMoQSession();

  EXPECT_CALL(*serverPublisherStatsCallback_, onTrackStatus()).Times(2);
  EXPECT_CALL(*clientSubscriberStatsCallback_, onTrackStatus()).Times(2);
  EXPECT_CALL(*serverPublisher, trackStatus(_))
      .WillOnce(
          [](TrackStatus)
              -> folly::coro::movable_task<Publisher::TrackStatusResult> {
            co_yield folly::coro::co_error(
                std::runtime_error("trackStatus exploded"));
          })
      .WillOnce(
          [](TrackStatus request)
              -> folly::coro::movable_task<Publisher::TrackStatusResult> {
            co_return makeTrackStatusOkResult(request, AbsoluteLocation{0, 0});
          });

  auto first = co_await clientSession_->trackStatus(getTrackStatus());
  EXPECT_TRUE(first.hasError());
  // Let both peers complete their FIN/RST handshake on the bidi.
  co_await folly::coro::co_reschedule_on_current_executor;
  co_await folly::coro::co_reschedule_on_current_executor;

  // Credit must be replenished — second trackStatus succeeds.
  auto second = co_await clientSession_->trackStatus(getTrackStatus());
  EXPECT_FALSE(second.hasError());

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
CO_TEST_P_X(TrackStatusTest, TrackStatusWithAuthorizationToken) {
  co_await setupMoQSession();
  EXPECT_CALL(*serverPublisherStatsCallback_, onTrackStatus());
  EXPECT_CALL(*clientSubscriberStatsCallback_, onTrackStatus());
  EXPECT_CALL(*serverPublisher, trackStatus(_))
      .WillOnce(
          testing::Invoke(
              [](TrackStatus request)
                  -> folly::coro::movable_task<Publisher::TrackStatusResult> {
                EXPECT_EQ(request.params.size(), 5);
                auto verifyParam = [](const auto& param,
                                      const std::string& expectedTokenValue) {
                  return param.key ==
                      folly::to_underlying(
                             TrackRequestParamKey::AUTHORIZATION_TOKEN) &&
                      param.asAuthToken.tokenType == 0 &&
                      param.asAuthToken.tokenValue == expectedTokenValue;
                };

                EXPECT_TRUE(verifyParam(request.params.at(0), "abc"));
                EXPECT_TRUE(
                    verifyParam(request.params.at(1), std::string(20, 'x')));
                EXPECT_TRUE(verifyParam(request.params.at(2), "abcd"));
                EXPECT_TRUE(verifyParam(request.params.at(3), "abcd"));
                EXPECT_TRUE(verifyParam(request.params.at(4), "xyzw"))
                    << "'" << request.params.at(4).asAuthToken.tokenValue;

                co_return makeTrackStatusOkResult(
                    request, AbsoluteLocation{0, 0});
              }));
  TrackStatus request = getTrackStatus();
  auto addAuthToken = [](auto& params, const AuthToken& token) {
    params.insertParam(Parameter(
        folly::to_underlying(TrackRequestParamKey::AUTHORIZATION_TOKEN),
        token));
  };

  addAuthToken(request.params, {0, "abc", AuthToken::DontRegister});
  addAuthToken(request.params, {0, std::string(20, 'x'), AuthToken::Register});
  addAuthToken(request.params, {0, "abcd", AuthToken::Register});
  addAuthToken(request.params, {0, "abcd", AuthToken::Register});
  addAuthToken(request.params, {0, "xyzw", AuthToken::Register});
  auto res = co_await clientSession_->trackStatus(request);
  EXPECT_FALSE(res.hasError());
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(TrackStatusTest, TrackStatusPublisherException) {
  co_await setupMoQSession();
  // The server has initialMaxRequestID_=4 (kTestMaxRequestID *
  // getRequestIDMultiplier). Each trackStatus uses one request ID. If
  // retireRequestID is not called after the exception, request IDs leak and
  // eventually the client cannot send more requests.
  auto numRequests = initialMaxRequestID_ + 1;
  EXPECT_CALL(*serverPublisherStatsCallback_, onTrackStatus())
      .Times(numRequests);
  EXPECT_CALL(*clientSubscriberStatsCallback_, onTrackStatus())
      .Times(numRequests);
  EXPECT_CALL(*serverPublisher, trackStatus(_))
      .WillRepeatedly(
          testing::Invoke(
              [](TrackStatus)
                  -> folly::coro::movable_task<Publisher::TrackStatusResult> {
                throw std::runtime_error("publisher exploded");
                co_return makeTrackStatusOkResult({}, AbsoluteLocation{0, 0});
              }));
  // Send enough requests to exhaust request IDs if they are leaked
  for (uint64_t i = 0; i < numRequests; i++) {
    auto res = co_await clientSession_->trackStatus(getTrackStatus());
    EXPECT_TRUE(res.hasError())
        << "Request " << i << " should have returned an error";
    EXPECT_EQ(res.error().errorCode, TrackStatusErrorCode::INTERNAL_ERROR);
    // Allow the server-side fire-and-forget coroutine to complete
    co_await folly::coro::co_reschedule_on_current_executor;
    co_await folly::coro::co_reschedule_on_current_executor;
  }
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

INSTANTIATE_TEST_SUITE_P(
    TrackStatusTest,
    TrackStatusTest,
    testing::Values(
        VersionParams{{kVersionDraft16}, kVersionDraft16},
        VersionParams{{kVersionDraft18}, kVersionDraft18},
        VersionParams{{kVersionDraft22}, kVersionDraft22}),
    versionParamsName);

INSTANTIATE_TEST_SUITE_P(
    Draft16TrackStatusTest,
    Draft16TrackStatusTest,
    testing::Values(VersionParams{{kVersionDraft16}, kVersionDraft16}),
    versionParamsName);

// === Track Properties validation tests for REQUEST_OK (draft 18+) ===

namespace {

// Test fixture exposes the protected helper so we can directly exercise the
// draft-18 Track Properties validation that BOTH MoQSession::onRequestOk and
// MoQRelaySession::onRequestOk delegate to. Testing the shared helper covers
// both code paths.
class ValidatorSession : public MockMoQSession {
 public:
  using MockMoQSession::MockMoQSession;
  using MoQSession::validateRequestOkParams;
  using MoQSession::validateRequestOkTrackProperties;
};

class CloseCallbackRecorder : public MoQSession::MoQSessionCloseCallback {
 public:
  void onMoQSessionClosed(
      SessionCloseErrorCode error,
      folly::Optional<uint32_t> /*wtError*/) override {
    closed = true;
    lastError = error;
  }
  bool closed{false};
  SessionCloseErrorCode lastError{SessionCloseErrorCode::NO_ERROR};
};

std::shared_ptr<testing::NiceMock<ValidatorSession>> makeValidatorSession(
    uint64_t version) {
  auto session = std::make_shared<testing::NiceMock<ValidatorSession>>();
  ON_CALL(*session, getNegotiatedVersion())
      .WillByDefault(testing::Return(version));
  return session;
}

RequestOk makeRequestOkWithProperty() {
  RequestOk requestOk;
  requestOk.requestID = RequestID(1);
  requestOk.trackProperties.insertMutableExtension(
      Extension{kPublisherPriorityExtensionType, 50});
  return requestOk;
}

} // namespace

TEST(MoQSessionRequestOkTrackPropertiesValidation, AllowsTrackStatusOk) {
  auto session = makeValidatorSession(kVersionDraft18);
  auto requestOk = makeRequestOkWithProperty();
  EXPECT_TRUE(session->validateRequestOkTrackProperties(
      requestOk, FrameType::TRACK_STATUS_OK));
}

TEST(MoQSessionRequestOkTrackPropertiesValidation, AllowsEmptyTrackProperties) {
  auto session = makeValidatorSession(kVersionDraft18);
  RequestOk requestOk;
  requestOk.requestID = RequestID(1);
  // trackProperties intentionally empty.

  for (auto frameType :
       {FrameType::REQUEST_OK,
        FrameType::PUBLISH_NAMESPACE_OK,
        FrameType::SUBSCRIBE_NAMESPACE_OK,
        FrameType::PUBLISH_OK}) {
    EXPECT_TRUE(
        session->validateRequestOkTrackProperties(requestOk, frameType));
  }
}

TEST(
    MoQSessionRequestOkTrackPropertiesValidation,
    RejectsTrackPropertiesForNonTrackStatusOk) {
  // Each non-TRACK_STATUS_OK frame type with non-empty trackProperties must
  // cause the session to close with PROTOCOL_VIOLATION. This is the rule that
  // MoQRelaySession::onRequestOk previously bypassed; covered here via the
  // shared helper that both onRequestOk implementations now call.
  for (auto frameType :
       {FrameType::REQUEST_OK,
        FrameType::PUBLISH_NAMESPACE_OK,
        FrameType::SUBSCRIBE_NAMESPACE_OK,
        FrameType::PUBLISH_OK}) {
    auto session = makeValidatorSession(kVersionDraft18);
    CloseCallbackRecorder recorder;
    session->setSessionCloseCallback(&recorder);
    auto requestOk = makeRequestOkWithProperty();

    EXPECT_FALSE(
        session->validateRequestOkTrackProperties(requestOk, frameType))
        << "frameType=" << folly::to_underlying(frameType);
    EXPECT_TRUE(session->isClosed())
        << "frameType=" << folly::to_underlying(frameType);
    EXPECT_TRUE(recorder.closed)
        << "frameType=" << folly::to_underlying(frameType);
    EXPECT_EQ(recorder.lastError, SessionCloseErrorCode::PROTOCOL_VIOLATION)
        << "frameType=" << folly::to_underlying(frameType);
  }
}

TEST(
    MoQSessionRequestOkTrackPropertiesValidation,
    PreDraft18AllowsTrackPropertiesForAnyFrameType) {
  // The validator is a no-op for drafts that don't have Track Properties on
  // REQUEST_OK. The helper accepts whatever is on the struct; it is the
  // wire-level writer/parser that drops the field for those versions.
  auto session = makeValidatorSession(kVersionDraft17);
  auto requestOk = makeRequestOkWithProperty();

  EXPECT_TRUE(session->validateRequestOkTrackProperties(
      requestOk, FrameType::REQUEST_OK));
  EXPECT_FALSE(session->isClosed());
}

// === Param validation tests for REQUEST_OK shorthands (draft 18+) ===
//
// REQUEST_OK is parsed against the union of params allowed for any shorthand
// (e.g. OBJECT_DELIVERY_TIMEOUT lists REQUEST_OK so PUBLISH_OK passes). Once
// the shorthand resolves, generic params not allowed for it must be rejected.
// Both MoQSession::onRequestOk and MoQRelaySession::onRequestOk delegate to the
// shared validateRequestOkParams helper.

namespace {
RequestOk makeRequestOkWithObjectDeliveryTimeout() {
  RequestOk requestOk;
  requestOk.requestID = RequestID(1);
  requestOk.params.setMajorVersion(getDraftMajorVersion(kVersionDraft18));
  requestOk.params.insertParam(Parameter(
      folly::to_underlying(TrackRequestParamKey::OBJECT_DELIVERY_TIMEOUT),
      uint64_t(1000)));
  return requestOk;
}
} // namespace

TEST(
    MoQSessionRequestOkParamsValidation,
    AllowsObjectDeliveryTimeoutForPublishOk) {
  auto session = makeValidatorSession(kVersionDraft18);
  auto requestOk = makeRequestOkWithObjectDeliveryTimeout();
  EXPECT_TRUE(
      session->validateRequestOkParams(requestOk, FrameType::PUBLISH_OK));
  EXPECT_FALSE(session->isClosed());
}

TEST(
    MoQSessionRequestOkParamsValidation,
    RejectsObjectDeliveryTimeoutForNonPublishOkShorthands) {
  // OBJECT_DELIVERY_TIMEOUT is valid for PUBLISH_OK but not for these
  // REQUEST_OK shorthands (spec 10.2.4). The parser accepts the superset;
  // resolution must reject it here with PROTOCOL_VIOLATION.
  for (auto frameType :
       {FrameType::TRACK_STATUS_OK,
        FrameType::SUBSCRIBE_NAMESPACE_OK,
        FrameType::PUBLISH_NAMESPACE_OK}) {
    auto session = makeValidatorSession(kVersionDraft18);
    CloseCallbackRecorder recorder;
    session->setSessionCloseCallback(&recorder);
    auto requestOk = makeRequestOkWithObjectDeliveryTimeout();

    EXPECT_FALSE(session->validateRequestOkParams(requestOk, frameType))
        << "frameType=" << folly::to_underlying(frameType);
    EXPECT_TRUE(session->isClosed())
        << "frameType=" << folly::to_underlying(frameType);
    EXPECT_EQ(recorder.lastError, SessionCloseErrorCode::PROTOCOL_VIOLATION)
        << "frameType=" << folly::to_underlying(frameType);
  }
}

TEST(MoQSessionRequestOkParamsValidation, NewGroupRequestOnlyForPublishOk) {
  for (auto frameType :
       {FrameType::PUBLISH_OK,
        FrameType::REQUEST_OK,
        FrameType::TRACK_STATUS_OK,
        FrameType::SUBSCRIBE_NAMESPACE_OK,
        FrameType::PUBLISH_NAMESPACE_OK}) {
    SCOPED_TRACE(folly::to_underlying(frameType));
    auto session = makeValidatorSession(kVersionDraft18);
    CloseCallbackRecorder recorder;
    session->setSessionCloseCallback(&recorder);
    RequestOk requestOk;
    requestOk.requestID = RequestID(1);
    requestOk.params.setMajorVersion(getDraftMajorVersion(kVersionDraft18));
    ASSERT_TRUE(
        requestOk.params
            .insertParam(Parameter(
                folly::to_underlying(TrackRequestParamKey::NEW_GROUP_REQUEST),
                uint64_t(3)))
            .hasValue());

    const bool isPublishOk = frameType == FrameType::PUBLISH_OK;
    EXPECT_EQ(
        session->validateRequestOkParams(requestOk, frameType), isPublishOk);
    EXPECT_EQ(session->isClosed(), !isPublishOk);
    if (!isPublishOk) {
      EXPECT_EQ(recorder.lastError, SessionCloseErrorCode::PROTOCOL_VIOLATION);
    }
  }
}

TEST(MoQSessionRequestOkParamsValidation, PreDraft18SkipsParamValidation) {
  // Pre-18 each shorthand had its own frame type, so there is no superset to
  // re-check; the validator is a no-op.
  auto session = makeValidatorSession(kVersionDraft17);
  RequestOk requestOk;
  requestOk.requestID = RequestID(1);
  EXPECT_TRUE(
      session->validateRequestOkParams(requestOk, FrameType::TRACK_STATUS_OK));
  EXPECT_FALSE(session->isClosed());
}

// Peer FINs the TRACK_STATUS bidi before TRACK_STATUS_OK / TRACK_STATUS_ERROR;
// the sender's coroutine must resolve with a synthesized TrackStatusError.
CO_TEST_P_X(Draft18Test, TrackStatusFailsOnPeerFinWithoutReply) {
  co_await setupMoQSession();

  folly::coro::Baton serverSawRequest;
  folly::coro::Baton releaseHandler;
  EXPECT_CALL(*serverPublisher, trackStatus(_))
      .WillOnce(
          [&](TrackStatus request)
              -> folly::coro::movable_task<Publisher::TrackStatusResult> {
            serverSawRequest.post();
            co_await releaseHandler;
            co_return makeTrackStatusOkResult(request);
          });

  std::optional<TrackStatusErrorCode> errorCode;
  folly::coro::Baton done;
  folly::coro::co_withExecutor(
      MoQExecutor_.get(),
      folly::coro::co_invoke([&]() -> folly::coro::movable_task<void> {
        auto result = co_await clientSession_->trackStatus(getTrackStatus());
        if (result.hasError()) {
          errorCode = result.error().errorCode;
        }
        done.post();
      }))
      .start();

  co_await serverSawRequest;
  serverWt_->writeHandles.at(0)->writeStreamData(
      nullptr, /*fin=*/true, nullptr);

  co_await done;
  EXPECT_TRUE(errorCode.has_value());
  if (errorCode.has_value()) {
    EXPECT_EQ(*errorCode, TrackStatusErrorCode::CANCELLED);
  }

  releaseHandler.post();
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
