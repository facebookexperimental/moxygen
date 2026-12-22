/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <folly/coro/Timeout.h>
#include <folly/logging/xlog.h>
#include <proxygen/lib/http/webtransport/test/FakeSharedWebTransport.h>
#include <quic/client/QuicClientTransport.h>
#include <quic/common/events/FollyQuicEventBase.h>
#include <quic/common/udpsocket/FollyQuicAsyncUDPSocket.h>
#include <quic/fizz/client/handshake/FizzClientQuicHandshakeContext.h>
#include <stdexcept>
#include "moxygen/MoQServerBase.h"
#include "moxygen/test/MoQSessionTestCommon.h"

#include <quic/api/test/MockQuicSocket.h>

using namespace moxygen;
using namespace moxygen::test;
using testing::_;

// Missing Test Cases
// ===
// getTrack by alias (subscribe with stream)
// getTrack with invalid alias and subscribe ID
// receive non-normal object
// onObjectPayload maps to non-existent object in TrackHandle
// onSubscribeOk/Error/Done with unknown ID
// onMaxRequestID with ID == 0 {no setup param}
// onFetchCancel with no publish data
// onConnectionError
// control message write failures
// order on invalid pub track
// publishStreamPerObject
// publish with payloadOffset > 0
// createUniStream fails
// publish invalid group/object per forward pref
// publish without length
// publish object larger than length
// datagrams
// write stream data fails for object
// publish with stream EOM

// === SETUP and GENERAL tests ===

using MoQVersionNegotiationTest = MoQSessionTest;

INSTANTIATE_TEST_SUITE_P(
    MoQVersionNegotiationTest,
    MoQVersionNegotiationTest,
    testing::ValuesIn(getSupportedVersionParams()),
    versionParamsName);
TEST_P(MoQVersionNegotiationTest, Setup) {
  folly::coro::blockingWait(setupMoQSession(), getExecutor());
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// start() hands the control loops to the executor, and the owner may close
// and release the session before the executor runs them. ASan reports a loop
// that reads the session after that. No weak_ptr here: one would keep the
// make_shared allocation alive and hide the read.
TEST_P(MoQVersionNegotiationTest, ReleasedBeforeControlLoopsRun) {
  clientSession_->start();
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
  clientSession_.reset();
  for (int i = 0; i < 10; ++i) {
    eventBase_.loopOnce(EVLOOP_NONBLOCK);
  }
}

TEST_P(MoQVersionNegotiationTest, ReleasedWithoutCloseBeforeControlLoopsRun) {
  clientSession_->start();
  // serverWt_ would otherwise report the session end to the freed client.
  serverWt_->setPeerHandler(nullptr);
  clientSession_.reset();
  for (int i = 0; i < 10; ++i) {
    eventBase_.loopOnce(EVLOOP_NONBLOCK);
  }
}
using CurrentVersionOnly = MoQSessionTest;

class SetupTokenCacheTest : public MoQSessionTest {
 public:
  folly::Try<moxygen::Setup> onClientSetup(
      moxygen::Setup setup,
      const std::shared_ptr<MoQSession>&) override {
    receivedSetup_ = true;
    std::vector<std::tuple<uint64_t, std::string, std::optional<uint64_t>>>
        setupTokens;
    for (const auto& param : setup.params) {
      if (param.key == folly::to_underlying(SetupKey::AUTHORIZATION_TOKEN)) {
        setupTokens.emplace_back(
            param.asAuthToken.tokenType,
            param.asAuthToken.tokenValue,
            param.asAuthToken.alias);
      }
    }
    EXPECT_EQ(setupTokens, expectedSetupTokens_);

    moxygen::Setup serverSetup;
    serverSetup.params.insertParam(
        SetupParameter{
            folly::to_underlying(SetupKey::MAX_REQUEST_ID),
            initialMaxRequestID_});
    serverSetup.params.insertParam(
        SetupParameter{
            folly::to_underlying(SetupKey::MAX_AUTH_TOKEN_CACHE_SIZE),
            finalCacheSize_});
    return folly::Try<moxygen::Setup>(std::move(serverSetup));
  }

  folly::coro::movable_task<Publisher::TrackStatusResult> validateTrackStatus(
      TrackStatus request) {
    EXPECT_EQ(request.params.size(), 1);
    if (request.params.size() != 1) {
      co_return makeTrackStatusOkResult(request, AbsoluteLocation{0, 0});
    }
    const auto& token = request.params.at(0).asAuthToken;
    const auto& expectedValue =
        requestIndex_ == 0 ? retainedToken_ : evictedToken_;
    const auto expectedAlias = requestIndex_ == 0 ? 0 : reregisteredAlias_;
    EXPECT_EQ(token.tokenType, 7);
    EXPECT_EQ(token.tokenValue, expectedValue);
    EXPECT_EQ(token.alias, expectedAlias);
    ++requestIndex_;
    co_return makeTrackStatusOkResult(request, AbsoluteLocation{0, 0});
  }

  folly::coro::Task<Publisher::TrackStatusResult> recordTrackStatusTokens(
      TrackStatus request) {
    auto& tokens = receivedTokens_.emplace_back();
    for (const auto& param : request.params) {
      tokens.emplace_back(
          param.asAuthToken.tokenType,
          param.asAuthToken.tokenValue,
          param.asAuthToken.alias);
    }
    co_return makeTrackStatusOkResult(request, AbsoluteLocation{0, 0});
  }

 protected:
  using AuthTokens =
      std::vector<std::tuple<uint64_t, std::string, std::optional<uint64_t>>>;
  std::vector<std::tuple<uint64_t, std::string, std::optional<uint64_t>>>
      expectedSetupTokens_;
  uint64_t finalCacheSize_{0};
  std::string retainedToken_;
  std::string evictedToken_;
  uint64_t reregisteredAlias_{0};
  size_t requestIndex_{0};
  bool receivedSetup_{false};
  // The auth tokens of each TRACK_STATUS the server received, in order.
  std::vector<AuthTokens> receivedTokens_;
};

INSTANTIATE_TEST_SUITE_P(
    LegacySetupTokenCacheTest,
    SetupTokenCacheTest,
    testing::Values(VersionParams{{kVersionDraft16}, kVersionDraft16}),
    versionParamsName);

CO_TEST_P_X(SetupTokenCacheTest, PreservesSetupAliasesAcrossFinalClamp) {
  std::vector<std::string> setupTokens;
  for (uint64_t i = 0; i < 32; ++i) {
    auto token = std::string("setup-token-");
    token.push_back('a' + (i / 26));
    token.push_back('a' + (i % 26));
    setupTokens.push_back(std::move(token));
  }
  retainedToken_ = setupTokens.front();
  evictedToken_ = setupTokens.back();
  reregisteredAlias_ = setupTokens.size();
  expectedSetupTokens_.reserve(setupTokens.size());
  for (uint64_t i = 0; i < setupTokens.size(); ++i) {
    expectedSetupTokens_.emplace_back(7, setupTokens.at(i), i);
  }
  finalCacheSize_ = MoQTokenCache::cachedSize(retainedToken_) + 1;

  clientSession_->setPublishHandler(clientPublisher);
  clientSession_->setSubscribeHandler(clientSubscriber);
  clientSession_->start();
  serverSession_->setPublishHandler(serverPublisher);
  serverSession_->setSubscribeHandler(serverSubscriber);
  serverSession_->start();
  clientSession_->setServerMaxTokenCacheSizeGuess(1024);

  auto clientSetup = getClientSetup(initialMaxRequestID_);
  for (const auto& token : setupTokens) {
    clientSetup.params.insertParam(Parameter(
        folly::to_underlying(SetupKey::AUTHORIZATION_TOKEN),
        AuthToken{7, token, AuthToken::Register}));
  }
  auto serverSetup = co_await clientSession_->setup(std::move(clientSetup));

  auto finalCacheParam = std::find_if(
      serverSetup.params.begin(),
      serverSetup.params.end(),
      [](const auto& param) {
        return param.key ==
            folly::to_underlying(SetupKey::MAX_AUTH_TOKEN_CACHE_SIZE);
      });
  EXPECT_NE(finalCacheParam, serverSetup.params.end());
  if (finalCacheParam == serverSetup.params.end()) {
    clientSession_->close(SessionCloseErrorCode::NO_ERROR);
    co_return;
  }
  EXPECT_EQ(finalCacheParam->asUint64, finalCacheSize_);

  EXPECT_CALL(*serverPublisherStatsCallback_, onTrackStatus()).Times(2);
  EXPECT_CALL(*clientSubscriberStatsCallback_, onTrackStatus()).Times(2);
  EXPECT_CALL(*serverPublisher, trackStatus(_))
      .Times(2)
      .WillRepeatedly(
          testing::Invoke(this, &SetupTokenCacheTest::validateTrackStatus));

  auto request = getTrackStatus();
  request.params.insertParam(Parameter(
      folly::to_underlying(TrackRequestParamKey::AUTHORIZATION_TOKEN),
      AuthToken{7, retainedToken_, AuthToken::Register}));
  auto retainedResult = co_await clientSession_->trackStatus(request);
  EXPECT_FALSE(retainedResult.hasError());

  request = getTrackStatus();
  request.params.insertParam(Parameter(
      folly::to_underlying(TrackRequestParamKey::AUTHORIZATION_TOKEN),
      AuthToken{7, evictedToken_, AuthToken::Register}));
  auto evictedResult = co_await clientSession_->trackStatus(request);
  EXPECT_FALSE(evictedResult.hasError());
  EXPECT_EQ(requestIndex_, 2);
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// The first token needs two evictions and more tokens follow it, so its
// eviction loop runs while the parameters after it are still being rebuilt.
CO_TEST_P_X(SetupTokenCacheTest, EvictsUntilTokenFitsWithTokensAfterIt) {
  const std::string tokenA(40, 'a');
  const std::string tokenB(40, 'b');
  const std::string tokenC(40, 'c');
  const std::string longToken(90, 'd');
  const std::string valueToken(40, 'e');
  // tokenA, tokenB and tokenC fill the cache; longToken fits only after two of
  // them are evicted.
  finalCacheSize_ = 3 * MoQTokenCache::cachedSize(tokenA);

  clientSession_->setPublishHandler(clientPublisher);
  clientSession_->setSubscribeHandler(clientSubscriber);
  clientSession_->start();
  serverSession_->setPublishHandler(serverPublisher);
  serverSession_->setSubscribeHandler(serverSubscriber);
  serverSession_->start();
  co_await clientSession_->setup(getClientSetup(initialMaxRequestID_));

  EXPECT_CALL(*serverPublisherStatsCallback_, onTrackStatus()).Times(2);
  EXPECT_CALL(*clientSubscriberStatsCallback_, onTrackStatus()).Times(2);
  EXPECT_CALL(*serverPublisher, trackStatus(_))
      .Times(2)
      .WillRepeatedly(
          testing::Invoke(this, &SetupTokenCacheTest::recordTrackStatusTokens));

  auto addToken = [](TrackStatus& request,
                     const std::string& value,
                     std::optional<uint64_t> alias) {
    request.params.insertParam(Parameter(
        folly::to_underlying(TrackRequestParamKey::AUTHORIZATION_TOKEN),
        AuthToken{7, value, alias}));
  };
  auto request = getTrackStatus();
  addToken(request, tokenA, AuthToken::Register);
  addToken(request, tokenB, AuthToken::Register);
  addToken(request, tokenC, AuthToken::Register);
  auto filled = co_await clientSession_->trackStatus(request);
  EXPECT_FALSE(filled.hasError());

  request = getTrackStatus();
  addToken(request, longToken, AuthToken::Register);
  addToken(request, tokenC, AuthToken::Register);
  addToken(request, valueToken, AuthToken::DontRegister);
  auto evicted = co_await clientSession_->trackStatus(request);
  EXPECT_FALSE(evicted.hasError());

  // The server deleted aliases 0 and 1 before registering longToken as 3, and
  // still resolves tokenC by alias 2.
  EXPECT_EQ(
      receivedTokens_,
      (std::vector<AuthTokens>{
          {{7, tokenA, 0}, {7, tokenB, 1}, {7, tokenC, 2}},
          {{7, longToken, 3}, {7, tokenC, 2}, {7, valueToken, std::nullopt}}}));
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

class DisabledTokenCacheTest : public SetupTokenCacheTest {
 public:
  DisabledTokenCacheTest() {
    serverAuthTokenCacheEnabled_ = false;
  }
};

INSTANTIATE_TEST_SUITE_P(
    LegacyDisabledTokenCacheTest,
    DisabledTokenCacheTest,
    testing::Values(VersionParams{{kVersionDraft16}, kVersionDraft16}),
    versionParamsName);

CO_TEST_P_X(DisabledTokenCacheTest, SendsFullTokenValues) {
  clientSession_->setPublishHandler(clientPublisher);
  clientSession_->start();
  serverSession_->setPublishHandler(serverPublisher);
  serverSession_->start();
  moxygen::Setup clientSetup;
  clientSetup.params.insertParam(Parameter(
      folly::to_underlying(SetupKey::MAX_REQUEST_ID), initialMaxRequestID_));
  clientSetup.params.insertParam(Parameter(
      folly::to_underlying(SetupKey::MAX_AUTH_TOKEN_CACHE_SIZE), 1024));
  auto serverSetup = co_await clientSession_->setup(std::move(clientSetup));
  auto cacheSizeParam = std::find_if(
      serverSetup.params.begin(),
      serverSetup.params.end(),
      [](const auto& param) {
        return param.key ==
            folly::to_underlying(SetupKey::MAX_AUTH_TOKEN_CACHE_SIZE);
      });
  EXPECT_NE(cacheSizeParam, serverSetup.params.end());
  if (cacheSizeParam == serverSetup.params.end()) {
    clientSession_->close(SessionCloseErrorCode::NO_ERROR);
    co_return;
  }
  EXPECT_EQ(cacheSizeParam->asUint64, 0);

  auto validateToken = [](TrackStatus request)
      -> folly::coro::movable_task<Publisher::TrackStatusResult> {
    EXPECT_EQ(request.params.size(), 1);
    if (request.params.size() == 1) {
      const auto& token = request.params.at(0).asAuthToken;
      EXPECT_EQ(token.tokenType, 7);
      EXPECT_EQ(token.tokenValue, "token");
      EXPECT_FALSE(token.alias.has_value());
    }
    co_return makeTrackStatusOkResult(request, AbsoluteLocation{0, 0});
  };
  EXPECT_CALL(*clientPublisher, trackStatus(_))
      .Times(2)
      .WillRepeatedly(validateToken);
  EXPECT_CALL(*serverPublisher, trackStatus(_))
      .Times(2)
      .WillRepeatedly(validateToken);

  for (size_t i = 0; i < 2; ++i) {
    auto request = getTrackStatus();
    request.params.insertParam(Parameter(
        folly::to_underlying(TrackRequestParamKey::AUTHORIZATION_TOKEN),
        AuthToken{7, "token", AuthToken::Register}));
    auto serverResult = co_await serverSession_->trackStatus(request);
    EXPECT_FALSE(serverResult.hasError());
    auto clientResult = co_await clientSession_->trackStatus(request);
    EXPECT_FALSE(clientResult.hasError());
  }
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(CurrentVersionOnly, SetupTimeout) {
  MoQSettings moqSettings;
  moqSettings.setupTimeout = std::chrono::milliseconds(500);
  clientSession_->setMoqSettings(moqSettings);
  moxygen::Setup setup;
  auto serverSetup = co_await co_awaitTry(clientSession_->setup(setup));
  EXPECT_TRUE(serverSetup.hasException());
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
CO_TEST_P_X(CurrentVersionOnly, ServerSetupFail) {
  failServerSetup_ = true;
  clientSession_->start();
  auto serverSetup = co_await co_awaitTry(
      clientSession_->setup(getClientSetup(initialMaxRequestID_)));
  EXPECT_TRUE(serverSetup.hasException());
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

INSTANTIATE_TEST_SUITE_P(
    CurrentVersionOnly,
    CurrentVersionOnly,
    testing::Values(
        VersionParams{{kVersionDraftCurrent}, kVersionDraftCurrent},
        VersionParams{{kVersionDraft18}, kVersionDraft18},
        VersionParams{{kVersionDraft22}, kVersionDraft22}),
    versionParamsName);
namespace {
class ScopedTestHandler : public Publisher,
                          public Subscriber,
                          public SessionScoped {};

std::shared_ptr<MoQRelaySession> makeBareSession(
    const std::shared_ptr<MoQFollyExecutorImpl>& exec,
    proxygen::WebTransport* wt) {
  return std::make_shared<MoQRelaySession>(
      folly::MaybeManagedPtr<proxygen::WebTransport>(wt),
      kVersionDraftCurrent,
      exec);
}
} // namespace

// Ids key maps that can outlive the session they name, so two sessions must
// never share one -- including a session created where an earlier one was
// freed.
TEST(MoQSessionTest, SessionIdsAreDistinct) {
  folly::EventBase eventBase;
  auto exec = std::make_shared<MoQFollyExecutorImpl>(&eventBase);
  auto [clientWt, serverWt] =
      proxygen::test::FakeSharedWebTransport::makeSharedWebTransport();

  auto first = makeBareSession(exec, clientWt.get());
  auto second = makeBareSession(exec, clientWt.get());
  EXPECT_NE(first->sessionId(), second->sessionId());
  // Callers use kUnsetSessionId to mean "no peer yet", so a live session must
  // never collide with it.
  EXPECT_NE(first->sessionId(), kUnsetSessionId);
  EXPECT_NE(second->sessionId(), kUnsetSessionId);

  auto firstId = first->sessionId();
  first.reset();
  auto third = makeBareSession(exec, clientWt.get());
  EXPECT_NE(third->sessionId(), firstId);
  EXPECT_NE(third->sessionId(), second->sessionId());
}

// Registering a SessionScoped handler binds it to that session, so the handler
// can reach its peer without going through the request context.
TEST(MoQSessionTest, SessionScopedHandlerIsBoundOnRegistration) {
  folly::EventBase eventBase;
  auto exec = std::make_shared<MoQFollyExecutorImpl>(&eventBase);
  auto [clientWt, serverWt] =
      proxygen::test::FakeSharedWebTransport::makeSharedWebTransport();
  auto session = makeBareSession(exec, clientWt.get());

  auto handler = std::make_shared<ScopedTestHandler>();
  session->setSubscribeHandler(handler);

  EXPECT_EQ(handler->boundSessionId(), session->sessionId());
  EXPECT_EQ(handler->getSession(), session);

  // Registering the same handler for the other role on the same session is
  // how a handler that implements both is wired up, and must be accepted.
  session->setPublishHandler(handler);
  EXPECT_EQ(handler->getSession(), session);

  // The publish setter binds on its own: it casts from Publisher*, which is a
  // different subobject than the subscribe setter casts from.
  auto publishOnly = std::make_shared<ScopedTestHandler>();
  session->setPublishHandler(publishOnly);
  EXPECT_EQ(publishOnly->boundSessionId(), session->sessionId());
  EXPECT_EQ(publishOnly->getSession(), session);
}

// A SessionScoped handler serves exactly one peer. Registering it on a second
// session would silently make it answer for the wrong one.
TEST(MoQSessionTest, SessionScopedHandlerRejectsASecondSession) {
  folly::EventBase eventBase;
  auto exec = std::make_shared<MoQFollyExecutorImpl>(&eventBase);
  auto [clientWt, serverWt] =
      proxygen::test::FakeSharedWebTransport::makeSharedWebTransport();
  auto first = makeBareSession(exec, clientWt.get());
  auto second = makeBareSession(exec, clientWt.get());

  auto handler = std::make_shared<ScopedTestHandler>();
  first->setSubscribeHandler(handler);

  EXPECT_DEATH(second->setSubscribeHandler(handler), "more than one session");
}

// The peer is held weakly, so a handler that outlives its session gets null
// back instead of a dangling one. Both samples that use this API turn that
// into an error reply, so it has to be reachable.
TEST(MoQSessionTest, SessionScopedHandlerLosesItsPeerWhenTheSessionGoes) {
  folly::EventBase eventBase;
  auto exec = std::make_shared<MoQFollyExecutorImpl>(&eventBase);
  auto [clientWt, serverWt] =
      proxygen::test::FakeSharedWebTransport::makeSharedWebTransport();
  auto session = makeBareSession(exec, clientWt.get());
  auto sessionId = session->sessionId();

  auto handler = std::make_shared<ScopedTestHandler>();
  session->setSubscribeHandler(handler);
  ASSERT_NE(handler->getSession(), nullptr);

  // The handler is registered on the session, so drop the handler's own owner
  // first to break the cycle, then the session.
  session->setSubscribeHandler(nullptr);
  session.reset();

  EXPECT_EQ(handler->getSession(), nullptr);
  EXPECT_EQ(handler->boundSessionId(), sessionId);
}

class RecordingSessionCloseCallback
    : public MoQSession::MoQSessionCloseCallback {
 public:
  void onMoQSessionClosed(
      SessionCloseErrorCode error,
      folly::Optional<uint32_t> /* wtError */) override {
    errorCode = error;
    closed.post();
  }

  std::optional<SessionCloseErrorCode> errorCode;
  folly::coro::Baton closed;
};

TEST(MoQSessionTest, CloseRetainsLastOwnerThroughCallback) {
  folly::EventBase eventBase;
  auto executor = std::make_shared<MoQFollyExecutorImpl>(&eventBase);
  auto [clientWt, serverWt] =
      proxygen::test::FakeSharedWebTransport::makeSharedWebTransport();
  auto storage = std::make_unique<MoQRelaySession>(
      folly::MaybeManagedPtr<proxygen::WebTransport>(clientWt.get()),
      kVersionDraftCurrent,
      executor);
  bool releaseRequested = false;
  std::shared_ptr<MoQSession> owner(
      storage.get(), [&](MoQSession*) { releaseRequested = true; });
  struct ReleasingCloseCallback : MoQSession::MoQSessionCloseCallback {
    ReleasingCloseCallback(std::shared_ptr<MoQSession>& session, bool& released)
        : owner(session), releaseRequested(released) {}

    void onMoQSessionClosed(
        SessionCloseErrorCode /*error*/,
        folly::Optional<uint32_t> /*wtError*/) override {
      ++closes;
      owner->close(SessionCloseErrorCode::NO_ERROR);
      owner.reset();
      EXPECT_FALSE(releaseRequested);
    }

    std::shared_ptr<MoQSession>& owner;
    bool& releaseRequested;
    size_t closes{0};
  } callback(owner, releaseRequested);
  storage->setSessionCloseCallback(&callback);

  storage->close(SessionCloseErrorCode::NO_ERROR);

  EXPECT_EQ(callback.closes, 1);
  EXPECT_TRUE(releaseRequested);
  EXPECT_FALSE(owner);
  EXPECT_TRUE(clientWt->isSessionClosed());
}

CO_TEST_P_X(DisabledTokenCacheTest, SetupRegistrationsRemainUncached) {
  RecordingSessionCloseCallback closeCallback;
  serverSession_->setSessionCloseCallback(&closeCallback);
  serverSession_->start();

  const std::string token = "uncached-setup-token";
  expectedSetupTokens_ = {{7, token, 42}, {7, token, 42}};
  MoQFrameWriter writer(getServerSelectedVersion());
  auto setup = getClientSetup(initialMaxRequestID_);
  for (size_t i = 0; i < 2; ++i) {
    setup.params.insertParam(Parameter(
        folly::to_underlying(SetupKey::AUTHORIZATION_TOKEN),
        writer.encodeRegisterToken(42, 7, token)));
  }

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  EXPECT_TRUE(
      writeClientSetup(writeBuf, setup, getServerSelectedVersion()).hasValue());
  auto request = getTrackStatus();
  request.params.insertParam(Parameter(
      folly::to_underlying(TrackRequestParamKey::AUTHORIZATION_TOKEN),
      writer.encodeUseAlias(42)));
  EXPECT_TRUE(writer.writeTrackStatus(writeBuf, request).hasValue());

  auto bidi = clientWt_->createBidiStream();
  EXPECT_TRUE(bidi.hasValue());
  bidi->writeHandle->writeStreamData(writeBuf.move(), false, nullptr);
  co_await closeCallback.closed;
  EXPECT_TRUE(receivedSetup_);
  EXPECT_EQ(closeCallback.errorCode, SessionCloseErrorCode::PROTOCOL_VIOLATION);
}

using MoQControlCallbackExceptionTest = MoQSessionTest;
INSTANTIATE_TEST_SUITE_P(
    MoQControlCallbackExceptionTest,
    MoQControlCallbackExceptionTest,
    testing::ValuesIn(getSupportedVersionParams()),
    versionParamsName);

CO_TEST_P_X(MoQControlCallbackExceptionTest, GoawayHandlerThrowClosesSession) {
  co_await setupMoQSession();
  // An open subscription keeps the draining server from closing first.
  auto keepAliveConsumer =
      std::make_shared<testing::NiceMock<MockTrackConsumer>>();
  ON_CALL(*keepAliveConsumer, setTrackAlias(_))
      .WillByDefault(
          testing::Return(
              folly::Expected<folly::Unit, MoQPublishError>(folly::unit)));
  ON_CALL(*keepAliveConsumer, publishDone(_))
      .WillByDefault(
          testing::Return(
              folly::Expected<folly::Unit, MoQPublishError>(folly::unit)));
  expectSubscribe(
      [](SubscribeRequest sub, auto /* pub */) -> TaskSubscribeResult {
        co_return makeSubscribeOkResult(sub);
      },
      MoQControlCodec::Direction::CLIENT);
  auto keepAlive = co_await serverSession_->subscribe(
      getSubscribe(kTestTrackName), keepAliveConsumer);
  CO_ASSERT_TRUE(!keepAlive.hasError());

  RecordingSessionCloseCallback closeCallback;
  clientSession_->setSessionCloseCallback(&closeCallback);
  EXPECT_CALL(*clientPublisher, goaway(_))
      .WillOnce(testing::Throw(std::runtime_error("handler failed")));

  serverSession_->goaway(Goaway{});
  co_await closeCallback.closed;

  EXPECT_EQ(closeCallback.errorCode, SessionCloseErrorCode::INTERNAL_ERROR);
}

// === AUTHORITY / PATH tests ===

using MoQAuthorityPathTest = MoQSessionTest;
INSTANTIATE_TEST_SUITE_P(
    MoQAuthorityPathTest,
    MoQAuthorityPathTest,
    testing::ValuesIn(getSupportedVersionParams()),
    versionParamsName);

// After a normal setup the server session's path should be populated from the
// PATH parameter in CLIENT_SETUP, and authority should remain empty (no
// AUTHORITY param is sent in the test ClientSetup).
CO_TEST_P_X(MoQAuthorityPathTest, ServerSessionPathFromClientSetup) {
  co_await setupMoQSession();
  EXPECT_EQ(serverSession_->getPath(), "/foo");
  EXPECT_EQ(serverSession_->getAuthority(), "");
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(MoQAuthorityPathTest, ServerSeesClientAuthorityAndImplementation) {
  clientSession_->setPublishHandler(clientPublisher);
  clientSession_->setSubscribeHandler(clientSubscriber);
  clientSession_->start();
  serverSession_->setPublishHandler(serverPublisher);
  serverSession_->setSubscribeHandler(serverSubscriber);
  serverSession_->start();

  if (useUniControlStreams(getServerSelectedVersion())) {
    // Draft 18+: server proactively sends SERVER_SETUP on its uni stream.
    moxygen::Setup serverSetupMsg;
    serverSetupMsg.params.insertParam(
        SetupParameter{
            folly::to_underlying(SetupKey::MAX_REQUEST_ID),
            initialMaxRequestID_});
    serverSession_->sendSetup(std::move(serverSetupMsg));
  }

  auto clientSetup = getClientSetup(initialMaxRequestID_);
  clientSetup.params.insertParam(
      SetupParameter{folly::to_underlying(SetupKey::AUTHORITY), "moq.example"});

  auto serverSetup = co_await clientSession_->setup(std::move(clientSetup));

  EXPECT_EQ(serverSession_->getAuthority(), "moq.example");
  EXPECT_EQ(
      getFirstStringParam(
          serverSetup.params,
          folly::to_underlying(SetupKey::MOQT_IMPLEMENTATION)),
      MoQSession::getMoQTImplementationString(getServerSelectedVersion()));
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(MoQAuthorityPathTest, ServerSetupWithAuthorityIsRejected) {
  serverSendsAuthority_ = true;

  RecordingSessionCloseCallback closeCallback;
  clientSession_->setSessionCloseCallback(&closeCallback);

  clientSession_->setPublishHandler(clientPublisher);
  clientSession_->setSubscribeHandler(clientSubscriber);
  clientSession_->start();
  serverSession_->setPublishHandler(serverPublisher);
  serverSession_->setSubscribeHandler(serverSubscriber);
  serverSession_->start();

  if (useUniControlStreams(getServerSelectedVersion())) {
    // Draft 18+: the SERVER_SETUP is sent from here rather than built by
    // onClientSetup, so the offending param goes in on this path instead.
    moxygen::Setup serverSetupMsg;
    serverSetupMsg.params.insertParam(
        SetupParameter{
            folly::to_underlying(SetupKey::MAX_REQUEST_ID),
            initialMaxRequestID_});
    serverSetupMsg.params.insertParam(
        SetupParameter{
            folly::to_underlying(SetupKey::AUTHORITY), "moq.example"});
    serverSession_->sendSetup(std::move(serverSetupMsg));
  }

  auto result = co_await folly::coro::co_awaitTry(
      clientSession_->setup(getClientSetup(initialMaxRequestID_)));
  EXPECT_TRUE(result.hasException() || clientWt_->isSessionClosed());
  co_await closeCallback.closed;
  EXPECT_EQ(closeCallback.errorCode, SessionCloseErrorCode::INVALID_AUTHORITY);
}

// If authority/path are already set on the server session before CLIENT_SETUP
// arrives (e.g. populated from HTTP Host/request-path in the WT case), a
// CLIENT_SETUP that also carries PATH is a protocol violation and must close
// the session.
CO_TEST_P_X(MoQAuthorityPathTest, PathInClientSetupConflictsWithPreSetPath) {
  serverSession_->setPath("/pre-set-path");

  clientSession_->setPublishHandler(clientPublisher);
  clientSession_->setSubscribeHandler(clientSubscriber);
  clientSession_->start();
  serverSession_->setPublishHandler(serverPublisher);
  serverSession_->setSubscribeHandler(serverSubscriber);
  serverSession_->start();

  auto result = co_await folly::coro::co_awaitTry(
      clientSession_->setup(getClientSetup(initialMaxRequestID_)));
  EXPECT_TRUE(result.hasException() || serverWt_->isSessionClosed());
}

class GoawayRequestRejectionTest : public MoQSessionTest {
 protected:
  std::shared_ptr<testing::NiceMock<MockTrackConsumer>>
  makeKeepAliveConsumer() {
    auto keepAliveConsumer =
        std::make_shared<testing::NiceMock<MockTrackConsumer>>();
    ON_CALL(*keepAliveConsumer, setTrackAlias(_))
        .WillByDefault(
            testing::Return(
                folly::Expected<folly::Unit, MoQPublishError>(folly::unit)));
    ON_CALL(*keepAliveConsumer, publishDone(_))
        .WillByDefault(
            testing::Return(
                folly::Expected<folly::Unit, MoQPublishError>(folly::unit)));
    return keepAliveConsumer;
  }

  folly::coro::movable_task<std::shared_ptr<Publisher::SubscriptionHandle>>
  openServerSubscriptionToKeepDrainOpen(
      std::shared_ptr<TrackConsumer> keepAliveConsumer) {
    expectSubscribe(
        [](SubscribeRequest sub, auto /* pub */) -> TaskSubscribeResult {
          co_return makeSubscribeOkResult(sub);
        },
        MoQControlCodec::Direction::CLIENT);
    auto keepAlive = co_await serverSession_->subscribe(
        getSubscribe(kTestTrackName), keepAliveConsumer);
    EXPECT_FALSE(keepAlive.hasError());
    if (keepAlive.hasError()) {
      co_return nullptr;
    }
    co_return keepAlive.value();
  }

  void expectNoServerPeerRequests() {
    EXPECT_CALL(*serverPublisher, subscribe(_, _)).Times(0);
    EXPECT_CALL(*serverPublisher, fetch(_, _)).Times(0);
    EXPECT_CALL(*serverPublisher, trackStatus(_)).Times(0);
    EXPECT_CALL(*serverPublisher, subscribeNamespace(_, _)).Times(0);
    EXPECT_CALL(*serverSubscriber, publish(_, _)).Times(0);
    EXPECT_CALL(*serverSubscriber, publishNamespace(_, _)).Times(0);
  }

  template <typename StartRequest>
  folly::coro::movable_task<void> expectInboundRequestRejectedAfterGoaway(
      const char* /* requestName */,
      StartRequest startRequest) {
    co_await setupMoQSession();

    auto keepAliveConsumer = makeKeepAliveConsumer();
    auto keepAlive =
        co_await openServerSubscriptionToKeepDrainOpen(keepAliveConsumer);
    if (!keepAlive) {
      co_return;
    }

    // The server writes control data on its first uni stream (3) from draft 18,
    // and on the client's bidi stream (0) before that.
    auto serverControl =
        serverWt_->writeHandles
            [useUniControlStreams(getServerSelectedVersion()) ? 3 : 0];
    CHECK(serverControl != nullptr);
    serverControl->setImmediateDelivery(false);
    serverSession_->goaway(Goaway{});
    co_await rescheduleN(2);

    std::optional<RequestErrorCode> errorCode;
    folly::coro::Baton done;
    folly::coro::co_withExecutor(
        MoQExecutor_.get(),
        folly::coro::co_invoke([&]() -> folly::coro::movable_task<void> {
          errorCode = co_await startRequest();
          done.post();
        }))
        .start();

    co_await rescheduleN(4);
    serverControl->deliverInflightData();
    co_await rescheduleN(4);
    serverControl->deliverInflightData();
    co_await done;

    EXPECT_TRUE(errorCode.has_value());
    if (!errorCode.has_value()) {
      co_return;
    }
    EXPECT_EQ(
        *errorCode,
        hasGoingAwayRequestError(getServerSelectedVersion())
            ? RequestErrorCode::GOING_AWAY
            : RequestErrorCode::INTERNAL_ERROR);
    clientSession_->close(SessionCloseErrorCode::NO_ERROR);
  }

  template <typename StartRequest>
  folly::coro::movable_task<void> expectLocalRequestRejectedAfterGoaway(
      const char* requestName,
      StartRequest startRequest) {
    co_await setupMoQSession();

    auto keepAliveConsumer = makeKeepAliveConsumer();
    auto keepAlive =
        co_await openServerSubscriptionToKeepDrainOpen(keepAliveConsumer);
    if (!keepAlive) {
      co_return;
    }

    folly::coro::Baton goawayReceived;
    EXPECT_CALL(*clientPublisher, goaway(_))
        .WillOnce(testing::Invoke([&goawayReceived](Goaway /* goaway */) {
          goawayReceived.post();
        }));
    serverSession_->goaway(Goaway{});
    co_await goawayReceived;

    expectNoServerPeerRequests();
    auto errorCode = co_await startRequest();
    co_await rescheduleN(4);

    EXPECT_EQ(errorCode, RequestErrorCode::GOING_AWAY);
    clientSession_->close(SessionCloseErrorCode::NO_ERROR);
  }
};

INSTANTIATE_TEST_SUITE_P(
    GoawayRequestRejectionTest,
    GoawayRequestRejectionTest,
    testing::Values(
        VersionParams{{kVersionDraft16}, kVersionDraft16},
        VersionParams{{kVersionDraft18}, kVersionDraft18},
        VersionParams{{kVersionDraft22}, kVersionDraft22}),
    versionParamsName);

CO_TEST_P_X(GoawayRequestRejectionTest, SentGoawayRejectsInboundSubscribe) {
  co_await expectInboundRequestRejectedAfterGoaway(
      "SUBSCRIBE", [this]() -> folly::coro::movable_task<RequestErrorCode> {
        auto result = co_await clientSession_->subscribe(
            getSubscribe(kTestTrackName), subscribeCallback_);
        EXPECT_TRUE(result.hasError());
        if (!result.hasError()) {
          co_return RequestErrorCode::INTERNAL_ERROR;
        }
        co_return result.error().errorCode;
      });
}

CO_TEST_P_X(GoawayRequestRejectionTest, SentGoawayRejectsInboundFetch) {
  co_await expectInboundRequestRejectedAfterGoaway(
      "FETCH", [this]() -> folly::coro::movable_task<RequestErrorCode> {
        auto result = co_await clientSession_->fetch(
            getFetch({0, 0}, {0, 1}), fetchCallback_);
        EXPECT_TRUE(result.hasError());
        if (!result.hasError()) {
          co_return RequestErrorCode::INTERNAL_ERROR;
        }
        co_return result.error().errorCode;
      });
}

CO_TEST_P_X(GoawayRequestRejectionTest, SentGoawayRejectsInboundPublish) {
  co_await expectInboundRequestRejectedAfterGoaway(
      "PUBLISH", [this]() -> folly::coro::movable_task<RequestErrorCode> {
        PublishRequest pub{
            RequestID(0),
            FullTrackName{TrackNamespace{{"test"}}, "test-track"},
            TrackAlias(100),
            GroupOrder::OldestFirst,
            AbsoluteLocation{0, 100},
            true,
        };
        auto result =
            clientSession_->publish(std::move(pub), makePublishHandle());
        if (result.hasError()) {
          co_return result.error().errorCode;
        }
        auto reply = co_await std::move(result.value().reply);
        EXPECT_TRUE(reply.hasError());
        if (!reply.hasError()) {
          co_return RequestErrorCode::INTERNAL_ERROR;
        }
        co_return reply.error().errorCode;
      });
}

CO_TEST_P_X(GoawayRequestRejectionTest, SentGoawayRejectsInboundTrackStatus) {
  co_await expectInboundRequestRejectedAfterGoaway(
      "TRACK_STATUS", [this]() -> folly::coro::movable_task<RequestErrorCode> {
        auto result = co_await clientSession_->trackStatus(getTrackStatus());
        EXPECT_TRUE(result.hasError());
        if (!result.hasError()) {
          co_return RequestErrorCode::INTERNAL_ERROR;
        }
        co_return result.error().errorCode;
      });
}

CO_TEST_P_X(
    GoawayRequestRejectionTest,
    SentGoawayRejectsInboundPublishNamespace) {
  co_await expectInboundRequestRejectedAfterGoaway(
      "PUBLISH_NAMESPACE",
      [this]() -> folly::coro::movable_task<RequestErrorCode> {
        auto result =
            co_await clientSession_->publishNamespace(getPublishNamespace());
        EXPECT_TRUE(result.hasError());
        if (!result.hasError()) {
          co_return RequestErrorCode::INTERNAL_ERROR;
        }
        co_return result.error().errorCode;
      });
}

CO_TEST_P_X(
    GoawayRequestRejectionTest,
    SentGoawayRejectsInboundSubscribeNamespace) {
  co_await expectInboundRequestRejectedAfterGoaway(
      "SUBSCRIBE_NAMESPACE",
      [this]() -> folly::coro::movable_task<RequestErrorCode> {
        auto result = co_await clientSession_->subscribeNamespace(
            getSubscribeNamespace(), nullptr);
        EXPECT_TRUE(result.hasError());
        if (!result.hasError()) {
          co_return RequestErrorCode::INTERNAL_ERROR;
        }
        co_return result.error().errorCode;
      });
}

CO_TEST_P_X(GoawayRequestRejectionTest, ReceivedGoawayRejectsLocalSubscribe) {
  co_await expectLocalRequestRejectedAfterGoaway(
      "SUBSCRIBE", [this]() -> folly::coro::movable_task<RequestErrorCode> {
        auto result = co_await clientSession_->subscribe(
            getSubscribe(kTestTrackName), subscribeCallback_);
        EXPECT_TRUE(result.hasError());
        if (!result.hasError()) {
          co_return RequestErrorCode::INTERNAL_ERROR;
        }
        co_return result.error().errorCode;
      });
}

CO_TEST_P_X(GoawayRequestRejectionTest, ReceivedGoawayRejectsLocalFetch) {
  co_await expectLocalRequestRejectedAfterGoaway(
      "FETCH", [this]() -> folly::coro::movable_task<RequestErrorCode> {
        auto result = co_await clientSession_->fetch(
            getFetch({0, 0}, {0, 1}), fetchCallback_);
        EXPECT_TRUE(result.hasError());
        if (!result.hasError()) {
          co_return RequestErrorCode::INTERNAL_ERROR;
        }
        co_return result.error().errorCode;
      });
}

CO_TEST_P_X(GoawayRequestRejectionTest, ReceivedGoawayRejectsLocalPublish) {
  co_await expectLocalRequestRejectedAfterGoaway(
      "PUBLISH", [this]() -> folly::coro::movable_task<RequestErrorCode> {
        PublishRequest pub{
            RequestID(0),
            FullTrackName{TrackNamespace{{"test"}}, "test-track"},
            TrackAlias(100),
            GroupOrder::OldestFirst,
            AbsoluteLocation{0, 100},
            true,
        };
        auto result =
            clientSession_->publish(std::move(pub), makePublishHandle());
        EXPECT_TRUE(result.hasError());
        if (!result.hasError()) {
          co_return RequestErrorCode::INTERNAL_ERROR;
        }
        co_return result.error().errorCode;
      });
}

CO_TEST_P_X(GoawayRequestRejectionTest, ReceivedGoawayRejectsLocalTrackStatus) {
  co_await expectLocalRequestRejectedAfterGoaway(
      "TRACK_STATUS", [this]() -> folly::coro::movable_task<RequestErrorCode> {
        auto result = co_await clientSession_->trackStatus(getTrackStatus());
        EXPECT_TRUE(result.hasError());
        if (!result.hasError()) {
          co_return RequestErrorCode::INTERNAL_ERROR;
        }
        co_return result.error().errorCode;
      });
}

CO_TEST_P_X(
    GoawayRequestRejectionTest,
    ReceivedGoawayRejectsLocalPublishNamespace) {
  co_await expectLocalRequestRejectedAfterGoaway(
      "PUBLISH_NAMESPACE",
      [this]() -> folly::coro::movable_task<RequestErrorCode> {
        auto result =
            co_await clientSession_->publishNamespace(getPublishNamespace());
        EXPECT_TRUE(result.hasError());
        if (!result.hasError()) {
          co_return RequestErrorCode::INTERNAL_ERROR;
        }
        co_return result.error().errorCode;
      });
}

CO_TEST_P_X(
    GoawayRequestRejectionTest,
    ReceivedGoawayRejectsLocalSubscribeNamespace) {
  co_await expectLocalRequestRejectedAfterGoaway(
      "SUBSCRIBE_NAMESPACE",
      [this]() -> folly::coro::movable_task<RequestErrorCode> {
        auto result = co_await clientSession_->subscribeNamespace(
            getSubscribeNamespace(), nullptr);
        EXPECT_TRUE(result.hasError());
        if (!result.hasError()) {
          co_return RequestErrorCode::INTERNAL_ERROR;
        }
        co_return result.error().errorCode;
      });
}

// A request queued on the session's executor can start after close().
CO_TEST_P_X(MoQSessionTest, LocalNamespaceRequestsFailAfterClose) {
  co_await setupMoQSession();
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);

  auto pubNs = co_await clientSession_->publishNamespace(getPublishNamespace());
  EXPECT_TRUE(pubNs.hasError());
  auto subNs = co_await clientSession_->subscribeNamespace(
      getSubscribeNamespace(), nullptr);
  EXPECT_TRUE(subNs.hasError());
  auto subTracks =
      co_await clientSession_->subscribeTracks(getSubscribeTracks(), nullptr);
  EXPECT_TRUE(subTracks.hasError());
}

class GoawayTimeoutTest : public MoQSessionTest {
 protected:
  folly::coro::movable_task<std::shared_ptr<Publisher::SubscriptionHandle>>
  openPeerSubscription() {
    co_await setupMoQSession();
    expectSubscribe([](auto sub, auto /* pub */) -> TaskSubscribeResult {
      co_return makeSubscribeOkResult(sub, AbsoluteLocation{0, 0});
    });

    auto result = co_await clientSession_->subscribe(
        getSubscribe(kTestTrackName), subscribeCallback_);
    EXPECT_FALSE(result.hasError());
    if (result.hasError()) {
      co_return nullptr;
    }
    co_return result.value();
  }
};

INSTANTIATE_TEST_SUITE_P(
    GoawayTimeoutTest,
    GoawayTimeoutTest,
    testing::Values(
        VersionParams{{kVersionDraft16}, kVersionDraft16},
        VersionParams{{kVersionDraft18}, kVersionDraft18},
        VersionParams{{kVersionDraft22}, kVersionDraft22}),
    versionParamsName);

CO_TEST_P_X(GoawayTimeoutTest, TimeoutClosesOpenPeerSubscription) {
  auto subscription = co_await openPeerSubscription();
  if (!subscription) {
    co_return;
  }

  RecordingSessionCloseCallback closeCallback;
  serverSession_->setSessionCloseCallback(&closeCallback);
  EXPECT_CALL(*subscribeCallback_, publishDone(_))
      .WillOnce([](const PublishDone& done) {
        EXPECT_EQ(done.statusCode, PublishDoneStatusCode::SESSION_CLOSED);
        return folly::Expected<folly::Unit, MoQPublishError>(folly::unit);
      });

  Goaway goaway;
  goaway.timeout = 1;
  serverSession_->goaway(goaway);

  co_await closeCallback.closed;
  EXPECT_EQ(closeCallback.errorCode, SessionCloseErrorCode::GOAWAY_TIMEOUT);
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(GoawayTimeoutTest, ClosingPeerSubscriptionCancelsTimeout) {
  auto subscription = co_await openPeerSubscription();
  if (!subscription) {
    co_return;
  }

  RecordingSessionCloseCallback closeCallback;
  serverSession_->setSessionCloseCallback(&closeCallback);

  Goaway goaway;
  goaway.timeout = 1000;
  serverSession_->goaway(goaway);
  EXPECT_FALSE(closeCallback.errorCode.has_value());

  subscription->unsubscribe();
  co_await closeCallback.closed;
  EXPECT_EQ(closeCallback.errorCode, SessionCloseErrorCode::NO_ERROR);
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(GoawayTimeoutTest, ZeroTimeoutDoesNotCloseOpenPeerSubscription) {
  auto subscription = co_await openPeerSubscription();
  if (!subscription) {
    co_return;
  }

  RecordingSessionCloseCallback closeCallback;
  serverSession_->setSessionCloseCallback(&closeCallback);

  Goaway goaway;
  goaway.timeout = 0;
  serverSession_->goaway(goaway);
  co_await rescheduleN(4);
  EXPECT_FALSE(closeCallback.errorCode.has_value());

  subscription->unsubscribe();
  co_await closeCallback.closed;
  EXPECT_EQ(closeCallback.errorCode, SessionCloseErrorCode::NO_ERROR);
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// Waiting for acks does not push the close past a sooner GOAWAY deadline, and
// the deadline closes with GOAWAY_TIMEOUT.
CO_TEST_P_X(GoawayTimeoutTest, DrainFlushKeepsSoonerGoawayDeadline) {
  co_await setupMoQSession();
  for (auto& [id, stream] : serverWt_->writeHandles) {
    stream->setImmediateDelivery(false);
  }

  Goaway goaway;
  goaway.timeout = 20;
  serverSession_->goaway(goaway);
  co_await rescheduleN(5);
  EXPECT_FALSE(serverSession_->isClosed());

  co_await folly::coro::sleep(std::chrono::milliseconds(100));
  EXPECT_TRUE(serverSession_->isClosed());
  EXPECT_EQ(
      serverSession_->getCloseResult()->error,
      SessionCloseErrorCode::GOAWAY_TIMEOUT);
}

// A GOAWAY sent with no open requests reaches the peer before the close.
CO_TEST_P_X(MoQSessionTest, GoawayWithoutRequestsReachesPeer) {
  co_await setupMoQSession();
  folly::coro::Baton goawayBaton;
  EXPECT_CALL(*serverPublisher, goaway(_)).WillOnce([&](auto) {
    goawayBaton.post();
  });

  clientSession_->goaway(Goaway{});
  co_await goawayBaton;
  co_await rescheduleN(5);
  EXPECT_TRUE(clientSession_->isClosed());
  EXPECT_EQ(
      clientSession_->getCloseResult()->error, SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(MoQSessionTest, Goaway) {
  co_await setupMoQSession();
  expectSubscribe([](auto sub, auto pub) -> TaskSubscribeResult {
    auto pubResult = pub->beginSubgroup(0, 0, 0);
    EXPECT_FALSE(pubResult.hasError());
    co_return makeSubscribeOkResult(sub, AbsoluteLocation{0, 0});
  });
  auto subscribeRequest = getSubscribe(kTestTrackName);
  auto res =
      co_await clientSession_->subscribe(subscribeRequest, subscribeCallback_);
  auto subscribeHandler = res.value();

  Goaway goaway{};
  clientSession_->goaway(goaway);
  folly::coro::Baton goawayBaton;
  EXPECT_CALL(*serverPublisher, goaway(_))
      .WillOnce(testing::Invoke([&](auto receivedGoaway) -> void {
        const auto majorVersion =
            getDraftMajorVersion(getServerSelectedVersion());
        if (majorVersion >= 18 && majorVersion < 22) {
          ASSERT_TRUE(receivedGoaway.requestID.has_value());
          EXPECT_EQ(*receivedGoaway.requestID, RequestID(1));
        } else {
          EXPECT_FALSE(receivedGoaway.requestID.has_value());
        }
        goawayBaton.post();
        return;
      }));
  co_await goawayBaton;

  subscribeHandler->unsubscribe();
  // Pre-draft-18, the drain waits for the UNSUBSCRIBE on the control stream.
  co_await rescheduleN(5);
  EXPECT_TRUE(clientSession_->isClosed());
}

CO_TEST_P_X(Draft22Test, GoawayOmitsRequestID) {
  co_await setupMoQSession();
  expectSubscribe([](auto sub, auto pub) -> TaskSubscribeResult {
    auto pubResult = pub->beginSubgroup(0, 0, 0);
    EXPECT_FALSE(pubResult.hasError());
    co_return makeSubscribeOkResult(sub, AbsoluteLocation{0, 0});
  });
  auto result = co_await clientSession_->subscribe(
      getSubscribe(kTestTrackName), subscribeCallback_);
  CO_ASSERT_TRUE(result.hasValue());

  folly::coro::Baton goawayBaton;
  EXPECT_CALL(*serverPublisher, goaway(_))
      .WillOnce(testing::Invoke([&](const Goaway& receivedGoaway) {
        EXPECT_FALSE(receivedGoaway.requestID.has_value());
        EXPECT_EQ(receivedGoaway.timeout, 1500);
        goawayBaton.post();
      }));
  clientSession_->goaway(Goaway{"", 1500, std::make_optional(RequestID(99))});
  co_await goawayBaton;

  result.value()->unsubscribe();
}

// Draft-18 request-stream GOAWAY (per-request migration). These exercise
// MoQSession::onRequestStreamGoaway: the codec already routes a GOAWAY received
// on an established request stream here. The first client-initiated request has
// internal RequestID 0, which keys subTracks_/reqIdToTrackAlias_/fetches_.
class Draft18RequestStreamGoawayTest : public MoQSessionTest {
 protected:
  // Internal RequestID of the first client-initiated request.
  const RequestID kFirstRequestID{0};

  // onRequestStreamGoaway is a ControlCallback override; the codec invokes it
  // on a GOAWAY received on an established request stream. Reach it through the
  // public base interface to mirror that dispatch path.
  static void deliverRequestStreamGoaway(
      const std::shared_ptr<MoQSession>& session,
      RequestID requestID,
      Goaway goaway) {
    static_cast<MoQControlCodec::ControlCallback&>(*session)
        .onRequestStreamGoaway(requestID, std::move(goaway));
  }

  folly::coro::movable_task<std::shared_ptr<Publisher::SubscriptionHandle>>
  openClientSubscription() {
    co_await setupMoQSession();
    expectSubscribe([](auto sub, auto /* pub */) -> TaskSubscribeResult {
      co_return makeSubscribeOkResult(sub, AbsoluteLocation{0, 0});
    });
    auto result = co_await clientSession_->subscribe(
        getSubscribe(kTestTrackName), subscribeCallback_);
    EXPECT_FALSE(result.hasError());
    if (result.hasError()) {
      co_return nullptr;
    }
    co_return result.value();
  }
};

INSTANTIATE_TEST_SUITE_P(
    Draft18RequestStreamGoawayTest,
    Draft18RequestStreamGoawayTest,
    testing::Values(
        VersionParams{{kVersionDraft18}, kVersionDraft18},
        VersionParams{{kVersionDraft22}, kVersionDraft22}),
    versionParamsName);

CO_TEST_P_X(
    Draft18RequestStreamGoawayTest,
    SurfacesMigrationToSubscribeConsumer) {
  auto subscription = co_await openClientSubscription();
  if (!subscription) {
    co_return;
  }

  Goaway received;
  EXPECT_CALL(*subscribeCallback_, goaway(_))
      .WillOnce(testing::Invoke([&received](Goaway goaway) {
        received = std::move(goaway);
      }));

  Goaway goaway;
  goaway.newSessionUri = "moqt://relay-b.example/path";
  goaway.timeout = 5000;
  deliverRequestStreamGoaway(clientSession_, kFirstRequestID, goaway);

  // Surfaced verbatim; GOAWAY does not impact subscription state, so the
  // handle remains usable.
  EXPECT_EQ(received.newSessionUri, "moqt://relay-b.example/path");
  EXPECT_EQ(received.timeout, 5000);
  EXPECT_FALSE(clientWt_->isSessionClosed());

  subscription->unsubscribe();
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(
    Draft18RequestStreamGoawayTest,
    ServerRejectsRequestStreamGoawayWithUri) {
  co_await setupMoQSession();

  // A client must not advertise a new session URI; a server receiving one on a
  // request stream MUST treat it as a protocol violation.
  Goaway goaway;
  goaway.newSessionUri = "moqt://relay-b.example/path";
  deliverRequestStreamGoaway(serverSession_, RequestID(2), goaway);

  EXPECT_TRUE(serverSession_->isClosed());
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(Draft18RequestStreamGoawayTest, UnknownRequestIsNoOp) {
  co_await setupMoQSession();

  // No request has been established, so the lookup misses. A GOAWAY racing
  // after teardown is expected: no callback, no close, no crash.
  Goaway goaway;
  goaway.timeout = 5000;
  deliverRequestStreamGoaway(clientSession_, kFirstRequestID, goaway);

  EXPECT_FALSE(clientWt_->isSessionClosed());
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(
    Draft18RequestStreamGoawayTest,
    SecondRequestStreamGoawayClosesSession) {
  auto subscription = co_await openClientSubscription();
  if (!subscription) {
    co_return;
  }

  EXPECT_CALL(*subscribeCallback_, goaway(_)).Times(1);
  // The protocol-violation close tears down the open subscription, which
  // delivers PUBLISH_DONE to the consumer.
  EXPECT_CALL(*subscribeCallback_, publishDone(_))
      .WillOnce(testing::Return(folly::unit));

  Goaway goaway;
  goaway.timeout = 5000;
  deliverRequestStreamGoaway(clientSession_, kFirstRequestID, goaway);
  EXPECT_FALSE(clientWt_->isSessionClosed());

  // More than one GOAWAY on a single request stream is a protocol violation.
  deliverRequestStreamGoaway(clientSession_, kFirstRequestID, goaway);
  EXPECT_TRUE(clientSession_->isClosed());
}

// Publisher SEND path: the server, as publisher of a client SUBSCRIBE, emits a
// request-stream GOAWAY on that request's reply stream. The client decodes it
// over the wire and surfaces it to the subscribe consumer with the Request ID
// omitted (request-stream wire form).
CO_TEST_P_X(
    Draft18RequestStreamGoawayTest,
    PublisherSendsRequestStreamGoawayToSubscribe) {
  co_await setupMoQSession();
  std::shared_ptr<MockSubscriptionHandle> pubHandle;
  expectSubscribe(
      [&pubHandle](auto sub, auto /* pub */) -> TaskSubscribeResult {
        pubHandle = makeSubscribeOkResult(sub, AbsoluteLocation{0, 0});
        co_return pubHandle;
      });
  auto result = co_await clientSession_->subscribe(
      getSubscribe(kTestTrackName), subscribeCallback_);
  EXPECT_FALSE(result.hasError());

  Goaway received;
  EXPECT_CALL(*subscribeCallback_, goaway(_))
      .WillOnce(testing::Invoke([&received](Goaway goaway) {
        received = std::move(goaway);
      }));

  serverSession_->requestStreamGoaway(
      kFirstRequestID,
      "moqt://relay-b.example/path",
      std::chrono::milliseconds(5000));
  co_await rescheduleN(4);

  EXPECT_EQ(received.newSessionUri, "moqt://relay-b.example/path");
  EXPECT_EQ(received.timeout, 5000);
  // Request-stream GOAWAY omits the Request ID on the wire.
  EXPECT_FALSE(received.requestID.has_value());
  // GOAWAY neither drains the session nor tears down the request.
  EXPECT_FALSE(clientWt_->isSessionClosed());
  EXPECT_FALSE(serverSession_->isClosed());

  result.value()->unsubscribe();
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// Publisher SEND path for a FETCH request.
CO_TEST_P_X(
    Draft18RequestStreamGoawayTest,
    PublisherSendsRequestStreamGoawayToFetch) {
  co_await setupMoQSession();
  std::shared_ptr<MockFetchHandle> pubHandle;
  expectFetch(
      [&pubHandle](Fetch fetch, auto /* fetchPub */) -> TaskFetchResult {
        pubHandle = makeFetchOkResult(fetch, AbsoluteLocation{100, 100});
        co_return pubHandle;
      });
  expectFetchSuccess();
  EXPECT_CALL(*clientSubscriberStatsCallback_, recordFetchLatency(_));
  auto res =
      co_await clientSession_->fetch(getFetch({0, 0}, {0, 1}), fetchCallback_);
  EXPECT_FALSE(res.hasError());

  Goaway received;
  EXPECT_CALL(*fetchCallback_, goaway(_))
      .WillOnce(testing::Invoke([&received](Goaway goaway) {
        received = std::move(goaway);
      }));

  serverSession_->requestStreamGoaway(
      kFirstRequestID,
      "moqt://relay-b.example/path",
      std::chrono::milliseconds(5000));
  co_await rescheduleN(4);

  EXPECT_EQ(received.newSessionUri, "moqt://relay-b.example/path");
  EXPECT_EQ(received.timeout, 5000);
  EXPECT_FALSE(received.requestID.has_value());
  EXPECT_FALSE(clientWt_->isSessionClosed());
  EXPECT_FALSE(serverSession_->isClosed());

  folly::coro::Baton cancelBaton;
  EXPECT_CALL(*pubHandle, fetchCancel(testing::_)).WillOnce([&] {
    cancelBaton.post();
  });
  EXPECT_CALL(*fetchCallback_, reset(ResetStreamErrorCode::CANCELLED));
  res.value()->fetchCancel();
  co_await cancelBaton;

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(
    Draft18RequestStreamGoawayTest,
    PublisherDoesNotSendDuplicateRequestStreamGoaway) {
  co_await setupMoQSession();
  expectSubscribe([](auto sub, auto /* pub */) -> TaskSubscribeResult {
    co_return makeSubscribeOkResult(sub, AbsoluteLocation{0, 0});
  });
  auto result = co_await clientSession_->subscribe(
      getSubscribe(kTestTrackName), subscribeCallback_);
  EXPECT_FALSE(result.hasError());

  EXPECT_CALL(*subscribeCallback_, goaway(_)).Times(1);

  serverSession_->requestStreamGoaway(
      kFirstRequestID,
      "moqt://relay-b.example/path",
      std::chrono::milliseconds(5000));
  serverSession_->requestStreamGoaway(
      kFirstRequestID,
      "moqt://relay-c.example/path",
      std::chrono::milliseconds(5000));
  co_await rescheduleN(4);

  EXPECT_FALSE(clientWt_->isSessionClosed());
  EXPECT_FALSE(serverSession_->isClosed());

  result.value()->unsubscribe();
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// After a request-stream GOAWAY timeout, a subscription ends gracefully with
// PUBLISH_DONE(GOING_AWAY). The session itself remains open.
CO_TEST_P_X(
    Draft18RequestStreamGoawayTest,
    PublisherSendsPublishDoneAfterTimeout) {
  co_await setupMoQSession();
  std::shared_ptr<MockSubscriptionHandle> pubHandle;
  expectSubscribe(
      [&pubHandle](auto sub, auto /* pub */) -> TaskSubscribeResult {
        pubHandle = makeSubscribeOkResult(sub, AbsoluteLocation{0, 0});
        co_return pubHandle;
      });
  auto result = co_await clientSession_->subscribe(
      getSubscribe(kTestTrackName), subscribeCallback_);
  EXPECT_FALSE(result.hasError());

  EXPECT_CALL(*subscribeCallback_, goaway(_)).WillOnce(testing::Return());
  folly::coro::Baton publishDoneReceived;
  PublishDone received;
  EXPECT_CALL(*subscribeCallback_, publishDone(_))
      .WillOnce(
          testing::Invoke(
              [&](PublishDone done)
                  -> folly::Expected<folly::Unit, MoQPublishError> {
                received = std::move(done);
                publishDoneReceived.post();
                return folly::unit;
              }));
  // Publisher-side cleanup accounts for the request as a subscription end.
  EXPECT_CALL(*serverPublisherStatsCallback_, onSubscriptionEnd()).Times(1);

  auto requestStream = serverWt_->writeHandles.at(0);

  // 1ms real timeout; the event loop driven by the test fires it.
  serverSession_->requestStreamGoaway(
      kFirstRequestID,
      "moqt://relay-b.example/path",
      std::chrono::milliseconds(1));
  co_await publishDoneReceived;

  EXPECT_EQ(received.statusCode, PublishDoneStatusCode::GOING_AWAY);
  auto requestError = requestStream->getWriteErr();
  EXPECT_FALSE(requestError.has_value());
  // PUBLISH_DONE terminates the request but does not close the session.
  EXPECT_FALSE(clientWt_->isSessionClosed());
  EXPECT_FALSE(serverSession_->isClosed());
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(
    Draft18RequestStreamGoawayTest,
    PendingSubscribeGoawayIgnoresDeferredDoneAndLateSubscribeOk) {
  co_await setupMoQSession();

  folly::coro::Baton subscribeStarted;
  folly::coro::Baton releaseSubscribe;
  expectSubscribe(
      [&](auto sub, auto pub) -> TaskSubscribeResult {
        EXPECT_TRUE(pub->publishDone(getTrackEndedPublishDone(sub.requestID))
                        .hasValue());
        subscribeStarted.post();
        co_await releaseSubscribe;
        co_return makeSubscribeOkResult(sub, AbsoluteLocation{0, 0});
      },
      MoQControlCodec::Direction::SERVER,
      std::nullopt,
      /*expectResultStat=*/false);

  EXPECT_CALL(
      *serverPublisherStatsCallback_,
      onPublishDone(PublishDoneStatusCode::TRACK_ENDED))
      .Times(0);
  EXPECT_CALL(*serverPublisherStatsCallback_, onSubscriptionBegin()).Times(0);
  EXPECT_CALL(*serverPublisherStatsCallback_, onSubscriptionEnd()).Times(0);

  auto subscribeResult =
      co_withExecutor(
          &eventBase_,
          clientSession_->subscribe(
              getSubscribe(kTestTrackName), subscribeCallback_))
          .start();
  co_await subscribeStarted;

  serverSession_->requestStreamGoaway(
      kFirstRequestID,
      "moqt://relay-b.example/path",
      std::chrono::milliseconds(1));

  auto result = co_await std::move(subscribeResult).via(&eventBase_);
  EXPECT_TRUE(result.hasError());

  releaseSubscribe.post();
  co_await rescheduleN(4);
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(
    Draft18RequestStreamGoawayTest,
    DeferredPublishDoneCancelsGoawayReset) {
  co_await setupMoQSession();

  folly::coro::Baton publishDoneSent;
  std::shared_ptr<SubgroupConsumer> subgroupPublisher;
  expectSubscribe(
      [this, &subgroupPublisher](auto sub, auto pub) -> TaskSubscribeResult {
        // Keep response bytes local so this exercises sender-side timer state.
        serverWt_->writeHandles.at(0)->setImmediateDelivery(false);
        auto subgroup = pub->beginSubgroup(0, 0, 0);
        EXPECT_TRUE(subgroup.hasValue());
        subgroupPublisher = subgroup.value();
        serverWt_->writeHandles.at(serverObjectStreamId())
            ->setImmediateDelivery(false);
        EXPECT_TRUE(subgroupPublisher->object(0, moxygen::test::makeBuf(10))
                        .hasValue());
        EXPECT_TRUE(pub->publishDone(getTrackEndedPublishDone(sub.requestID))
                        .hasValue());
        serverSession_->requestStreamGoaway(
            sub.requestID,
            "moqt://relay-b.example/path",
            std::chrono::milliseconds(1));
        co_return makeSubscribeOkResult(sub, AbsoluteLocation{0, 0});
      });

  EXPECT_CALL(
      *serverPublisherStatsCallback_,
      onPublishDone(PublishDoneStatusCode::TRACK_ENDED))
      .WillOnce([&] { publishDoneSent.post(); });

  auto subscribeResult =
      co_withExecutor(
          &eventBase_,
          clientSession_->subscribe(
              getSubscribe(kTestTrackName), subscribeCallback_))
          .start();
  co_await publishDoneSent;

  auto requestStream = serverWt_->writeHandles.at(0);
  auto dataStream = serverWt_->writeHandles.at(serverObjectStreamId());
  co_await folly::coro::sleep(std::chrono::milliseconds(20));
  EXPECT_FALSE(requestStream->getWriteErr().has_value());
  EXPECT_FALSE(dataStream->getWriteErr().has_value());

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
  auto result = co_await std::move(subscribeResult).via(&eventBase_);
  EXPECT_TRUE(result.hasError());
}

CO_TEST_P_X(
    Draft18RequestStreamGoawayTest,
    GoingAwayResetSynthesizesGoingAwayPublishDone) {
  auto subscription = co_await openClientSubscription();
  if (!subscription) {
    co_return;
  }

  folly::coro::Baton publishDoneReceived;
  PublishDone received;
  EXPECT_CALL(*subscribeCallback_, publishDone(_))
      .WillOnce(
          testing::Invoke(
              [&](PublishDone done)
                  -> folly::Expected<folly::Unit, MoQPublishError> {
                received = std::move(done);
                publishDoneReceived.post();
                return folly::unit;
              }));

  clientWt_->readHandles.at(0)->deliverPeerReset(0x4);
  co_await publishDoneReceived;

  EXPECT_EQ(received.statusCode, PublishDoneStatusCode::GOING_AWAY);
  EXPECT_FALSE(clientWt_->isSessionClosed());
  EXPECT_FALSE(serverSession_->isClosed());
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// A request stream reset just before a close is usually the close itself, so
// the PUBLISH_DONE the subscriber made up for it becomes SESSION_CLOSED.
CO_TEST_P_X(
    Draft18RequestStreamGoawayTest,
    ResetJustBeforeACloseEndsWithSessionClosed) {
  auto subscription = co_await openClientSubscription();
  if (!subscription) {
    co_return;
  }

  folly::coro::Baton publishDoneReceived;
  EXPECT_CALL(*subscribeCallback_, publishDone(_))
      .WillOnce([&](const PublishDone& done) {
        EXPECT_EQ(done.statusCode, PublishDoneStatusCode::SESSION_CLOSED);
        publishDoneReceived.post();
        return folly::Expected<folly::Unit, MoQPublishError>(folly::unit);
      });

  serverWt_->writeHandles.at(0)->resetStream(
      folly::to_underlying(ResetStreamErrorCode::CANCELLED));
  co_await rescheduleN(4);
  EXPECT_FALSE(publishDoneReceived.ready());

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
  co_await publishDoneReceived;
}

// FETCH variant: on timeout the publisher resets both the request (bidi) stream
// and the FETCH data stream with GOING_AWAY. Post-FETCH_OK the subscriber's
// bidi peer-termination is disarmed (the data streams own completion), so the
// observable signal is reset(GOING_AWAY) on the data stream. The publisher must
// open the FETCH data stream (write an object) first; a FETCH stream is created
// lazily on first write, so an unopened stream has nothing to reset on the
// wire.
CO_TEST_P_X(
    Draft18RequestStreamGoawayTest,
    PublisherResetsFetchStreamAfterTimeout) {
  co_await setupMoQSession();
  std::shared_ptr<FetchConsumer> fetchPub;
  expectFetch(
      [&fetchPub, this](Fetch fetch, auto inFetchPub) -> TaskFetchResult {
        fetchPub = std::move(inFetchPub);
        eventBase_.add(
            [fetchPub = fetchPub] { fetchPub->object(0, 0, 0, makeBuf(100)); });
        co_return makeFetchOkResult(fetch, AbsoluteLocation{100, 100});
      });
  expectFetchSuccess();
  EXPECT_CALL(*clientSubscriberStatsCallback_, recordFetchLatency(_));

  folly::coro::Baton objectReceived;
  EXPECT_CALL(
      *fetchCallback_, object(0, 0, 0, HasChainDataLengthOf(100), _, false, _))
      .WillOnce(testing::Invoke([&] {
        objectReceived.post();
        return folly::unit;
      }));
  auto res =
      co_await clientSession_->fetch(getFetch({0, 0}, {0, 1}), fetchCallback_);
  EXPECT_FALSE(res.hasError());
  // Wait until the FETCH data stream is open at the subscriber.
  co_await objectReceived;
  auto dataStream = serverWt_->writeHandles.at(serverObjectStreamId());

  EXPECT_CALL(*fetchCallback_, goaway(_)).WillOnce(testing::Return());
  folly::coro::Baton resetReceived;
  ResetStreamErrorCode resetCode{ResetStreamErrorCode::INTERNAL_ERROR};
  EXPECT_CALL(*fetchCallback_, reset(_))
      .WillOnce(testing::Invoke([&](ResetStreamErrorCode code) {
        resetCode = code;
        resetReceived.post();
      }));

  serverSession_->requestStreamGoaway(
      kFirstRequestID,
      "moqt://relay-b.example/path",
      std::chrono::milliseconds(1));
  co_await resetReceived;

  EXPECT_EQ(resetCode, ResetStreamErrorCode::GOING_AWAY);
  auto dataError = dataStream->getWriteErr();
  EXPECT_TRUE(dataError.has_value());
  if (dataError) {
    EXPECT_EQ(*dataError, 0x4);
  }
  EXPECT_FALSE(clientWt_->isSessionClosed());
  EXPECT_FALSE(serverSession_->isClosed());
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// A timeout of 0 means "no specific timeout": the publisher arms no reset
// timer, so the request stream is never reset and the session stays open.
CO_TEST_P_X(
    Draft18RequestStreamGoawayTest,
    ZeroTimeoutDoesNotResetSubscribeStream) {
  co_await setupMoQSession();
  std::shared_ptr<MockSubscriptionHandle> pubHandle;
  expectSubscribe(
      [&pubHandle](auto sub, auto /* pub */) -> TaskSubscribeResult {
        pubHandle = makeSubscribeOkResult(sub, AbsoluteLocation{0, 0});
        co_return pubHandle;
      });
  auto result = co_await clientSession_->subscribe(
      getSubscribe(kTestTrackName), subscribeCallback_);
  EXPECT_FALSE(result.hasError());

  EXPECT_CALL(*subscribeCallback_, goaway(_)).WillOnce(testing::Return());
  // No reset timer is armed, so no PUBLISH_DONE is delivered.
  EXPECT_CALL(*subscribeCallback_, publishDone(_)).Times(0);

  serverSession_->requestStreamGoaway(
      kFirstRequestID,
      "moqt://relay-b.example/path",
      std::chrono::milliseconds(0));
  co_await rescheduleN(4);

  EXPECT_FALSE(clientWt_->isSessionClosed());
  EXPECT_FALSE(serverSession_->isClosed());
  result.value()->unsubscribe();
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// Tearing down the request before the timeout elapses cancels the reset timer
// (via ~PublisherImpl), so no spurious GOING_AWAY reset fires and there is no
// use-after-free. A large timeout guarantees teardown wins the race.
CO_TEST_P_X(
    Draft18RequestStreamGoawayTest,
    UnsubscribeBeforeTimeoutCancelsReset) {
  co_await setupMoQSession();
  std::shared_ptr<MockSubscriptionHandle> pubHandle;
  expectSubscribe(
      [&pubHandle](auto sub, auto /* pub */) -> TaskSubscribeResult {
        pubHandle = makeSubscribeOkResult(sub, AbsoluteLocation{0, 0});
        co_return pubHandle;
      });
  auto result = co_await clientSession_->subscribe(
      getSubscribe(kTestTrackName), subscribeCallback_);
  EXPECT_FALSE(result.hasError());

  EXPECT_CALL(*subscribeCallback_, goaway(_)).WillOnce(testing::Return());
  // The timer-driven reset must not fire after the request is torn down.
  EXPECT_CALL(*subscribeCallback_, publishDone(_)).Times(0);
  EXPECT_CALL(*pubHandle, unsubscribe(testing::_));

  // A large timeout guarantees the reset timer cannot elapse during the loop
  // pumps below, so any observed reset would be a lifecycle bug, not the timer.
  serverSession_->requestStreamGoaway(
      kFirstRequestID,
      "moqt://relay-b.example/path",
      std::chrono::milliseconds(60000));
  co_await rescheduleN(4);

  // Tear down the request; this destroys the publisher and cancels its timer.
  result.value()->unsubscribe();
  co_await rescheduleN(4);

  EXPECT_FALSE(clientWt_->isSessionClosed());
  EXPECT_FALSE(serverSession_->isClosed());
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// Sending a request-stream GOAWAY for an unknown request is a no-op: no frame
// reaches the peer, nothing crashes, the session stays open.
CO_TEST_P_X(Draft18RequestStreamGoawayTest, PublisherSendUnknownRequestIsNoOp) {
  co_await setupMoQSession();

  EXPECT_CALL(*subscribeCallback_, goaway(_)).Times(0);
  serverSession_->requestStreamGoaway(
      RequestID(999), "", std::chrono::milliseconds(5000));
  co_await rescheduleN(4);

  EXPECT_FALSE(clientWt_->isSessionClosed());
  EXPECT_FALSE(serverSession_->isClosed());
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// On a pre-draft-18 session requestStreamGoaway is a no-op: the explicit
// version guard returns before writing anything, so no GOAWAY reaches the peer
// and nothing crashes.
CO_TEST_P_X(PreDraft18Test, RequestStreamGoawayIsNoOpPreDraft18) {
  co_await setupMoQSession();

  EXPECT_CALL(*subscribeCallback_, goaway(_)).Times(0);
  serverSession_->requestStreamGoaway(
      RequestID(0),
      "moqt://relay-b.example/path",
      std::chrono::milliseconds(5000));
  co_await rescheduleN(4);

  EXPECT_FALSE(clientWt_->isSessionClosed());
  EXPECT_FALSE(serverSession_->isClosed());
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(MoQSessionTest, UniStreamBeforeSetup) {
  if (useUniControlStreams(getServerSelectedVersion())) {
    // Draft 18+ uses uni streams for control, so receiving one before
    // setup is expected behavior, not an error.
    co_return;
  }
  EXPECT_FALSE(clientWt_->isSessionClosed());
  serverWt_->createUniStream();
  // Check that the client closed the session
  EXPECT_TRUE(clientWt_->isSessionClosed());
  co_return;
}
CO_TEST_P_X(MoQSessionTest, DatagramBeforeSetup) {
  EXPECT_FALSE(clientWt_->isSessionClosed());
  clientSession_->onDatagram(folly::IOBuf::copyBuffer("hello world"));
  EXPECT_TRUE(clientWt_->isSessionClosed());
  co_return;
}
CO_TEST_P_X(Draft18Test, PeerRequestIDAtEndOfSpaceClosesSession) {
  co_await setupMoQSession();

  auto subscribeRequest = getSubscribe(kTestTrackName);
  subscribeRequest.requestID =
      RequestID(std::numeric_limits<uint64_t>::max() - 1);
  static_cast<MoQControlCodec::ControlCallback&>(*serverSession_)
      .onSubscribe(subscribeRequest);

  EXPECT_TRUE(serverWt_->isSessionClosed());
}

CO_TEST_P_X(Draft18Test, PaddingDatagramIsDiscarded) {
  co_await setupMoQSession();
  MoQFrameWriter writer(kVersionDraft18);
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  auto result = writer.writePaddingDatagram(writeBuf, 8);
  EXPECT_TRUE(result.hasValue());
  if (result.hasError()) {
    co_return;
  }

  clientSession_->onDatagram(writeBuf.move());

  EXPECT_FALSE(clientWt_->isSessionClosed());
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
  co_return;
}
CO_TEST_P_X(Draft18Test, PaddingDatagramWithNonZeroByteClosesSession) {
  co_await setupMoQSession();
  MoQFrameWriter writer(kVersionDraft18);
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  auto result = writer.writePaddingDatagram(writeBuf, 0);
  EXPECT_TRUE(result.hasValue());
  if (result.hasError()) {
    co_return;
  }
  const uint8_t invalidPadding = 0x01;
  writeBuf.append(&invalidPadding, sizeof(invalidPadding));

  clientSession_->onDatagram(writeBuf.move());

  EXPECT_TRUE(clientWt_->isSessionClosed());
  co_return;
}
CO_TEST_P_X(MoQSessionTest, EmptyUnidirectionalStream) {
  co_await setupMoQSession();

  auto wh = CHECK_NOTNULL(serverWt_->createUniStream().value_or(nullptr));
  wh->writeStreamData(
      /*data=*/nullptr, /*fin=*/true, /*byteEventCallback=*/nullptr);

  co_await folly::coro::sleep(std::chrono::milliseconds(50));
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// cleanup() erases the pubTracks_ entry before retiring the publisher, so the
// PUBLISH_DONE it used to send could only miss its own lookup and never reached
// the wire. The stat has to stay silent with it.
CO_TEST_P_X(MoQSessionTest, SessionCloseRetiresPublisherWithoutPublishDone) {
  co_await setupMoQSession();
  expectSubscribe([](auto sub, auto pub) -> TaskSubscribeResult {
    EXPECT_FALSE(pub->beginSubgroup(0, 0, 0).hasError());
    co_return makeSubscribeOkResult(sub, AbsoluteLocation{0, 0});
  });
  auto res = co_await clientSession_->subscribe(
      getSubscribe(kTestTrackName), subscribeCallback_);
  EXPECT_FALSE(res.hasError());

  EXPECT_CALL(*serverPublisherStatsCallback_, onPublishDone(_)).Times(0);
  EXPECT_CALL(*subscribeCallback_, publishDone(_))
      .WillOnce(testing::Return(folly::unit));

  serverSession_->close(SessionCloseErrorCode::NO_ERROR);
  co_await rescheduleN(2);
}

class MoQBidiSetupGateTest : public MoQSessionTest {
 public:
  folly::Expected<folly::Unit, SessionCloseErrorCode> validateAuthority(
      const moxygen::Setup& setup,
      uint64_t version,
      std::shared_ptr<MoQSession> session) override {
    if (rejectAuthority_) {
      return folly::makeUnexpected(SessionCloseErrorCode::PROTOCOL_VIOLATION);
    }
    return MoQSessionTest::validateAuthority(
        setup, version, std::move(session));
  }

 protected:
  struct PendingPublish {
    RequestID requestID;
    std::shared_ptr<proxygen::test::FakeStreamHandle> request;
    std::shared_ptr<proxygen::test::FakeStreamHandle> response;
  };

  void prepareServerSetup() {
    clientSession_->setPublishHandler(clientPublisher);
    clientSession_->setSubscribeHandler(clientSubscriber);
    serverSession_->setPublishHandler(serverPublisher);
    serverSession_->setSubscribeHandler(serverSubscriber);
    moxygen::Setup setup;
    setup.params.insertParam(
        SetupParameter{
            folly::to_underlying(SetupKey::MAX_REQUEST_ID),
            initialMaxRequestID_});
    EXPECT_TRUE(serverSession_->sendSetup(std::move(setup)).hasValue());
  }

  void sendClientSetup() {
    clientSession_->start();
    serverSession_->start();
    EXPECT_TRUE(clientSession_->sendSetup(getClientSetup(initialMaxRequestID_))
                    .hasValue());
  }

  PendingPublish publishBeforeSetup(uint64_t sequence) {
    auto bidi = clientWt_->createBidiStream().value();
    const auto streamId = bidi.writeHandle->getID();
    PublishRequest request{
        RequestID(sequence * 2),
        FullTrackName{TrackNamespace{{"setup-gate"}}, std::to_string(sequence)},
        TrackAlias(100 + sequence),
        GroupOrder::OldestFirst,
        AbsoluteLocation{0, 100},
        true,
        {}};
    MoQFrameWriter writer(kVersionDraft18);
    folly::IOBufQueue bytes{folly::IOBufQueue::cacheChainLength()};
    EXPECT_TRUE(writer.writePublish(bytes, request).hasValue());
    EXPECT_TRUE(bidi.writeHandle->writeStreamData(bytes.move(), false, nullptr)
                    .hasValue());
    return {
        request.requestID,
        clientWt_->writeHandles.at(streamId),
        clientWt_->readHandles.at(streamId)};
  }

  static void expectUnread(const PendingPublish& stream) {
    EXPECT_EQ(stream.request->readCount_, 0);
    EXPECT_EQ(stream.response->dataWritten_, 0);
  }

  folly::coro::movable_task<void> expectPublishReply(
      const PendingPublish& stream) {
    for (int i = 0; i < 50 && stream.response->dataWritten_ == 0; ++i) {
      co_await folly::coro::co_reschedule_on_current_executor;
    }
    CO_ASSERT_GT(stream.response->dataWritten_, 0);
    struct Reply : MoQControlCodec::ControlCallback {
      void onRequestOk(RequestOk value, FrameType) override {
        ok = std::move(value);
      }
      void onRequestError(RequestError value, FrameType) override {
        rejected = std::move(value);
      }
      void onConnectionError(ErrorCode value) override {
        parseError = value;
      }
      std::optional<RequestOk> ok;
      std::optional<RequestError> rejected;
      std::optional<ErrorCode> parseError;
    } reply;
    MoQBidiStreamCodec codec(
        kVersionDraft18,
        &reply,
        std::initializer_list<FrameType>{},
        stream.requestID,
        FrameType::REQUEST_OK);
    codec.onIngress(stream.response->buf_.move(), false);
    EXPECT_FALSE(reply.parseError.has_value());
    EXPECT_FALSE(reply.rejected.has_value());
    CO_ASSERT_TRUE(reply.ok.has_value());
    EXPECT_EQ(reply.ok->requestID, stream.requestID);
  }

  bool rejectAuthority_{false};
};

INSTANTIATE_TEST_SUITE_P(
    MoQBidiSetupGateTest,
    MoQBidiSetupGateTest,
    testing::Values(
        VersionParams{{kVersionDraft18}, kVersionDraft18},
        VersionParams{{kVersionDraft22}, kVersionDraft22}),
    versionParamsName);

CO_TEST_P_X(MoQBidiSetupGateTest, PublishWaitsForAcceptedSetup) {
  prepareServerSetup();
  std::vector<RequestID> dispatched;
  EXPECT_CALL(*serverSubscriber, publish(_, _))
      .Times(3)
      .WillRepeatedly([&](const PublishRequest& request, auto) {
        dispatched.push_back(request.requestID);
        return makePublishOkResult(request);
      });
  auto first = publishBeforeSetup(0);
  auto second = publishBeforeSetup(1);
  co_await rescheduleN(5);
  EXPECT_TRUE(dispatched.empty());
  expectUnread(first);
  expectUnread(second);

  folly::coro::Baton serverSetupDone;
  folly::Try<moxygen::Setup> serverSetupResult;
  co_withExecutor(MoQExecutor_.get(), serverSession_->awaitPeerSetup())
      .start([&](folly::Try<moxygen::Setup>&& result) {
        serverSetupResult = std::move(result);
        serverSetupDone.post();
      });
  sendClientSetup();
  auto pipelined = publishBeforeSetup(2);
  co_await clientSession_->awaitPeerSetup();
  co_await serverSetupDone;
  EXPECT_TRUE(serverSetupResult.hasValue());
  co_await expectPublishReply(first);
  co_await expectPublishReply(second);
  co_await expectPublishReply(pipelined);
  EXPECT_THAT(
      dispatched,
      testing::UnorderedElementsAre(RequestID(0), RequestID(2), RequestID(4)));
  serverSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(MoQBidiSetupGateTest, CancellationIsIsolatedAcrossStreamChurn) {
  prepareServerSetup();
  clientWt_->setMaxLocalBidiStreams(2);
  size_t dispatched = 0;
  EXPECT_CALL(*serverSubscriber, publish(_, _))
      .WillOnce([&](const PublishRequest& request, auto) {
        ++dispatched;
        return makePublishOkResult(request);
      });
  auto survivor = publishBeforeSetup(0);
  for (uint64_t i = 1; i <= 32; ++i) {
    auto cancelled = publishBeforeSetup(i);
    co_await rescheduleN(5);
    expectUnread(cancelled);
    EXPECT_TRUE(cancelled.response->stopSending(0).hasValue());
    for (int turn = 0; turn < 50 && cancelled.request->stopSendingCount_ == 0;
         ++turn) {
      co_await folly::coro::co_reschedule_on_current_executor;
    }
    EXPECT_EQ(cancelled.request->stopSendingCount_, 1);
    expectUnread(cancelled);
    expectUnread(survivor);
    EXPECT_EQ(dispatched, 0);
    EXPECT_EQ(clientWt_->openLocalBidiStreams().size(), 1);
  }
  sendClientSetup();
  co_await clientSession_->awaitPeerSetup();
  co_await expectPublishReply(survivor);
  EXPECT_EQ(dispatched, 1);
  serverSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(MoQBidiSetupGateTest, RejectedAuthorityStopsWaitingRequests) {
  prepareServerSetup();
  rejectAuthority_ = true;
  EXPECT_CALL(*serverSubscriber, publish(_, _)).Times(0);
  RecordingSessionCloseCallback callback;
  serverSession_->setSessionCloseCallback(&callback);
  auto first = publishBeforeSetup(0);
  auto second = publishBeforeSetup(1);
  co_await rescheduleN(5);
  expectUnread(first);
  expectUnread(second);
  sendClientSetup();
  co_await callback.closed;
  co_await rescheduleN(5);
  EXPECT_EQ(callback.errorCode, SessionCloseErrorCode::PROTOCOL_VIOLATION);
  EXPECT_TRUE(serverWt_->isSessionClosed());
  expectUnread(first);
  expectUnread(second);
  EXPECT_GT(first.request->stopSendingCount_, 0);
  EXPECT_GT(second.request->stopSendingCount_, 0);
  EXPECT_TRUE(clientWt_->openLocalBidiStreams().empty());
}

CO_TEST_P_X(MoQBidiSetupGateTest, LocalCloseStopsWaitingRequests) {
  prepareServerSetup();
  EXPECT_CALL(*serverSubscriber, publish(_, _)).Times(0);
  RecordingSessionCloseCallback callback;
  serverSession_->setSessionCloseCallback(&callback);
  auto first = publishBeforeSetup(0);
  auto second = publishBeforeSetup(1);
  co_await rescheduleN(5);
  expectUnread(first);
  expectUnread(second);
  serverSession_->close(SessionCloseErrorCode::NO_ERROR);
  co_await callback.closed;
  co_await rescheduleN(5);
  EXPECT_EQ(callback.errorCode, SessionCloseErrorCode::NO_ERROR);
  expectUnread(first);
  expectUnread(second);
  EXPECT_GT(first.request->stopSendingCount_, 0);
  EXPECT_GT(second.request->stopSendingCount_, 0);
  EXPECT_TRUE(clientWt_->openLocalBidiStreams().empty());
}

CO_TEST_P_X(MoQBidiSetupGateTest, WaitingDoesNotRetainFinalSessionOwner) {
  clientWt_->setPeerHandler(nullptr);
  serverSession_.reset();
  bool destroyed = false;
  serverSession_ = std::shared_ptr<MoQSession>(
      new MoQRelaySession(
          folly::MaybeManagedPtr<proxygen::WebTransport>(serverWt_.get()),
          kVersionDraft18,
          *this,
          MoQExecutor_),
      [&](MoQSession* session) {
        delete session;
        destroyed = true;
      });
  serverSession_->setSubscribeHandler(serverSubscriber);
  EXPECT_CALL(*serverSubscriber, publish(_, _)).Times(0);
  clientWt_->setPeerHandler(serverSession_.get());
  auto pending = publishBeforeSetup(0);
  co_await rescheduleN(5);
  expectUnread(pending);
  clientWt_->setPeerHandler(nullptr);
  serverSession_.reset();
  EXPECT_TRUE(destroyed);
  co_await rescheduleN(5);
  expectUnread(pending);
  EXPECT_EQ(pending.request->stopSendingCount_, 1);
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(MoQBidiSetupGateTest, VersionTestSeamDoesNotWait) {
  prepareServerSetup();
  serverSession_->markSetupCompleteForTesting();
  EXPECT_CALL(*serverSubscriber, publish(_, _))
      .WillOnce([](const PublishRequest& request, auto) {
        return makePublishOkResult(request);
      });
  auto request = publishBeforeSetup(0);
  co_await expectPublishReply(request);
  serverSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// A subscription ends with PUBLISH_DONE or an unsubscribe. Session close does
// not send PUBLISH_DONE, so the publisher's handle has to be unsubscribed.
CO_TEST_P_X(MoQSessionTest, SessionCloseUnsubscribesPublisherHandle) {
  co_await setupMoQSession();
  std::shared_ptr<MockSubscriptionHandle> pubHandle;
  expectSubscribe(
      [&pubHandle](auto sub, auto /* pub */) -> TaskSubscribeResult {
        pubHandle = makeSubscribeOkResult(sub, AbsoluteLocation{0, 0});
        co_return pubHandle;
      });
  auto res = co_await clientSession_->subscribe(
      getSubscribe(kTestTrackName), subscribeCallback_);
  EXPECT_FALSE(res.hasError());
  CO_ASSERT_TRUE(pubHandle != nullptr);

  EXPECT_CALL(*pubHandle, unsubscribe(testing::_)).Times(1);
  EXPECT_CALL(*subscribeCallback_, publishDone(_))
      .WillOnce(testing::Return(folly::unit));

  serverSession_->close(SessionCloseErrorCode::NO_ERROR);
  co_await rescheduleN(2);
}

// === Uni Control Stream tests (draft-18-meta-00) ===

class MoQUniControlTest : public MoQSessionTest {};

INSTANTIATE_TEST_SUITE_P(
    MoQUniControlTest,
    MoQUniControlTest,
    testing::Values(
        VersionParams{{kVersionDraft18}, kVersionDraft18},
        VersionParams{{kVersionDraft22}, kVersionDraft22}),
    versionParamsName);

CO_TEST_P_X(MoQUniControlTest, UniControlSetup) {
  co_await setupMoQSession();
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(MoQUniControlTest, UniControlSubscribeAfterSetup) {
  co_await setupMoQSession();
  expectSubscribe([](auto sub, auto pub) -> TaskSubscribeResult {
    auto pubResult = pub->beginSubgroup(0, 0, 0);
    EXPECT_FALSE(pubResult.hasError());
    co_return makeSubscribeOkResult(sub, AbsoluteLocation{0, 0});
  });
  auto subscribeRequest = getSubscribe(kTestTrackName);
  auto res =
      co_await clientSession_->subscribe(subscribeRequest, subscribeCallback_);
  EXPECT_TRUE(res.hasValue());
  res.value()->unsubscribe();
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(MoQUniControlTest, UniControlFetchAfterSetup) {
  co_await setupMoQSession();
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

  folly::coro::Baton baton;
  EXPECT_CALL(
      *fetchCallback_, object(0, 0, 0, HasChainDataLengthOf(100), _, true, _))
      .WillOnce([&] {
        baton.post();
        return folly::unit;
      });
  expectFetchSuccess();
  EXPECT_CALL(*clientSubscriberStatsCallback_, recordFetchLatency(_));
  auto res =
      co_await clientSession_->fetch(getFetch({0, 0}, {0, 1}), fetchCallback_);
  EXPECT_FALSE(res.hasError());
  co_await baton;
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(MoQUniControlTest, UniControlDataStreamBeforeSetup) {
  // Verify that a data uni stream arriving before setup completes is
  // buffered and replayed with its initial data after setup.
  clientSession_->setPublishHandler(clientPublisher);
  clientSession_->setSubscribeHandler(clientSubscriber);
  serverSession_->setPublishHandler(serverPublisher);
  serverSession_->setSubscribeHandler(serverSubscriber);

  clientSession_->start();
  serverSession_->start();

  // Server sends SERVER_SETUP
  moxygen::Setup serverSetup;
  serverSetup.params.insertParam(
      SetupParameter{
          folly::to_underlying(SetupKey::MAX_REQUEST_ID),
          initialMaxRequestID_});
  serverSetup.params.insertParam(
      SetupParameter{
          folly::to_underlying(SetupKey::MAX_AUTH_TOKEN_CACHE_SIZE), 16});
  serverSession_->sendSetup(std::move(serverSetup));

  // Before client completes setup, server opens a data uni stream with
  // a subgroup header + object. This exercises handlePreSetupUniStream's
  // buffering path and verifies initialData is preserved on replay.
  auto dataWh = CHECK_NOTNULL(serverWt_->createUniStream().value_or(nullptr));
  folly::IOBufQueue dataBuf{folly::IOBufQueue::cacheChainLength()};
  MoQFrameWriter writer(kVersionDraft18);
  TrackAlias trackAlias(0); // will match requestID 0
  ObjectHeader objHeader(0, 0, 0, 0, ObjectStatus::NORMAL);
  objHeader.length = 5;
  writer.writeSubgroupHeader(
      dataBuf, trackAlias, objHeader, SubgroupOptions{.hasExtensions = true});
  writer.writeStreamObject(
      dataBuf,
      getSubgroupStreamType(
          kVersionDraft18, SubgroupIDFormat::Present, true, false),
      objHeader,
      makeBuf(5));
  // Don't FIN yet — the stream must stay open until after subscribe
  // so the read loop can wait for the alias baton
  dataWh->writeStreamData(dataBuf.move(), false, nullptr);

  // Now complete client setup
  clientSession_->setServerMaxTokenCacheSizeGuess(1024);
  auto peerSetup =
      co_await clientSession_->setup(getClientSetup(initialMaxRequestID_));

  // Yield so the replayed data stream's read loop can execute and
  // register its alias baton in aliasWaiters_
  co_await folly::coro::co_reschedule_on_current_executor;

  // Subscribe so the client registers trackAlias=0. The buffered data
  // stream's read loop will resolve once the alias is known.
  expectSubscribe([](auto sub, auto /*pub*/) -> TaskSubscribeResult {
    co_return makeSubscribeOkResult(sub, AbsoluteLocation{0, 0});
  });

  auto sgConsumer =
      std::make_shared<testing::StrictMock<MockSubgroupConsumer>>();
  folly::coro::Baton baton;
  EXPECT_CALL(*subscribeCallback_, beginSubgroup(0, 0, _, _))
      .WillOnce(testing::Return(sgConsumer));
  EXPECT_CALL(*sgConsumer, object(0, HasChainDataLengthOf(5), _, _))
      .WillOnce([&](auto, auto, const auto&, auto) {
        baton.post();
        return folly::unit;
      });
  // unsubscribe() cancels the subscription; its open subgroup is reset.
  EXPECT_CALL(*sgConsumer, reset(_));

  auto subscribeRequest = getSubscribe(kTestTrackName);
  auto res =
      co_await clientSession_->subscribe(subscribeRequest, subscribeCallback_);
  EXPECT_TRUE(res.hasValue());

  co_await baton;

  res.value()->unsubscribe();
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// The owner releases the session before SETUP arrives on the peer's control
// stream. The session is freed once SETUP arrives.
CO_TEST_P_X(MoQUniControlTest, ReleaseBeforePeerSetupFreesTheSession) {
  clientSession_->start();
  serverSession_->start();
  co_await rescheduleN(2);

  std::weak_ptr<MoQSession> weakClient = clientSession_;
  clientSession_.reset();
  serverSession_->sendSetup(moxygen::Setup{});
  co_await rescheduleN(2);
  EXPECT_TRUE(weakClient.expired());

  // serverWt_ still holds a raw peer pointer to the freed client; drop it so
  // closing the server doesn't call onSessionEnd() on the dead session.
  serverWt_->setPeerHandler(nullptr);
  serverSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// The peer resolves the alias and ends the subscription in one batch of control
// messages, so the waiting read loop wakes to find the state gone again.
CO_TEST_P_X(MoQUniControlTest, UnknownAliasResolvedThenRemovedAbandonsStream) {
  co_await setupMoQSession();
  MoQSettings moqSettings;
  moqSettings.unknownAliasTimeout = std::chrono::seconds(5);
  clientSession_->setMoqSettings(moqSettings);

  auto dataWh = CHECK_NOTNULL(serverWt_->createUniStream().value_or(nullptr));
  folly::IOBufQueue dataBuf{folly::IOBufQueue::cacheChainLength()};
  MoQFrameWriter writer(kVersionDraft18);
  const TrackAlias trackAlias{0};
  ObjectHeader objHeader(0, 0, 0, 0, ObjectStatus::NORMAL);
  objHeader.length = 5;
  writer.writeSubgroupHeader(
      dataBuf, trackAlias, objHeader, SubgroupOptions{.hasExtensions = true});
  writer.writeStreamObject(
      dataBuf,
      getSubgroupStreamType(
          kVersionDraft18, SubgroupIDFormat::Present, true, false),
      objHeader,
      makeBuf(5));
  dataWh->writeStreamData(dataBuf.move(), false, nullptr);

  co_await rescheduleN(2);

  // Hold the server's responses so that SUBSCRIBE_OK and PUBLISH_DONE arrive
  // together and the client handles both before the waiting read loop runs.
  auto serverControl = serverWt_->writeHandles.at(3);
  EXPECT_NE(serverControl, nullptr);
  serverControl->setImmediateDelivery(false);
  folly::coro::Baton serverHandledSubscribe;
  expectSubscribe([&](auto sub, auto pub) -> TaskSubscribeResult {
    EXPECT_TRUE(
        pub->publishDone(getTrackEndedPublishDone(sub.requestID)).hasValue());
    serverHandledSubscribe.post();
    co_return makeSubscribeOkResult(sub, AbsoluteLocation{0, 0});
  });

  folly::coro::Baton publishDoneReceived;
  EXPECT_CALL(*subscribeCallback_, publishDone(_))
      .WillOnce(
          testing::Invoke(
              [&](PublishDone)
                  -> folly::Expected<folly::Unit, MoQPublishError> {
                publishDoneReceived.post();
                return folly::unit;
              }));

  auto subscribeFuture =
      folly::coro::co_withExecutor(
          MoQExecutor_.get(),
          folly::coro::co_invoke([&]() -> folly::coro::movable_task<void> {
            auto result = co_await clientSession_->subscribe(
                getSubscribe(kTestTrackName), subscribeCallback_);
            EXPECT_TRUE(result.hasValue());
          }))
          .start();
  co_await serverHandledSubscribe;
  co_await rescheduleN(2);
  serverControl->deliverInflightData();

  co_await std::move(subscribeFuture);
  co_await publishDoneReceived;
  co_await rescheduleN(4);

  // The read loop found the state gone on replay and stopped reading, which
  // reaches the publisher as STOP_SENDING.
  EXPECT_TRUE(
      serverWt_->writeHandles.at(dataWh->getID())->getWriteErr().has_value());
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// Closing with a read loop still waiting destroys its frame.  Nothing to assert
// beyond surviving it; the sanitizer builds are the real check.
CO_TEST_P_X(MoQUniControlTest, UnknownAliasSessionTeardownDropsWaiter) {
  co_await setupMoQSession();
  MoQSettings moqSettings;
  moqSettings.unknownAliasTimeout = std::chrono::seconds(5);
  clientSession_->setMoqSettings(moqSettings);

  auto dataWh = CHECK_NOTNULL(serverWt_->createUniStream().value_or(nullptr));
  folly::IOBufQueue dataBuf{folly::IOBufQueue::cacheChainLength()};
  MoQFrameWriter writer(kVersionDraft18);
  const TrackAlias trackAlias{0};
  ObjectHeader objHeader(0, 0, 0, 0, ObjectStatus::NORMAL);
  objHeader.length = 5;
  writer.writeSubgroupHeader(
      dataBuf, trackAlias, objHeader, SubgroupOptions{.hasExtensions = true});
  writer.writeStreamObject(
      dataBuf,
      getSubgroupStreamType(
          kVersionDraft18, SubgroupIDFormat::Present, true, false),
      objHeader,
      makeBuf(5));
  dataWh->writeStreamData(dataBuf.move(), false, nullptr);

  co_await rescheduleN(2);

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
  co_await rescheduleN(4);
}

// Drops everything the peer sends, so a test can drive one session in
// isolation.
class NullWebTransportHandler : public proxygen::WebTransportHandler {
 public:
  void onNewUniStream(
      proxygen::WebTransport::StreamReadHandle*) noexcept override {}
  void onNewBidiStream(
      proxygen::WebTransport::BidiStreamHandle) noexcept override {}
  void onDatagrams(
      std::vector<std::unique_ptr<folly::IOBuf>>) noexcept override {}
  void onSessionEnd(folly::Optional<uint32_t>) noexcept override {}
  void onSessionDrain() noexcept override {}
};

namespace {
class SetupTimeoutServer : public MoQServerBase {
 public:
  SetupTimeoutServer() : MoQServerBase("/test") {}
  void onNewSession(std::shared_ptr<MoQSession> session) override {
    ++newSessions;
    if (throwOnNewSession) {
      throw std::runtime_error("session callback failed");
    }
    if (closeOnNewSession) {
      session->close(SessionCloseErrorCode::NO_ERROR);
    }
  }
  void terminateClientSession(
      std::shared_ptr<MoQSession> /*session*/) override {
    ++terminatedSessions;
  }
  void start(const folly::SocketAddress& /*addr*/) override {}
  void stop() override {}
  using MoQServerBase::handleClientSession;

  bool closeOnNewSession{false};
  bool throwOnNewSession{false};
  size_t newSessions{0};
  size_t terminatedSessions{0};
};
} // namespace

CO_TEST_P_X(MoQVersionNegotiationTest, ServerReportsActiveSessions) {
  auto server = std::make_shared<SetupTimeoutServer>();
  auto stats = std::make_shared<testing::StrictMock<MockMoQServerStats>>();
  server->setServerStatsCallback(stats);
  size_t activeSessions = 0;
  EXPECT_CALL(*stats, onSessionBegin())
      .Times(2)
      .WillRepeatedly([&activeSessions] { ++activeSessions; });
  EXPECT_CALL(*stats, onSessionEnd())
      .Times(2)
      .WillRepeatedly([&activeSessions] { --activeSessions; });

  clientSession_->start();
  auto firstHandled =
      co_withExecutor(&eventBase_, server->handleClientSession(serverSession_))
          .start();
  co_await clientSession_->setup(getClientSetup(initialMaxRequestID_));
  EXPECT_EQ(activeSessions, 1);

  auto [secondClientWt, secondServerWt] =
      proxygen::test::FakeSharedWebTransport::makeSharedWebTransport();
  secondClientWt->setDeliveryExecutor(&eventBase_);
  secondServerWt->setDeliveryExecutor(&eventBase_);
  auto secondClient = std::make_shared<MoQRelaySession>(
      folly::MaybeManagedPtr<proxygen::WebTransport>(secondClientWt.get()),
      getServerSelectedVersion(),
      MoQExecutor_);
  auto secondServer = std::make_shared<MoQRelaySession>(
      folly::MaybeManagedPtr<proxygen::WebTransport>(secondServerWt.get()),
      getServerSelectedVersion(),
      *server,
      MoQExecutor_);
  secondClientWt->setPeerHandler(secondServer.get());
  secondServerWt->setPeerHandler(secondClient.get());

  secondClient->start();
  auto secondHandled =
      co_withExecutor(&eventBase_, server->handleClientSession(secondServer))
          .start();
  co_await secondClient->setup(getClientSetup(initialMaxRequestID_));
  EXPECT_EQ(activeSessions, 2);

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
  co_await std::move(firstHandled);
  EXPECT_EQ(activeSessions, 1);

  secondServer->close(SessionCloseErrorCode::NO_ERROR);
  co_await std::move(secondHandled);
  EXPECT_EQ(activeSessions, 0);
  EXPECT_EQ(server->terminatedSessions, 2);
}

CO_TEST_P_X(
    MoQVersionNegotiationTest,
    ServerSessionCallbackFailureReportsSessionEnd) {
  auto server = std::make_shared<SetupTimeoutServer>();
  server->throwOnNewSession = true;
  auto stats = std::make_shared<testing::StrictMock<MockMoQServerStats>>();
  server->setServerStatsCallback(stats);
  testing::InSequence sequence;
  EXPECT_CALL(*stats, onSessionBegin());
  EXPECT_CALL(*stats, onSessionEnd());

  auto result = co_await folly::coro::co_awaitTry(
      server->handleClientSession(serverSession_));
  EXPECT_TRUE(result.hasException<std::runtime_error>());
  serverSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(MoQUniControlTest, ServerClosesSessionWithoutClientSetup) {
  // The client never starts and reads none of the server's streams.
  NullWebTransportHandler nullHandler;
  serverWt_->setPeerHandler(&nullHandler);
  // serverWt_ outlives nullHandler and calls back into it on session end.
  auto peerHandlerGuard =
      folly::makeGuard([this] { serverWt_->setPeerHandler(nullptr); });
  MoQSettings moqSettings;
  moqSettings.setupTimeout = std::chrono::milliseconds(50);
  serverSession_->setMoqSettings(moqSettings);

  // handleClientSession keeps the server alive until the session ends.
  auto server = std::make_shared<SetupTimeoutServer>();
  auto stats = std::make_shared<testing::StrictMock<MockMoQServerStats>>();
  server->setServerStatsCallback(stats);
  testing::InSequence sequence;
  EXPECT_CALL(*stats, onSessionBegin());
  EXPECT_CALL(*stats, onSessionEnd());
  auto handled =
      co_withExecutor(&eventBase_, server->handleClientSession(serverSession_))
          .start();
  for (int i = 0; i < 40 && !serverWt_->isSessionClosed(); ++i) {
    co_await folly::coro::sleep(std::chrono::milliseconds(50));
  }
  EXPECT_TRUE(serverWt_->isSessionClosed());
  serverSession_->close(SessionCloseErrorCode::NO_ERROR);
  co_await std::move(handled);
}

CO_TEST_P_X(MoQUniControlTest, ClientCloseBeforeHandleClientSessionRuns) {
  auto server = std::make_shared<SetupTimeoutServer>();
  auto stats = std::make_shared<testing::StrictMock<MockMoQServerStats>>();
  server->setServerStatsCallback(stats);
  EXPECT_CALL(*stats, onSessionBegin()).Times(0);
  EXPECT_CALL(*stats, onSessionEnd()).Times(0);
  auto handled =
      co_withExecutor(&eventBase_, server->handleClientSession(serverSession_))
          .start();
  clientWt_->closeSession();
  co_await std::move(handled);
  EXPECT_TRUE(serverSession_->isClosed());
}

CO_TEST_P_X(MoQSessionTest, ControlStreamFailureClosesTheSessionWhenEnabled) {
  serverWt_->setPeerHandler(nullptr);
  if (useUniControlStreams(getServerSelectedVersion())) {
    clientWt_->setMaxLocalUniStreams(0);
  } else {
    clientWt_->setNextCreateBidiStreamError(
        proxygen::WebTransport::ErrorCode::BLOCKED);
  }
  MoQSettings moqSettings;
  moqSettings.closeOnControlStreamFailure = true;
  clientSession_->setMoqSettings(moqSettings);
  clientSession_->start();
  CO_ASSERT_TRUE(clientSession_->getCloseResult().has_value());
  EXPECT_EQ(
      clientSession_->getCloseResult()->error,
      SessionCloseErrorCode::INTERNAL_ERROR);

  auto setup = co_await folly::coro::co_awaitTry(
      clientSession_->setup(getClientSetup(initialMaxRequestID_)));
  EXPECT_TRUE(setup.hasException<folly::OperationCancelled>());
}

CO_TEST_P_X(MoQSessionTest, ControlStreamFailureWaitsForTheSetupTimeout) {
  serverWt_->setPeerHandler(nullptr);
  if (useUniControlStreams(getServerSelectedVersion())) {
    clientWt_->setMaxLocalUniStreams(0);
  } else {
    clientWt_->setNextCreateBidiStreamError(
        proxygen::WebTransport::ErrorCode::BLOCKED);
  }
  MoQSettings moqSettings;
  moqSettings.setupTimeout = std::chrono::milliseconds(100);
  clientSession_->setMoqSettings(moqSettings);
  clientSession_->start();
  EXPECT_FALSE(clientSession_->isClosed());

  auto setup = co_await folly::coro::co_awaitTry(
      clientSession_->setup(getClientSetup(initialMaxRequestID_)));
  EXPECT_TRUE(setup.hasException<folly::FutureTimeout>());
}

// Holds back the first uni stream (the peer's control stream) so that setup
// cannot complete. onSessionEnd can be delayed, because a peer that closes the
// session resets its streams before the close arrives.
class WithholdFirstUniStreamHandler : public proxygen::WebTransportHandler {
 public:
  WithholdFirstUniStreamHandler(
      MoQSession& session,
      folly::EventBase& evb,
      std::chrono::milliseconds sessionEndDelay = std::chrono::milliseconds(0))
      : session_(session), evb_(evb), sessionEndDelay_(sessionEndDelay) {}

  void onNewUniStream(
      proxygen::WebTransport::StreamReadHandle* readHandle) noexcept override {
    if (!withheld_) {
      withheld_ = readHandle;
      return;
    }
    session_.onNewUniStream(readHandle);
  }
  void onNewBidiStream(
      proxygen::WebTransport::BidiStreamHandle bidiHandle) noexcept override {
    session_.onNewBidiStream(bidiHandle);
  }
  void onDatagrams(
      std::vector<std::unique_ptr<folly::IOBuf>> datagrams) noexcept override {
    session_.onDatagrams(std::move(datagrams));
  }
  void onSessionEnd(folly::Optional<uint32_t> error) noexcept override {
    evb_.timer().scheduleTimeoutFn(
        [weakSession = session_.weak_from_this(), error] {
          if (auto session = weakSession.lock()) {
            session->onSessionEnd(error);
          }
        },
        sessionEndDelay_);
  }
  void onSessionDrain() noexcept override {
    session_.onSessionDrain();
  }

  proxygen::WebTransport::StreamReadHandle* withheld() const {
    return withheld_;
  }

 private:
  MoQSession& session_;
  folly::EventBase& evb_;
  std::chrono::milliseconds sessionEndDelay_;
  proxygen::WebTransport::StreamReadHandle* withheld_{nullptr};
};

CO_TEST_P_X(MoQUniControlTest, StoppedServerControlStreamFailsSetupAtOnce) {
  WithholdFirstUniStreamHandler clientHandler(*clientSession_, eventBase_);
  serverWt_->setPeerHandler(&clientHandler);
  auto peerHandlerGuard =
      folly::makeGuard([this] { serverWt_->setPeerHandler(nullptr); });
  clientSession_->start();
  serverSession_->start();
  serverSession_->sendSetup(moxygen::Setup{});
  co_await rescheduleN(1);
  CO_ASSERT_NE(clientHandler.withheld(), nullptr);
  // as an H3 session does with a peer stream it rejects
  clientHandler.withheld()->stopSending(/*error=*/0);

  const auto start = std::chrono::steady_clock::now();
  auto setup = co_await folly::coro::co_awaitTry(
      clientSession_->setup(getClientSetup(initialMaxRequestID_)));
  EXPECT_TRUE(setup.hasException<folly::OperationCancelled>());
  EXPECT_LT(std::chrono::steady_clock::now() - start, std::chrono::seconds(1));
  CO_ASSERT_TRUE(serverSession_->getCloseResult().has_value());
  EXPECT_EQ(
      serverSession_->getCloseResult()->error,
      SessionCloseErrorCode::PROTOCOL_VIOLATION);
}

// The server has the client's SETUP, so it considers setup complete, but the
// client never got the server's SETUP.
CO_TEST_P_X(MoQUniControlTest, ServerControlStreamStoppedAfterClientSetup) {
  WithholdFirstUniStreamHandler clientHandler(*clientSession_, eventBase_);
  serverWt_->setPeerHandler(&clientHandler);
  auto peerHandlerGuard =
      folly::makeGuard([this] { serverWt_->setPeerHandler(nullptr); });
  clientSession_->start();
  serverSession_->start();
  serverSession_->sendSetup(moxygen::Setup{});

  const auto start = std::chrono::steady_clock::now();
  folly::coro::Baton clientSetupDone;
  folly::Try<moxygen::Setup> clientSetupResult;
  co_withExecutor(
      MoQExecutor_.get(),
      clientSession_->setup(getClientSetup(initialMaxRequestID_)))
      .start([&](folly::Try<moxygen::Setup>&& result) {
        clientSetupResult = std::move(result);
        clientSetupDone.post();
      });
  co_await serverSession_->awaitPeerSetup();
  CO_ASSERT_NE(clientHandler.withheld(), nullptr);
  clientHandler.withheld()->stopSending(/*error=*/0);

  co_await clientSetupDone;
  EXPECT_TRUE(clientSetupResult.hasException<folly::OperationCancelled>());
  EXPECT_LT(std::chrono::steady_clock::now() - start, std::chrono::seconds(1));
  CO_ASSERT_TRUE(serverSession_->getCloseResult().has_value());
  EXPECT_EQ(
      serverSession_->getCloseResult()->error,
      SessionCloseErrorCode::PROTOCOL_VIOLATION);
}

// A server that rejects or drains a session mid-setup resets its streams
// before its CLOSE_WEBTRANSPORT_SESSION arrives; the client keeps its reason.
CO_TEST_P_X(MoQUniControlTest, ServerCloseDuringSetupKeepsItsReason) {
  WithholdFirstUniStreamHandler clientHandler(
      *clientSession_, eventBase_, std::chrono::milliseconds(20));
  serverWt_->setPeerHandler(&clientHandler);
  auto peerHandlerGuard =
      folly::makeGuard([this] { serverWt_->setPeerHandler(nullptr); });
  clientSession_->start();
  serverSession_->start();
  serverSession_->sendSetup(moxygen::Setup{});

  folly::coro::Baton clientSetupDone;
  folly::Try<moxygen::Setup> clientSetupResult;
  co_withExecutor(
      MoQExecutor_.get(),
      clientSession_->setup(getClientSetup(initialMaxRequestID_)))
      .start([&](folly::Try<moxygen::Setup>&& result) {
        clientSetupResult = std::move(result);
        clientSetupDone.post();
      });
  co_await serverSession_->awaitPeerSetup();
  serverSession_->close(SessionCloseErrorCode::UNAUTHORIZED);

  co_await clientSetupDone;
  EXPECT_TRUE(clientSetupResult.hasException());
  CO_ASSERT_TRUE(clientSession_->getCloseResult().has_value());
  EXPECT_EQ(
      clientSession_->getCloseResult()->error, SessionCloseErrorCode::NO_ERROR);
  EXPECT_EQ(
      clientSession_->getCloseResult()->wtError,
      folly::to_underlying(SessionCloseErrorCode::UNAUTHORIZED));
}

// The client's wait for the server's close grows with the RTT, so that a slow
// close still keeps the server's reason.
CO_TEST_P_X(
    MoQUniControlTest,
    ServerCloseDuringSetupOnHighRttPathKeepsItsReason) {
  quic::TransportInfo transportInfo;
  transportInfo.srtt = std::chrono::milliseconds(300);
  clientWt_->setTransportInfo(transportInfo);
  WithholdFirstUniStreamHandler clientHandler(
      *clientSession_, eventBase_, std::chrono::milliseconds(500));
  serverWt_->setPeerHandler(&clientHandler);
  auto peerHandlerGuard =
      folly::makeGuard([this] { serverWt_->setPeerHandler(nullptr); });
  clientSession_->start();
  serverSession_->start();
  serverSession_->sendSetup(moxygen::Setup{});

  folly::coro::Baton clientSetupDone;
  folly::Try<moxygen::Setup> clientSetupResult;
  co_withExecutor(
      MoQExecutor_.get(),
      clientSession_->setup(getClientSetup(initialMaxRequestID_)))
      .start([&](folly::Try<moxygen::Setup>&& result) {
        clientSetupResult = std::move(result);
        clientSetupDone.post();
      });
  co_await serverSession_->awaitPeerSetup();
  serverSession_->close(SessionCloseErrorCode::UNAUTHORIZED);

  co_await clientSetupDone;
  EXPECT_TRUE(clientSetupResult.hasException());
  CO_ASSERT_TRUE(clientSession_->getCloseResult().has_value());
  EXPECT_EQ(
      clientSession_->getCloseResult()->error, SessionCloseErrorCode::NO_ERROR);
  EXPECT_EQ(
      clientSession_->getCloseResult()->wtError,
      folly::to_underlying(SessionCloseErrorCode::UNAUTHORIZED));
}

CO_TEST_P_X(
    MoQUniControlTest,
    ServerControlStreamResetAfterSetupClosesSession) {
  co_await setupMoQSession();
  // the server's control stream, reset as the client sees it
  serverWt_->writeHandles.at(3)->deliverPeerReset(/*err=*/0);

  const auto start = std::chrono::steady_clock::now();
  while (!clientSession_->isClosed() &&
         std::chrono::steady_clock::now() - start < std::chrono::seconds(1)) {
    co_await folly::coro::sleep(std::chrono::milliseconds(10));
  }
  CO_ASSERT_TRUE(clientSession_->getCloseResult().has_value());
  EXPECT_EQ(
      clientSession_->getCloseResult()->error,
      SessionCloseErrorCode::PROTOCOL_VIOLATION);
}

CO_TEST_P_X(MoQUniControlTest, ResetServerControlStreamFailsSetupAtOnce) {
  NullWebTransportHandler nullHandler;
  clientWt_->setPeerHandler(&nullHandler);
  auto peerHandlerGuard =
      folly::makeGuard([this] { clientWt_->setPeerHandler(nullptr); });
  clientSession_->start();

  // all of SETUP but its last byte, then a reset
  auto* wh = CHECK_NOTNULL(serverWt_->createUniStream().value_or(nullptr));
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  writeServerSetup(writeBuf, moxygen::Setup{}, getServerSelectedVersion());
  writeBuf.trimEnd(1);
  wh->writeStreamData(writeBuf.move(), /*fin=*/false, nullptr);
  co_await rescheduleN(2);
  wh->resetStream(/*error=*/0);

  const auto start = std::chrono::steady_clock::now();
  auto setup = co_await folly::coro::co_awaitTry(
      clientSession_->setup(getClientSetup(initialMaxRequestID_)));
  EXPECT_TRUE(setup.hasException<folly::OperationCancelled>());
  EXPECT_LT(std::chrono::steady_clock::now() - start, std::chrono::seconds(1));
  CO_ASSERT_TRUE(clientSession_->getCloseResult().has_value());
  EXPECT_EQ(
      clientSession_->getCloseResult()->error,
      SessionCloseErrorCode::PROTOCOL_VIOLATION);
}

CO_TEST_P_X(MoQUniControlTest, ClosedServerSessionIsNotStarted) {
  serverSession_->close(SessionCloseErrorCode::NO_ERROR);

  auto server = std::make_shared<SetupTimeoutServer>();
  auto stats = std::make_shared<testing::StrictMock<MockMoQServerStats>>();
  server->setServerStatsCallback(stats);
  EXPECT_CALL(*stats, onSessionBegin()).Times(0);
  EXPECT_CALL(*stats, onSessionEnd()).Times(0);
  co_await server->handleClientSession(serverSession_);

  EXPECT_EQ(server->newSessions, 0);
  EXPECT_EQ(server->terminatedSessions, 0);
  EXPECT_TRUE(serverWt_->writeHandles.empty());
}

CO_TEST_P_X(MoQUniControlTest, SessionClosedByApplicationIsTerminated) {
  auto server = std::make_shared<SetupTimeoutServer>();
  server->closeOnNewSession = true;
  auto stats = std::make_shared<testing::StrictMock<MockMoQServerStats>>();
  server->setServerStatsCallback(stats);
  testing::InSequence sequence;
  EXPECT_CALL(*stats, onSessionBegin());
  EXPECT_CALL(*stats, onSessionEnd());
  co_await server->handleClientSession(serverSession_);

  EXPECT_EQ(server->newSessions, 1);
  EXPECT_EQ(server->terminatedSessions, 1);
  EXPECT_TRUE(serverWt_->writeHandles.empty());
}

CO_TEST_P_X(MoQUniControlTest, UniControlSetupStreamFinBeforeSetup) {
  // A peer that packs SETUP and the FIN into one write finishes its control
  // stream before the session can hand it to the control read loop. The
  // transport destroys a peer uni stream's read handle the moment the FIN is
  // delivered, so the session must not read from that handle again.
  NullWebTransportHandler nullHandler;
  clientWt_->setPeerHandler(&nullHandler);
  // clientWt_ outlives nullHandler and calls back into it on session end.
  auto peerHandlerGuard =
      folly::makeGuard([this] { clientWt_->setPeerHandler(nullptr); });
  clientSession_->setPublishHandler(clientPublisher);
  clientSession_->setSubscribeHandler(clientSubscriber);
  clientSession_->start();

  auto* wh = CHECK_NOTNULL(serverWt_->createUniStream().value_or(nullptr));
  const auto streamId = wh->getID();
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  moxygen::Setup serverSetup;
  serverSetup.params.insertParam(
      SetupParameter{
          folly::to_underlying(SetupKey::MAX_REQUEST_ID),
          initialMaxRequestID_});
  writeServerSetup(writeBuf, serverSetup, kVersionDraft18);
  wh->writeStreamData(writeBuf.move(), /*fin=*/true, nullptr);

  // Returning at all means the FIN-complete SETUP was parsed.
  co_await clientSession_->setup(getClientSetup(initialMaxRequestID_));

  const auto* peerHandle = serverWt_->writeHandles.at(streamId).get();
  EXPECT_EQ(peerHandle->readCount_, 1);
  EXPECT_EQ(peerHandle->stopSendingCount_, 0);
  EXPECT_FALSE(clientWt_->isSessionClosed());
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(MoQUniControlTest, UniControlDataStreamFinBeforeSetup) {
  // Same shape as UniControlDataStreamBeforeSetup, except the peer FINs the
  // data stream in the same write. Its read handle is gone by the time the
  // stream is replayed, so the object has to be delivered from the buffered
  // bytes alone, with no further read.
  clientSession_->setPublishHandler(clientPublisher);
  clientSession_->setSubscribeHandler(clientSubscriber);
  serverSession_->setPublishHandler(serverPublisher);
  serverSession_->setSubscribeHandler(serverSubscriber);

  clientSession_->start();
  serverSession_->start();

  moxygen::Setup serverSetup;
  serverSetup.params.insertParam(
      SetupParameter{
          folly::to_underlying(SetupKey::MAX_REQUEST_ID),
          initialMaxRequestID_});
  serverSetup.params.insertParam(
      SetupParameter{
          folly::to_underlying(SetupKey::MAX_AUTH_TOKEN_CACHE_SIZE), 16});
  serverSession_->sendSetup(std::move(serverSetup));

  auto dataWh = CHECK_NOTNULL(serverWt_->createUniStream().value_or(nullptr));
  const auto dataStreamId = dataWh->getID();
  folly::IOBufQueue dataBuf{folly::IOBufQueue::cacheChainLength()};
  MoQFrameWriter writer(kVersionDraft18);
  TrackAlias trackAlias(0);
  ObjectHeader objHeader(0, 0, 0, 0, ObjectStatus::NORMAL);
  objHeader.length = 5;
  writer.writeSubgroupHeader(
      dataBuf, trackAlias, objHeader, SubgroupOptions{.hasExtensions = true});
  writer.writeStreamObject(
      dataBuf,
      getSubgroupStreamType(
          kVersionDraft18, SubgroupIDFormat::Present, true, false),
      objHeader,
      makeBuf(5));
  dataWh->writeStreamData(dataBuf.move(), /*fin=*/true, nullptr);

  clientSession_->setServerMaxTokenCacheSizeGuess(1024);
  auto peerSetup =
      co_await clientSession_->setup(getClientSetup(initialMaxRequestID_));

  co_await folly::coro::co_reschedule_on_current_executor;

  expectSubscribe([](auto sub, auto /*pub*/) -> TaskSubscribeResult {
    co_return makeSubscribeOkResult(sub, AbsoluteLocation{0, 0});
  });

  auto sgConsumer =
      std::make_shared<testing::StrictMock<MockSubgroupConsumer>>();
  folly::coro::Baton baton;
  EXPECT_CALL(*subscribeCallback_, beginSubgroup(0, 0, _, _))
      .WillOnce(testing::Return(sgConsumer));
  // The FIN rode in with the object, so it surfaces as finSubgroup on the
  // object call itself -- that is the one terminal callback the MoQConsumers
  // contract allows, so neither of the other two may also fire.
  EXPECT_CALL(*sgConsumer, object(0, HasChainDataLengthOf(5), _, true))
      .WillOnce([&](auto, auto, const auto&, auto) {
        baton.post();
        return folly::unit;
      });
  EXPECT_CALL(*sgConsumer, endOfSubgroup()).Times(0);
  EXPECT_CALL(*sgConsumer, reset(_)).Times(0);

  auto subscribeRequest = getSubscribe(kTestTrackName);
  auto res =
      co_await clientSession_->subscribe(subscribeRequest, subscribeCallback_);
  EXPECT_TRUE(res.hasValue());

  co_await baton;

  const auto* peerHandle = serverWt_->writeHandles.at(dataStreamId).get();
  EXPECT_EQ(peerHandle->readCount_, 1);
  EXPECT_EQ(peerHandle->stopSendingCount_, 0);

  res.value()->unsubscribe();
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(MoQUniControlTest, UniControlDuplicateSetupStream) {
  co_await setupMoQSession();

  // Now open a second uni stream with SERVER_SETUP frame type - should be
  // rejected as duplicate
  auto wh = CHECK_NOTNULL(serverWt_->createUniStream().value_or(nullptr));
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  moxygen::Setup dupSetup;
  writeServerSetup(writeBuf, dupSetup, kVersionDraft18);
  wh->writeStreamData(writeBuf.move(), false, nullptr);

  for (int i = 0; i < 50 && !clientWt_->isSessionClosed(); ++i) {
    co_await folly::coro::co_reschedule_on_current_executor;
  }
  // The client should have closed the session due to duplicate control stream
  EXPECT_TRUE(clientWt_->isSessionClosed());
}

CO_TEST_P_X(MoQUniControlTest, BidiSetupRejectedInUniControlMode) {
  co_await setupMoQSession();

  auto bidiResult = clientWt_->createBidiStream();
  EXPECT_TRUE(bidiResult.hasValue());
  if (!bidiResult.hasValue()) {
    co_return;
  }
  auto writeHandle = bidiResult->writeHandle;

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  moxygen::Setup setup;
  writeClientSetup(writeBuf, setup, kVersionDraft18);
  writeHandle->writeStreamData(writeBuf.move(), false, nullptr);

  for (int i = 0; i < 50 && !serverWt_->isSessionClosed(); ++i) {
    co_await folly::coro::co_reschedule_on_current_executor;
  }
  EXPECT_TRUE(serverWt_->isSessionClosed());
}

CO_TEST_P_X(MoQUniControlTest, BidiRequestBeforeClientSetupWaitsForSetup) {
  // A SUBSCRIBE that arrives before CLIENT_SETUP waits for it. Servers install
  // their handlers while processing CLIENT_SETUP.
  // The client side is raw frames and reads none of the server's streams.
  NullWebTransportHandler nullHandler;
  serverWt_->setPeerHandler(&nullHandler);
  // serverWt_ outlives nullHandler and calls back into it on session end.
  auto peerHandlerGuard =
      folly::makeGuard([this] { serverWt_->setPeerHandler(nullptr); });
  serverSession_->start();
  serverSession_->sendSetup(moxygen::Setup{});

  MoQFrameWriter writer(kVersionDraft18);
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  auto bidi = clientWt_->createBidiStream();
  EXPECT_TRUE(bidi.hasValue());
  if (!bidi.hasValue()) {
    co_return;
  }
  EXPECT_TRUE(
      writer.writeSubscribeRequest(writeBuf, getSubscribe(kTestTrackName))
          .hasValue());
  bidi->writeHandle->writeStreamData(writeBuf.move(), false, nullptr);
  for (int i = 0; i < 10; ++i) {
    co_await folly::coro::co_reschedule_on_current_executor;
  }

  // Stands in for the server's validateAuthority during SETUP.
  serverSession_->setPublishHandler(serverPublisher);
  auto [subscribedPromise, subscribed] =
      folly::coro::makePromiseContract<void>();
  EXPECT_CALL(*serverPublisher, subscribe(_, _))
      .WillOnce([&](auto sub, auto /*pub*/) -> TaskSubscribeResult {
        subscribedPromise.setValue();
        co_return makeSubscribeOkResult(sub, AbsoluteLocation{0, 0});
      });

  auto* controlWh =
      CHECK_NOTNULL(clientWt_->createUniStream().value_or(nullptr));
  writeClientSetup(
      writeBuf, getClientSetup(initialMaxRequestID_), kVersionDraft18);
  controlWh->writeStreamData(writeBuf.move(), false, nullptr);
  // Time out if the publisher never sees the request.
  auto reached = co_await folly::coro::co_awaitTry(
      folly::coro::timeout(std::move(subscribed), std::chrono::seconds(1)));
  EXPECT_FALSE(reached.hasException());

  serverSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(MoQUniControlTest, NegotiatesParameterBeforeBufferedRequest) {
  static constexpr uint64_t kTestSetupOption = 0x4d;
  constexpr uint64_t kTestParameter = 0x4f;
  const std::string kTestValue = "route";

  auto extensions = std::make_shared<MessageParameterExtensions>();
  extensions->emplace(
      kTestParameter,
      MessageParameterExtension{
          .encoding = ParameterValueEncoding::LengthPrefixed,
          .allowedFrames = {FrameType::SUBSCRIBE}});
  class RouteExtension : public MoQExtension {
   public:
    explicit RouteExtension(MessageParameterExtensions extensions)
        : extensions_(std::move(extensions)) {}

    folly::Expected<MessageParameterExtensions, SessionCloseErrorCode>
    negotiate(
        uint64_t /*version*/,
        const SetupParameters& local,
        const SetupParameters& peer) const override {
      auto hasOption = [](const auto& params) {
        return getFirstStringParam(params, kTestSetupOption) == "route";
      };
      if (!hasOption(local) || !hasOption(peer)) {
        return MessageParameterExtensions{};
      }
      return extensions_;
    }

   private:
    MessageParameterExtensions extensions_;
  };
  serverSession_->addExtension(std::make_shared<RouteExtension>(*extensions));

  NullWebTransportHandler nullHandler;
  serverWt_->setPeerHandler(&nullHandler);
  auto peerHandlerGuard =
      folly::makeGuard([this] { serverWt_->setPeerHandler(nullptr); });
  serverSession_->setPublishHandler(serverPublisher);
  serverSession_->start();
  moxygen::Setup serverSetup;
  serverSetup.params.insertParam(Parameter(kTestSetupOption, kTestValue));
  serverSession_->sendSetup(std::move(serverSetup));

  auto [subscribedPromise, subscribed] =
      folly::coro::makePromiseContract<void>();
  bool sawSubscribe = false;
  EXPECT_CALL(*serverPublisher, subscribe(_, _))
      .WillOnce([&](auto sub, auto /*pub*/) -> TaskSubscribeResult {
        EXPECT_EQ(sub.params.size(), 1);
        EXPECT_EQ(sub.params.at(0).key, kTestParameter);
        EXPECT_EQ(sub.params.at(0).asString, kTestValue);
        sawSubscribe = true;
        subscribedPromise.setValue();
        co_return makeSubscribeOkResult(sub, AbsoluteLocation{0, 0});
      });

  MoQFrameWriter writer(getServerSelectedVersion());
  writer.setMessageParameterExtensions(extensions);
  auto request = getSubscribe(kTestTrackName);
  request.params.insertParam(Parameter(kTestParameter, kTestValue));
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  CO_ASSERT_TRUE(writer.writeSubscribeRequest(writeBuf, request).hasValue());
  auto bidi = clientWt_->createBidiStream();
  CO_ASSERT_TRUE(bidi.hasValue());
  bidi->writeHandle->writeStreamData(writeBuf.move(), false, nullptr);
  for (int i = 0; i < 10; ++i) {
    co_await folly::coro::co_reschedule_on_current_executor;
  }
  EXPECT_FALSE(sawSubscribe);

  moxygen::Setup clientSetup = getClientSetup(initialMaxRequestID_);
  clientSetup.params.insertParam(Parameter(kTestSetupOption, kTestValue));
  auto* controlWh =
      CHECK_NOTNULL(clientWt_->createUniStream().value_or(nullptr));
  CO_ASSERT_TRUE(
      writeClientSetup(writeBuf, clientSetup, getServerSelectedVersion())
          .hasValue());
  controlWh->writeStreamData(writeBuf.move(), false, nullptr);
  auto reached = co_await folly::coro::co_awaitTry(
      folly::coro::timeout(std::move(subscribed), std::chrono::seconds(1)));
  EXPECT_FALSE(reached.hasException());

  serverSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// === Extension tests ===

namespace {

constexpr uint64_t kTestSetupOption = 0x4e;
// Odd, so it is length-prefixed on draft 16 as well.
constexpr uint64_t kTestParameter = 0x4f;
constexpr uint64_t kOtherTestParameter = 0x51;

// Sends `option` in SETUP and enables `param` on SUBSCRIBE when both peers
// sent it. A peer that sends `option` twice is rejected.
class TestExtension : public MoQExtension {
 public:
  TestExtension(uint64_t option, uint64_t param, uint64_t value = 1)
      : option_(option), param_(param), value_(value) {}

  std::vector<SetupParameter> getSetupOptions(
      uint64_t /*version*/) const override {
    return {SetupParameter(option_, value_)};
  }

  folly::Expected<MessageParameterExtensions, SessionCloseErrorCode> negotiate(
      uint64_t /*version*/,
      const SetupParameters& local,
      const SetupParameters& peer) const override {
    auto peerCount =
        std::count_if(peer.begin(), peer.end(), [this](const auto& p) {
          return p.key == option_;
        });
    if (peerCount > 1) {
      return folly::makeUnexpected(
          SessionCloseErrorCode::KEY_VALUE_FORMATTING_ERROR);
    }
    if (!local.hasParam(option_) || peerCount == 0) {
      return MessageParameterExtensions{};
    }
    MessageParameterExtensions extensions;
    extensions.emplace(
        param_,
        MessageParameterExtension{
            .encoding = ParameterValueEncoding::LengthPrefixed,
            .allowedFrames = {FrameType::SUBSCRIBE}});
    return extensions;
  }

 private:
  uint64_t option_;
  uint64_t param_;
  uint64_t value_;
};

class ImplementationExtension : public MoQExtension {
 public:
  std::vector<SetupParameter> getSetupOptions(
      uint64_t /*version*/) const override {
    return {SetupParameter(
        folly::to_underlying(SetupKey::MOQT_IMPLEMENTATION),
        std::string("test-impl"))};
  }
};

// Sends kTestSetupOption twice, which TestExtension rejects.
class RepeatedOptionExtension : public MoQExtension {
 public:
  std::vector<SetupParameter> getSetupOptions(
      uint64_t /*version*/) const override {
    return {
        SetupParameter(kTestSetupOption, uint64_t{1}),
        SetupParameter(kTestSetupOption, uint64_t{2})};
  }
};

// Registers a key moxygen already defines.
class BuiltInKeyExtension : public MoQExtension {
 public:
  folly::Expected<MessageParameterExtensions, SessionCloseErrorCode> negotiate(
      uint64_t /*version*/,
      const SetupParameters& /*local*/,
      const SetupParameters& /*peer*/) const override {
    MessageParameterExtensions extensions;
    extensions.emplace(
        folly::to_underlying(TrackRequestParamKey::AUTHORIZATION_TOKEN),
        MessageParameterExtension{
            .encoding = ParameterValueEncoding::LengthPrefixed,
            .allowedFrames = {FrameType::SUBSCRIBE}});
    return extensions;
  }
};

} // namespace

using MoQExtensionTest = MoQSessionTest;

INSTANTIATE_TEST_SUITE_P(
    MoQExtensionTest,
    MoQExtensionTest,
    testing::ValuesIn(getSupportedVersionParams()),
    versionParamsName);

CO_TEST_P_X(MoQExtensionTest, NegotiatedParameterReachesPeer) {
  clientSession_->addExtension(
      std::make_shared<TestExtension>(kTestSetupOption, kTestParameter));
  serverSession_->addExtension(
      std::make_shared<TestExtension>(kTestSetupOption, kTestParameter));
  co_await setupMoQSession();

  for (auto* session : {clientSession_.get(), serverSession_.get()}) {
    CO_ASSERT_TRUE(session->getLocalSetupParams().has_value());
    CO_ASSERT_TRUE(session->getPeerSetupParams().has_value());
    EXPECT_TRUE(session->getLocalSetupParams()->hasParam(kTestSetupOption));
    EXPECT_TRUE(session->getPeerSetupParams()->hasParam(kTestSetupOption));
    EXPECT_EQ(
        session->getMessageParameterExtensions().count(kTestParameter), 1);
  }

  expectSubscribe([](auto sub, auto /*pub*/) -> TaskSubscribeResult {
    const auto* param = sub.params.getFirstParam(kTestParameter);
    EXPECT_NE(param, nullptr);
    if (param) {
      EXPECT_EQ(param->asString, "route");
    }
    co_return makeSubscribeOkResult(sub, AbsoluteLocation{0, 0});
  });
  auto subscribeRequest = getSubscribe(kTestTrackName);
  subscribeRequest.params.insertParam(
      Parameter(kTestParameter, std::string("route")));
  auto res =
      co_await clientSession_->subscribe(subscribeRequest, subscribeCallback_);
  CO_ASSERT_TRUE(res.hasValue());
  res.value()->unsubscribe();
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(MoQExtensionTest, NotNegotiatedWithoutPeerOption) {
  serverSession_->addExtension(
      std::make_shared<TestExtension>(kTestSetupOption, kTestParameter));
  co_await setupMoQSession();

  EXPECT_TRUE(clientSession_->getMessageParameterExtensions().empty());
  EXPECT_TRUE(serverSession_->getMessageParameterExtensions().empty());
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(MoQExtensionTest, ExtensionsCompose) {
  constexpr uint64_t kOtherSetupOption = 0x50;
  for (auto* session : {clientSession_.get(), serverSession_.get()}) {
    session->addExtension(
        std::make_shared<TestExtension>(kTestSetupOption, kTestParameter));
    session->addExtension(
        std::make_shared<TestExtension>(
            kOtherSetupOption, kOtherTestParameter));
  }
  co_await setupMoQSession();

  for (auto* session : {clientSession_.get(), serverSession_.get()}) {
    const auto& negotiated = session->getMessageParameterExtensions();
    EXPECT_EQ(negotiated.size(), 2);
    EXPECT_EQ(negotiated.count(kTestParameter), 1);
    EXPECT_EQ(negotiated.count(kOtherTestParameter), 1);
  }
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(MoQExtensionTest, SetupOptionReplacesBuiltIn) {
  clientSession_->addExtension(std::make_shared<ImplementationExtension>());
  co_await setupMoQSession();

  const auto& peerParams = serverSession_->getPeerSetupParams();
  CO_ASSERT_TRUE(peerParams.has_value());
  auto count =
      std::count_if(peerParams->begin(), peerParams->end(), [](const auto& p) {
        return p.key == folly::to_underlying(SetupKey::MOQT_IMPLEMENTATION);
      });
  EXPECT_EQ(count, 1);
  EXPECT_EQ(
      getFirstStringParam(
          *peerParams, folly::to_underlying(SetupKey::MOQT_IMPLEMENTATION)),
      "test-impl");
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(MoQExtensionTest, RejectedSetupClosesSession) {
  serverSession_->addExtension(
      std::make_shared<TestExtension>(kTestSetupOption, kTestParameter));
  // The client sends the option twice, which TestExtension rejects.
  auto clientSetup = getClientSetup(initialMaxRequestID_);
  clientSetup.params.insertParam(SetupParameter(kTestSetupOption, uint64_t{1}));
  clientSetup.params.insertParam(SetupParameter(kTestSetupOption, uint64_t{2}));

  clientSession_->start();
  serverSession_->setPublishHandler(serverPublisher);
  serverSession_->start();
  if (useUniControlStreams(getServerSelectedVersion())) {
    serverSession_->sendSetup(moxygen::Setup{});
  }
  auto res = co_await folly::coro::co_awaitTry(
      folly::coro::timeout(
          clientSession_->setup(std::move(clientSetup)),
          std::chrono::seconds(1)));
  EXPECT_TRUE(res.hasException());

  CO_ASSERT_TRUE(serverSession_->getCloseResult().has_value());
  EXPECT_EQ(
      serverSession_->getCloseResult()->error,
      SessionCloseErrorCode::KEY_VALUE_FORMATTING_ERROR);
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(MoQExtensionTest, ClientRejectsServerSetup) {
  clientSession_->addExtension(
      std::make_shared<TestExtension>(kTestSetupOption, kTestParameter));
  serverSession_->addExtension(std::make_shared<RepeatedOptionExtension>());

  clientSession_->start();
  serverSession_->setPublishHandler(serverPublisher);
  serverSession_->start();
  if (useUniControlStreams(getServerSelectedVersion())) {
    serverSession_->sendSetup(moxygen::Setup{});
  }
  auto res = co_await folly::coro::co_awaitTry(
      folly::coro::timeout(
          clientSession_->setup(getClientSetup(initialMaxRequestID_)),
          std::chrono::seconds(1)));
  EXPECT_TRUE(res.hasException());

  const auto& peerParams = clientSession_->getPeerSetupParams();
  CO_ASSERT_TRUE(peerParams.has_value());
  EXPECT_EQ(
      std::count_if(
          peerParams->begin(),
          peerParams->end(),
          [](const auto& p) { return p.key == kTestSetupOption; }),
      2);
  CO_ASSERT_TRUE(clientSession_->getCloseResult().has_value());
  EXPECT_EQ(
      clientSession_->getCloseResult()->error,
      SessionCloseErrorCode::KEY_VALUE_FORMATTING_ERROR);
  serverSession_->close(SessionCloseErrorCode::NO_ERROR);
}

TEST_P(MoQExtensionTest, DuplicateSetupOptionIsFatal) {
  // The fixture's EventBase can't run in a forked child.
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  clientSession_->addExtension(std::make_shared<ImplementationExtension>());
  clientSession_->addExtension(std::make_shared<ImplementationExtension>());
  EXPECT_DEBUG_DEATH(
      folly::coro::blockingWait(setupMoQSession(), getExecutor()),
      "SETUP option supplied by two extensions");
}

TEST_P(MoQExtensionTest, BuiltInKeyRegistrationIsFatal) {
  // The fixture's EventBase can't run in a forked child.
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  clientSession_->addExtension(std::make_shared<BuiltInKeyExtension>());
  EXPECT_DEBUG_DEATH(
      folly::coro::blockingWait(setupMoQSession(), getExecutor()),
      "Message parameter key already in use");
}

TEST_P(MoQExtensionTest, DuplicateRegistrationIsFatal) {
  // The fixture's EventBase can't run in a forked child.
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  constexpr uint64_t kOtherSetupOption = 0x50;
  for (auto* session : {clientSession_.get(), serverSession_.get()}) {
    session->addExtension(
        std::make_shared<TestExtension>(kTestSetupOption, kTestParameter));
    session->addExtension(
        std::make_shared<TestExtension>(kOtherSetupOption, kTestParameter));
  }
  EXPECT_DEBUG_DEATH(
      folly::coro::blockingWait(setupMoQSession(), getExecutor()),
      "Message parameter key already in use");
}

CO_TEST_P_X(MoQUniControlTest, BidiRequestStreamFinWithFirstFrame) {
  // A peer that packs its request frame and the FIN into one write leaves
  // nothing more to read. bidiStreamDemuxer hands the FIN to controlReadLoop
  // as part of initialData, and per WebTransport.h the read handle is invalid
  // from that point on, so the session must not read it again.
  co_await setupMoQSession();
  serverSession_->setPublishHandler(nullptr);

  auto bidiResult = clientWt_->createBidiStream();
  EXPECT_TRUE(bidiResult.hasValue());
  if (!bidiResult.hasValue()) {
    co_return;
  }
  const auto streamId = bidiResult->writeHandle->getID();

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  MoQFrameWriter writer(kVersionDraft18);
  EXPECT_TRUE(
      writer.writeSubscribeTracks(writeBuf, getSubscribeTracks()).hasValue());
  bidiResult->writeHandle->writeStreamData(
      writeBuf.move(), /*fin=*/true, nullptr);

  // The buffered bytes still have to be parsed and answered, so a fix that
  // simply dropped initialData would not pass. Waiting on the answer rather
  // than on a fixed number of turns keeps the assertions below meaningful.
  for (int i = 0;
       i < 50 && clientWt_->readHandles.at(streamId)->dataWritten_ == 0;
       ++i) {
    co_await folly::coro::co_reschedule_on_current_executor;
  }
  EXPECT_GT(clientWt_->readHandles.at(streamId)->dataWritten_, 0u);
  // The answer is written before the read loop re-arms, so keep draining: a
  // spurious post-FIN read has to have landed by the time we sample it.
  co_await rescheduleN(10);

  const auto* peerHandle = clientWt_->writeHandles.at(streamId).get();
  EXPECT_EQ(peerHandle->readCount_, 1);
  EXPECT_EQ(peerHandle->stopSendingCount_, 0);
  EXPECT_FALSE(serverWt_->isSessionClosed());
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(MoQUniControlTest, MaxBufferedPreSetupUniStreams) {
  clientSession_->setPublishHandler(clientPublisher);
  clientSession_->setSubscribeHandler(clientSubscriber);
  serverSession_->setPublishHandler(serverPublisher);
  serverSession_->setSubscribeHandler(serverSubscriber);

  clientSession_->start();
  serverSession_->start();

  // Server proactively sends SERVER_SETUP
  moxygen::Setup serverSetup;
  serverSetup.params.insertParam(
      SetupParameter{
          folly::to_underlying(SetupKey::MAX_REQUEST_ID),
          initialMaxRequestID_});
  serverSetup.params.insertParam(
      SetupParameter{
          folly::to_underlying(SetupKey::MAX_AUTH_TOKEN_CACHE_SIZE), 16});
  serverSession_->sendSetup(std::move(serverSetup));

  // Before client completes setup, open 101 data uni streams from server.
  // Each writes a non-SETUP frame type byte so handlePreSetupUniStream
  // buffers them.
  static constexpr uint8_t kSubgroupHeaderByte =
      folly::to_underlying(StreamType::SUBGROUP_HEADER_SG_ZERO);
  for (int i = 0; i <= 100; i++) {
    auto wh = CHECK_NOTNULL(serverWt_->createUniStream().value_or(nullptr));
    auto buf = folly::IOBuf::create(1);
    buf->append(1);
    buf->writableData()[0] = kSubgroupHeaderByte;
    wh->writeStreamData(std::move(buf), false, nullptr);
  }

  for (int i = 0; i < 50 && !clientWt_->isSessionClosed(); ++i) {
    co_await folly::coro::co_reschedule_on_current_executor;
  }
  EXPECT_TRUE(clientWt_->isSessionClosed());
}

// New tests for MoQClientBase guarding WT callbacks after session reset
class DummyMoQClientBase : public MoQClientBase {
 public:
  using MoQClientBase::MoQClientBase;

  void test_onNewBidiStream(proxygen::WebTransport::BidiStreamHandle bidi) {
    if (moqSession_) {
      moqSession_->onNewBidiStream(std::move(bidi));
    }
  }
  void test_onNewUniStream(proxygen::WebTransport::StreamReadHandle* handle) {
    if (moqSession_) {
      moqSession_->onNewUniStream(handle);
    }
  }
  void test_onDatagram(std::unique_ptr<folly::IOBuf> datagram) {
    if (moqSession_) {
      moqSession_->onDatagram(std::move(datagram));
    }
  }
  void test_goaway(const Goaway& goaway) {
    MoQClientBase::goaway(goaway);
  }
  void test_completeSetup(
      folly::MaybeManagedPtr<proxygen::WebTransport> wt,
      std::optional<std::string> negotiatedProtocol) {
    negotiatedProtocol_ = std::move(negotiatedProtocol);
    completeSetupMoQSession(
        std::move(wt),
        std::nullopt,
        /*publishHandler=*/nullptr,
        /*subscribeHandler=*/nullptr);
  }

  std::shared_ptr<proxygen::WebTransport> ownedWt_;
  int connectQuicCalls{0};

 protected:
  folly::coro::movable_task<std::shared_ptr<quic::QuicClientTransport>>
  connectQuic(
      std::chrono::milliseconds /*timeoutMs*/,
      std::shared_ptr<fizz::CertificateVerifier> /*verifier*/,
      const std::vector<std::string>& /*alpns*/,
      const quic::TransportSettings& /*transportSettings*/) override {
    ++connectQuicCalls;
    // Throw rather than returning null: the setup path dereferences whatever
    // comes back, so a null transport would take the process with it.
    throw std::runtime_error("DummyMoQClientBase does not dial");
    co_return nullptr;
  }
};

class TestMoQClient : public MoQClient {
 public:
  using MoQClient::MoQClient;

  void setQuicWebTransport(std::shared_ptr<proxygen::QuicWebTransport> wt) {
    quicWebTransport_ = std::move(wt);
  }
};

std::shared_ptr<proxygen::QuicWebTransport> makeTestQuicWebTransport() {
  auto quicSocket = std::make_shared<testing::NiceMock<quic::MockQuicSocket>>();
  ON_CALL(*quicSocket, setDatagramCallback(_))
      .WillByDefault(
          [](quic::QuicSocket::DatagramCallback*)
              -> quic::Expected<void, quic::LocalErrorCode> { return {}; });
  return std::make_shared<proxygen::QuicWebTransport>(std::move(quicSocket));
}

TEST(MoQClientBaseTest, CallbacksIgnoredWhenSessionNull) {
  folly::EventBase evb;
  auto exec = std::make_shared<MoQFollyExecutorImpl>(&evb);
  proxygen::URL url("https://example.com:443/");

  DummyMoQClientBase client(exec, std::move(url));

  // Ensure no session is set (simulating post-reset state)
  client.moqSession_.reset();

  // Prepare fake WT stream handles
  auto readH = std::make_unique<proxygen::test::FakeStreamHandle>(1);
  auto writeH = std::make_unique<proxygen::test::FakeStreamHandle>(1);
  proxygen::WebTransport::BidiStreamHandle bidi{readH.get(), writeH.get()};

  // These should be safely ignored and must not crash when moqSession_ is null
  client.test_onNewBidiStream(bidi);
  client.test_onNewUniStream(readH.get());
  client.test_onDatagram(folly::IOBuf::copyBuffer("hi"));
  client.test_goaway(Goaway{"/newSession"});
}

class MockClientLifetimeWebTransport
    : public proxygen::test::FakeSharedWebTransport {
 public:
  MOCK_METHOD(
      (folly::Expected<BidiStreamHandle, ErrorCode>),
      createBidiStream,
      (),
      (override));
  MOCK_METHOD(
      (folly::Expected<folly::Unit, ErrorCode>),
      closeSession,
      (folly::Optional<uint32_t>),
      (override));
};

TEST(MoQClientBaseTest, SessionEndRetainsTransportAfterClientRelease) {
  folly::EventBase eventBase;
  auto executor = std::make_shared<MoQFollyExecutorImpl>(&eventBase);
  proxygen::test::FakeStreamHandle readHandle(0);
  proxygen::test::FakeStreamHandle writeHandle(0);
  auto storage =
      std::make_unique<testing::StrictMock<MockClientLifetimeWebTransport>>();
  bool releaseRequested = false;
  auto client = std::make_unique<DummyMoQClientBase>(
      executor, proxygen::URL("https://example.com:443/"));
  client->ownedWt_ = std::shared_ptr<proxygen::WebTransport>(
      storage.get(), [&](proxygen::WebTransport*) { releaseRequested = true; });
  std::weak_ptr<proxygen::WebTransport> weakWt = client->ownedWt_;
  EXPECT_CALL(*storage, createBidiStream())
      .WillOnce(
          testing::Return(
              proxygen::WebTransport::BidiStreamHandle{
                  &readHandle, &writeHandle}));

  client->test_completeSetup(client->ownedWt_, "moqt-16");
  ASSERT_NE(client->moqSession_, nullptr);
  ASSERT_FALSE(client->moqSession_->isClosed());
  std::weak_ptr<MoQSession> weakSession = client->moqSession_;
  struct ReleasingCloseCallback : MoQSession::MoQSessionCloseCallback {
    ReleasingCloseCallback(
        std::unique_ptr<DummyMoQClientBase>& owner,
        bool& released)
        : client(owner), releaseRequested(released) {}

    void onMoQSessionClosed(
        SessionCloseErrorCode /*error*/,
        folly::Optional<uint32_t> /*wtError*/) override {
      ++closes;
      client.reset();
      EXPECT_FALSE(releaseRequested);
    }

    std::unique_ptr<DummyMoQClientBase>& client;
    bool& releaseRequested;
    size_t closes{0};
  } callback(client, releaseRequested);
  client->moqSession_->setSessionCloseCallback(&callback);
  EXPECT_CALL(*storage, closeSession(_))
      .WillOnce(
          [&](folly::Optional<uint32_t> error)
              -> proxygen::test::GenericApiRet {
            EXPECT_EQ(
                error, folly::to_underlying(SessionCloseErrorCode::NO_ERROR));
            EXPECT_FALSE(client);
            EXPECT_FALSE(releaseRequested);
            EXPECT_FALSE(weakWt.expired());
            return folly::unit;
          });

  client->moqSession_->onSessionEnd(folly::none);

  EXPECT_EQ(callback.closes, 1);
  EXPECT_FALSE(client);
  EXPECT_TRUE(weakSession.expired());

  executor->add([&] { eventBase.terminateLoopSoon(); });
  eventBase.loopForever();

  EXPECT_TRUE(releaseRequested);
  EXPECT_TRUE(weakWt.expired());
  for (int i = 0; i < 10; ++i) {
    eventBase.loopOnce(EVLOOP_NONBLOCK);
  }
}

// A caller-supplied transport is adopted rather than dialled, so the client
// never reaches connectQuic(). Setup goes on to fail against this unstarted
// transport, which is fine -- the branch under test is which one supplies it.
TEST(MoQClientBaseTest, AdoptedTransportSkipsConnectQuic) {
  folly::EventBase evb;
  auto exec = std::make_shared<MoQFollyExecutorImpl>(&evb);
  proxygen::URL url("https://example.com:443/");

  DummyMoQClientBase client(exec, url);
  auto qEvb = std::make_shared<quic::FollyQuicEventBase>(&evb);
  // An unstarted transport is enough: the branch under test only decides who
  // supplies one. A mock would need quic/client/test/Mocks.h, which the OSS
  // mvfst install does not ship, breaking the getdeps build of moxygen.
  client.setTransport(
      quic::QuicClientTransport::newClient(
          qEvb,
          std::make_unique<quic::FollyQuicAsyncUDPSocket>(qEvb),
          quic::FizzClientQuicHandshakeContext::Builder()
              .setFizzClientContext(
                  std::make_shared<fizz::client::FizzClientContext>())
              .build(),
          /*connectionIdSize=*/0));

  folly::coro::blockingWait(
      folly::coro::co_awaitTry(client.connectAndSendSetup(
          std::chrono::seconds(1),
          std::chrono::seconds(1),
          /*publishHandler=*/nullptr,
          /*subscribeHandler=*/nullptr,
          quic::TransportSettings{})));

  EXPECT_EQ(client.connectQuicCalls, 0);
  // A direct MoQClientBase subclass wraps the transport in a QuicWtSession.
  EXPECT_TRUE(client.usesQuicWtSession());
}

// A protocol that names no supported version closes the transport instead of
// sending CLIENT_SETUP without a version.
TEST(MoQClientBaseTest, SetupRefusedWithoutSupportedProtocol) {
  folly::EventBase evb;
  auto exec = std::make_shared<MoQFollyExecutorImpl>(&evb);
  for (const auto& protocol : std::vector<std::optional<std::string>>{
           std::nullopt, std::string("h3"), std::string("moqt-17")}) {
    auto [clientWt, serverWt] =
        proxygen::test::FakeSharedWebTransport::makeSharedWebTransport();
    (void)serverWt;
    DummyMoQClientBase client(exec, proxygen::URL("https://example.com:443/"));

    EXPECT_THROW(
        client.test_completeSetup(clientWt.get(), protocol),
        std::runtime_error);
    EXPECT_TRUE(clientWt->isSessionClosed());
    EXPECT_EQ(client.moqSession_, nullptr);
  }
}

// Without one, the client dials as before.
TEST(MoQClientBaseTest, NoAdoptedTransportStillDials) {
  folly::EventBase evb;
  auto exec = std::make_shared<MoQFollyExecutorImpl>(&evb);
  proxygen::URL url("https://example.com:443/");

  DummyMoQClientBase client(exec, url);

  folly::coro::blockingWait(
      folly::coro::co_awaitTry(client.connectAndSendSetup(
          std::chrono::seconds(1),
          std::chrono::seconds(1),
          /*publishHandler=*/nullptr,
          /*subscribeHandler=*/nullptr,
          quic::TransportSettings{})));

  EXPECT_EQ(client.connectQuicCalls, 1);
}

TEST(MoQClientTest, TransportStatsUnavailableAfterSessionClose) {
  folly::EventBase evb;
  auto exec = std::make_shared<MoQFollyExecutorImpl>(&evb);

  auto [clientWt, serverWt] =
      proxygen::test::FakeSharedWebTransport::makeSharedWebTransport();
  (void)serverWt;
  auto session = std::make_shared<MoQSession>(
      folly::MaybeManagedPtr<proxygen::WebTransport>(clientWt.get()),
      kVersionDraftCurrent,
      exec);

  auto quicWebTransport = makeTestQuicWebTransport();
  auto retainedQuicWebTransport = quicWebTransport;

  TestMoQClient client(exec, proxygen::URL("https://example.com:443/"));
  client.moqSession_ = session;
  client.setQuicWebTransport(std::move(quicWebTransport));

  session->close(SessionCloseErrorCode::NO_ERROR);
  static_cast<proxygen::WebTransport*>(retainedQuicWebTransport.get())
      ->closeSession();

  EXPECT_FALSE(client.getTransportInfo().has_value());

  auto flowControl = client.getConnectionFlowControl();
  ASSERT_FALSE(flowControl.has_value());
  EXPECT_EQ(flowControl.error(), quic::LocalErrorCode::CONNECTION_CLOSED);
}

TEST(MoQClientTest, TransportStatsUnavailableAfterSocketClose) {
  folly::EventBase evb;
  auto exec = std::make_shared<MoQFollyExecutorImpl>(&evb);

  auto [clientWt, serverWt] =
      proxygen::test::FakeSharedWebTransport::makeSharedWebTransport();
  (void)serverWt;
  auto session = std::make_shared<MoQSession>(
      folly::MaybeManagedPtr<proxygen::WebTransport>(clientWt.get()),
      kVersionDraftCurrent,
      exec);

  auto quicWebTransport = makeTestQuicWebTransport();
  auto retainedQuicWebTransport = quicWebTransport;

  TestMoQClient client(exec, proxygen::URL("https://example.com:443/"));
  client.moqSession_ = session;
  client.setQuicWebTransport(std::move(quicWebTransport));

  static_cast<proxygen::WebTransport*>(retainedQuicWebTransport.get())
      ->closeSession();

  EXPECT_FALSE(session->isClosed());
  EXPECT_FALSE(client.getTransportInfo().has_value());

  auto flowControl = client.getConnectionFlowControl();
  ASSERT_FALSE(flowControl.has_value());
  EXPECT_EQ(flowControl.error(), quic::LocalErrorCode::CONNECTION_CLOSED);
}

// A custom SessionFactory may build the session from a raw pointer to the
// transport, so the client must keep its QuicWebTransport alive until the
// session is closed.
TEST(MoQClientTest, DestructorClosesSessionWhileQuicWebTransportAlive) {
  folly::EventBase evb;
  auto exec = std::make_shared<MoQFollyExecutorImpl>(&evb);

  auto quicWebTransport = makeTestQuicWebTransport();
  std::weak_ptr<proxygen::QuicWebTransport> weakWt = quicWebTransport;
  struct ExpectTransportAlive : MoQSession::MoQSessionCloseCallback {
    explicit ExpectTransportAlive(std::weak_ptr<proxygen::QuicWebTransport> wt)
        : wt(std::move(wt)) {}
    void onMoQSessionClosed(
        SessionCloseErrorCode /*error*/,
        folly::Optional<uint32_t> /*wtError*/) override {
      ++closes;
      EXPECT_FALSE(wt.expired());
    }
    std::weak_ptr<proxygen::QuicWebTransport> wt;
    size_t closes{0};
  } callback(weakWt);
  auto session = std::make_shared<MoQSession>(
      folly::MaybeManagedPtr<proxygen::WebTransport>(
          static_cast<proxygen::WebTransport*>(quicWebTransport.get())),
      kVersionDraftCurrent,
      exec);
  session->setSessionCloseCallback(&callback);

  auto client = std::make_unique<TestMoQClient>(
      exec, proxygen::URL("https://example.com:443/"));
  client->moqSession_ = session;
  client->setQuicWebTransport(std::move(quicWebTransport));

  client.reset();

  EXPECT_EQ(callback.closes, 1);
  EXPECT_TRUE(session->isClosed());
  EXPECT_TRUE(weakWt.expired());
}

TEST(MoQRelayClientTest, ShutdownClearsHandlersAndResetsSession) {
  folly::EventBase evb;
  auto exec = std::make_shared<MoQFollyExecutorImpl>(&evb);

  // Create a session and wire it into a MoQClient used by MoQRelayClient
  auto [clientWt, serverWt] =
      proxygen::test::FakeSharedWebTransport::makeSharedWebTransport();
  auto session = std::make_shared<MoQSession>(
      folly::MaybeManagedPtr<proxygen::WebTransport>(clientWt.get()),
      kVersionDraftCurrent,
      exec);

  auto moqClient = std::make_unique<MoQClient>(
      exec, proxygen::URL("https://example.com:443/"));
  moqClient->moqSession_ = session;

  MoQRelayClient relay(std::move(moqClient));
  ASSERT_NE(relay.getSession(), nullptr);

  // After shutdown, the client session pointer must be reset to prevent any
  // further usage after the relay stops.
  relay.shutdown();
  EXPECT_EQ(relay.getSession(), nullptr);
}

// Test suite to demonstrate and verify the UAF fix in MoQSession
// when application callbacks delete the session during
// controlCodec_.onIngress()
class MoQSessionDeleteFromCallbackTest : public MoQSessionTest {};

// Test that demonstrates UAF when application deletes session during
// publishDone callback
CO_TEST_P_X(MoQSessionDeleteFromCallbackTest, DeleteFromPublishDoneCallback) {
  std::weak_ptr<MoQSession> weakSession;

  // Setup the session first
  co_await setupMoQSession();

  // Create a track consumer that we'll use to send publishDone
  std::shared_ptr<TrackConsumer> serverTrackConsumer;

  // Setup server publisher to accept subscription and store the TrackConsumer
  expectSubscribe([&](auto sub, auto pub) -> TaskSubscribeResult {
    pub->setTrackAlias(TrackAlias(sub.requestID.value));
    // Store the TrackConsumer so we can call publishDone on it later
    serverTrackConsumer = pub;
    co_return makeSubscribeOkResult(sub);
  });

  // Subscribe to a track using our suicidal consumer
  weakSession = clientSession_;
  // Create a mock TrackConsumer that deletes the session in publishDone
  auto consumer = std::make_shared<testing::StrictMock<MockTrackConsumer>>();
  EXPECT_CALL(*consumer, setTrackAlias(testing::_))
      .WillOnce(testing::Return(folly::unit));
  // Subscribe to track - co_await ensures the mock lambda executes
  auto subResult = co_await clientSession_->subscribe(
      getSubscribe(kTestTrackName), consumer);
  EXPECT_CALL(*consumer, publishDone(testing::_))
      .WillOnce([&](const PublishDone&) {
        // Delete the session during the callback
        clientSession_.reset();
        subResult->reset();
        return folly::unit;
      });

  // Verify the mock executed and set serverTrackConsumer
  EXPECT_NE(serverTrackConsumer, nullptr) << "Server mock should have executed";
  if (!serverTrackConsumer) {
    co_return; // Skip rest of test if setup failed
  }

  // Now server sends PUBLISH_DONE - this will trigger the chain:
  // controlCodec_.onIngress() -> onPublishDone -> processPublishDone
  // -> callback_->publishDone() -> delete session -> return to onIngress ->
  // UAF!
  PublishDone pubDone;
  pubDone.requestID = 1;
  pubDone.statusCode = PublishDoneStatusCode::SUBSCRIPTION_ENDED;
  pubDone.reasonPhrase = "test";
  pubDone.streamCount = 0; // No streams in flight

  // This should trigger the UAF if the guard is not in place
  // serverTrackConsumer is the client's TrackConsumer on the server side
  serverTrackConsumer->publishDone(pubDone);

  // Process just this one event - with the fix, session stays alive during
  // callback Without the fix, we'd have UAF here
  co_await folly::coro::co_reschedule_on_current_executor;
  co_await folly::coro::co_reschedule_on_current_executor;

  // If we get here without ASAN detecting UAF, the guard is working
  EXPECT_FALSE(clientSession_);
  EXPECT_TRUE(weakSession.expired()) << "Session should have been deleted";

  // serverWt_ still holds a raw peer pointer to the freed client; drop it so
  // closing the server doesn't call onSessionEnd() on the dead session.
  serverWt_->setPeerHandler(nullptr);
  if (serverSession_) {
    serverSession_->close(SessionCloseErrorCode::NO_ERROR);
  }
}

// Test that verifies fix for bad_weak_ptr crash
// Scenario: Session is destroyed while controlReadLoop coroutine is waiting
// for data. When data arrives, the coroutine should exit gracefully instead
// of crashing with bad_weak_ptr.
// See: T254245035
CO_TEST_P_X(
    MoQSessionDeleteFromCallbackTest,
    WeakFromThisGracefulExitOnSessionDestroy) {
  // Setup the session
  co_await setupMoQSession();

  // Get weak_ptr to track session lifetime
  std::weak_ptr<MoQSession> weakClient = clientSession_;

  // We need to:
  // 1. Pause data delivery so controlReadLoop blocks on co_await
  // 2. Release the session shared_ptr
  // 3. Deliver data to trigger the coroutine resume
  // 4. Verify it exits gracefully (with our fix) instead of crashing

  // The server writes control data on the client's bidi stream before draft
  // 18, and on its own uni stream from draft 18.
  const uint64_t controlStreamId =
      useUniControlStreams(getServerSelectedVersion()) ? 3 : 0;
  auto controlWriteHandle = serverWt_->writeHandles[controlStreamId];
  CO_ASSERT_NE(controlWriteHandle, nullptr);

  // Pause data delivery so that controlReadLoop blocks waiting for data
  controlWriteHandle->setImmediateDelivery(false);

  // Write some data that will be held in the inflight buffer
  auto data = folly::IOBuf::copyBuffer("test");
  controlWriteHandle->writeStreamData(std::move(data), false, nullptr);

  // Now release the client session shared_ptr WITHOUT calling close()
  // This simulates the scenario where all external references are released
  // but the coroutine is still running
  clientSession_.reset();

  // Verify session weak_ptr is expired (no more shared_ptr holders)
  EXPECT_TRUE(weakClient.expired())
      << "Session should have no shared_ptr holders";

  // Now deliver the data to wake up the controlReadLoop coroutine
  // Before the fix: shared_from_this() would throw bad_weak_ptr
  // After the fix: weak_from_this().lock() returns nullptr, coroutine exits
  // gracefully
  controlWriteHandle->deliverInflightData();

  // Drive the event loop to let the coroutine process
  co_await folly::coro::co_reschedule_on_current_executor;
  co_await folly::coro::co_reschedule_on_current_executor;

  // If we get here without crashing, the fix is working

  // serverWt_ still holds a raw peer pointer to the freed client; drop it so
  // closing the server doesn't call onSessionEnd() on the dead session.
  serverWt_->setPeerHandler(nullptr);
  if (serverSession_) {
    serverSession_->close(SessionCloseErrorCode::NO_ERROR);
  }
}

INSTANTIATE_TEST_SUITE_P(
    MoQSessionDeleteFromCallbackTests,
    MoQSessionDeleteFromCallbackTest,
    testing::Values(
        VersionParams{{kVersionDraftCurrent}, kVersionDraftCurrent},
        VersionParams{{kVersionDraft18}, kVersionDraft18},
        VersionParams{{kVersionDraft22}, kVersionDraft22}),
    versionParamsName);

// Demonstrate and verify that cleanup() breaks the shared_ptr cycle between
// a session and a handler that holds a back-reference to that session.
//
// The cycle:
//   MoQSession --[publishHandler_]--> CyclingHandler
//   CyclingHandler --[session_]-----> MoQSession
//
// Without the reset in cleanup() both objects keep each other alive after all
// external shared_ptrs are released.
TEST(MoQSessionTest, SharedPtrCycleBreaksOnCleanup) {
  folly::EventBase eventBase;
  auto moqExecutor = std::make_shared<MoQFollyExecutorImpl>(&eventBase);
  auto [clientWt, serverWt] =
      proxygen::test::FakeSharedWebTransport::makeSharedWebTransport();

  auto session = std::make_shared<MoQRelaySession>(
      folly::MaybeManagedPtr<proxygen::WebTransport>(clientWt.get()),
      kVersionDraftCurrent,
      moqExecutor);

  // A minimal Publisher whose only purpose is to hold a strong ref back to the
  // session, forming a cycle when the session holds it as publishHandler_.
  struct CyclingPublisher : public Publisher {
    explicit CyclingPublisher(std::shared_ptr<MoQSession> s)
        : session_(std::move(s)) {}
    std::shared_ptr<MoQSession> session_;
  };

  auto handler = std::make_shared<CyclingPublisher>(session);
  std::weak_ptr<CyclingPublisher> weakHandler = handler;
  std::weak_ptr<MoQSession> weakSession = session;

  // Establish the cycle: session holds handler, handler holds session.
  session->setPublishHandler(handler);

  // Drop the local strong references — only the cycle keeps both alive.
  handler.reset();
  session.reset();

  // Both objects are still alive because they reference each other.
  EXPECT_FALSE(weakSession.expired()) << "session kept alive by handler";
  EXPECT_FALSE(weakHandler.expired()) << "handler kept alive by session";

  // close() calls cleanup(), which must reset publishHandler_ (and
  // subscribeHandler_) to break the cycle and allow both objects to be
  // destroyed.
  auto locked = weakSession.lock();
  locked->close(SessionCloseErrorCode::NO_ERROR);
  locked.reset();

  EXPECT_TRUE(weakHandler.expired()) << "handler freed after close()";
  EXPECT_TRUE(weakSession.expired()) << "session freed after close()";
}

TEST(MoQSessionTest, BidiStreamRejectsUnexpectedFrameType) {
  folly::EventBase eventBase;
  auto moqExecutor = std::make_shared<MoQFollyExecutorImpl>(&eventBase);
  auto [clientWt, serverWt] =
      proxygen::test::FakeSharedWebTransport::makeSharedWebTransport();

  class TestServerSetupCallback : public MoQSession::ServerSetupCallback {
   public:
    folly::Try<ServerSetup> onClientSetup(
        ClientSetup,
        const std::shared_ptr<MoQSession>&) override {
      return folly::Try<ServerSetup>(ServerSetup{});
    }
    folly::Expected<folly::Unit, SessionCloseErrorCode> validateAuthority(
        const ClientSetup&,
        uint64_t,
        std::shared_ptr<MoQSession>) override {
      return folly::unit;
    }
  };

  TestServerSetupCallback serverSetupCallback;
  // Draft 16 so bidiStreamDemuxer is used
  auto serverSession = std::make_shared<MoQRelaySession>(
      folly::MaybeManagedPtr<proxygen::WebTransport>(serverWt.get()),
      kVersionDraft16,
      serverSetupCallback,
      moqExecutor);

  // Set the peer handler so createBidiStream triggers onNewBidiStream
  clientWt->setPeerHandler(serverSession.get());

  // Create a bidi stream from the client side
  auto bidiResult = clientWt->createBidiStream();
  ASSERT_TRUE(bidiResult.hasValue());
  auto writeHandle = bidiResult->writeHandle;

  // Write LEGACY_CLIENT_SETUP frame type (0x40) which is invalid for moqt-16.
  // 0x40 as a QUIC varint encodes as two bytes: 0x40 0x40
  auto buf = folly::IOBuf::create(4);
  buf->append(4);
  buf->writableData()[0] = 0x40;
  buf->writableData()[1] = 0x40;
  buf->writableData()[2] = 0x00;
  buf->writableData()[3] = 0x00;
  writeHandle->writeStreamData(std::move(buf), false, nullptr);

  eventBase.loop();

  // The server should have closed the session due to unexpected frame type
  EXPECT_TRUE(serverWt->isSessionClosed());
}

TEST(MoQSessionTest, BidiStreamDemuxerHonorsStreamCancellation) {
  folly::EventBase eventBase;
  auto moqExecutor = std::make_shared<MoQFollyExecutorImpl>(&eventBase);
  auto [clientWt, serverWt] =
      proxygen::test::FakeSharedWebTransport::makeSharedWebTransport();

  class TestServerSetupCallback : public MoQSession::ServerSetupCallback {
   public:
    folly::Try<ServerSetup> onClientSetup(
        ClientSetup,
        const std::shared_ptr<MoQSession>&) override {
      return folly::Try<ServerSetup>(ServerSetup{});
    }
    folly::Expected<folly::Unit, SessionCloseErrorCode> validateAuthority(
        const ClientSetup&,
        uint64_t,
        std::shared_ptr<MoQSession>) override {
      return folly::unit;
    }
  };

  TestServerSetupCallback serverSetupCallback;
  auto serverSession = std::make_shared<MoQRelaySession>(
      folly::MaybeManagedPtr<proxygen::WebTransport>(serverWt.get()),
      kVersionDraft16,
      serverSetupCallback,
      moqExecutor);
  clientWt->setPeerHandler(serverSession.get());

  auto bidiResult = clientWt->createBidiStream();
  ASSERT_TRUE(bidiResult.hasValue());
  auto streamId = bidiResult->writeHandle->getID();

  eventBase.loopOnce();

  bidiResult->readHandle->stopSending(0);

  auto buf = folly::IOBuf::create(1);
  buf->append(1);
  buf->writableData()[0] = 0x20;
  bidiResult->writeHandle->writeStreamData(std::move(buf), false, nullptr);

  eventBase.loop();

  EXPECT_FALSE(serverWt->writeHandles[streamId]->pri.has_value());
}

CO_TEST_P_X(MoQSessionTest, NamespaceRequestsAreRefusedWhileDraining) {
  co_await setupMoQSession();
  // An open subscription keeps the draining session from closing.
  expectSubscribe([](auto sub, auto) -> TaskSubscribeResult {
    co_return makeSubscribeOkResult(sub);
  });
  auto handle = co_await clientSession_->subscribe(
      getSubscribe(kTestTrackName), subscribeCallback_);
  CO_ASSERT_TRUE(handle.hasValue());
  clientSession_->drain();
  CO_ASSERT_FALSE(clientSession_->isClosed());

  auto expectRefused = [](const RequestError& error) {
    EXPECT_EQ(error.errorCode, RequestErrorCode::INTERNAL_ERROR);
    EXPECT_EQ(error.reasonPhrase, "draining/closed session");
  };
  auto pubNs = co_await clientSession_->publishNamespace(getPublishNamespace());
  CO_ASSERT_TRUE(pubNs.hasError());
  expectRefused(pubNs.error());
  auto subNs = co_await clientSession_->subscribeNamespace(
      getSubscribeNamespace(), nullptr);
  CO_ASSERT_TRUE(subNs.hasError());
  expectRefused(subNs.error());
  auto subTracks =
      co_await clientSession_->subscribeTracks(getSubscribeTracks());
  CO_ASSERT_TRUE(subTracks.hasError());
  expectRefused(subTracks.error());

  EXPECT_CALL(*subscribeCallback_, publishDone(_))
      .WillRepeatedly(testing::Return(folly::unit));
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

INSTANTIATE_TEST_SUITE_P(
    MoQSessionTest,
    MoQSessionTest,
    testing::ValuesIn(getSupportedVersionParams()),
    versionParamsName);
