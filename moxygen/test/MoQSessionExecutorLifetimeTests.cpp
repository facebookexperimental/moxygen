/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "moxygen/test/MoQSessionTestCommon.h"

using namespace moxygen;
using namespace moxygen::test;
using testing::_;

namespace {

// An executor that only its session owns, as a server that gives each session
// its own executor creates.  When the session releases it, it is marked
// released instead of freed, and add() counts each later call instead of
// running it: on a freed executor that call is a use-after-free.  adds()
// counts every call.
class SessionOwnedExecutor : public MoQFollyExecutorImpl {
 public:
  using MoQFollyExecutorImpl::MoQFollyExecutorImpl;

  void add(folly::Func func) override {
    adds_++;
    if (released_) {
      addsAfterRelease_++;
      return;
    }
    MoQFollyExecutorImpl::add(std::move(func));
  }

  bool released() const {
    return released_;
  }

  size_t addsAfterRelease() const {
    return addsAfterRelease_;
  }

  size_t adds() const {
    return adds_;
  }

  // The reference to give the session.  Dropping its last copy releases exec.
  static std::shared_ptr<MoQExecutor> sessionRef(
      std::shared_ptr<SessionOwnedExecutor> exec) {
    auto* raw = exec.get();
    return std::shared_ptr<MoQExecutor>(
        raw, [exec = std::move(exec)](SessionOwnedExecutor*) {
          exec->released_ = true;
        });
  }

 private:
  bool released_{false};
  size_t addsAfterRelease_{0};
  size_t adds_{0};
};

// Forwards to a FakeSharedWebTransport, except that a uni stream credit wait
// is settled only by destroying this transport, not by closeSession(), as with
// QuicWebTransport.
class CreditHoldingTransport : public proxygen::WebTransport {
 public:
  explicit CreditHoldingTransport(proxygen::WebTransport& inner)
      : inner_(inner) {}

  folly::SemiFuture<folly::Unit> awaitUniStreamCredit() override {
    auto credit = inner_.awaitUniStreamCredit();
    if (credit.isReady()) {
      return credit;
    }
    auto [promise, future] = folly::makePromiseContract<folly::Unit>();
    heldCredit_ = std::move(promise);
    return std::move(future);
  }

  bool holdsCredit() const {
    return heldCredit_.valid();
  }

  folly::Expected<StreamWriteHandle*, ErrorCode> createUniStream() override {
    return inner_.createUniStream();
  }
  folly::Expected<BidiStreamHandle, ErrorCode> createBidiStream() override {
    return inner_.createBidiStream();
  }
  folly::SemiFuture<folly::Unit> awaitBidiStreamCredit() override {
    return inner_.awaitBidiStreamCredit();
  }
  folly::Expected<folly::SemiFuture<StreamData>, ErrorCode> readStreamData(
      uint64_t id) override {
    return inner_.readStreamData(id);
  }
  using proxygen::WebTransport::writeStreamData;
  folly::Expected<FCState, ErrorCode> writeStreamData(
      uint64_t id,
      std::unique_ptr<folly::IOBuf> data,
      bool fin,
      ByteEventCallback* deliveryCallback,
      bool checkpoint) override {
    return inner_.writeStreamData(
        id, std::move(data), fin, deliveryCallback, checkpoint);
  }
  folly::Expected<folly::Unit, ErrorCode> resetStream(
      uint64_t streamId,
      uint32_t error) override {
    return inner_.resetStream(streamId, error);
  }
  folly::Expected<folly::Unit, ErrorCode> setPriority(
      uint64_t streamId,
      quic::PriorityQueue::Priority priority) override {
    return inner_.setPriority(streamId, priority);
  }
  folly::Expected<folly::Unit, ErrorCode> setPriorityQueue(
      std::unique_ptr<quic::PriorityQueue> queue) noexcept override {
    return inner_.setPriorityQueue(std::move(queue));
  }
  folly::Expected<folly::SemiFuture<uint64_t>, ErrorCode> awaitWritable(
      uint64_t streamId) override {
    return inner_.awaitWritable(streamId);
  }
  folly::Expected<folly::Unit, ErrorCode> stopSending(
      uint64_t streamId,
      uint32_t error) override {
    return inner_.stopSending(streamId, error);
  }
  folly::Expected<folly::Unit, ErrorCode> sendDatagram(
      std::unique_ptr<folly::IOBuf> datagram) override {
    return inner_.sendDatagram(std::move(datagram));
  }
  const folly::SocketAddress& getLocalAddress() const override {
    return inner_.getLocalAddress();
  }
  const folly::SocketAddress& getPeerAddress() const override {
    return inner_.getPeerAddress();
  }
  quic::TransportInfo getTransportInfo() const override {
    return inner_.getTransportInfo();
  }
  folly::Expected<folly::Unit, ErrorCode> closeSession(
      folly::Optional<uint32_t> error) override {
    return inner_.closeSession(error);
  }

 private:
  proxygen::WebTransport& inner_;
  folly::Promise<folly::Unit> heldCredit_{
      folly::Promise<folly::Unit>::makeEmpty()};
};

// Each session runs on an executor that only it owns, and the server session
// writes through a CreditHoldingTransport.
class SessionExecutorLifetimeTest : public MoQSessionTest {
 public:
  void SetUp() override {
    MoQSessionTest::SetUp();
    auto version = getServerSelectedVersion();
    clientSession_ = std::make_shared<MoQRelaySession>(
        folly::MaybeManagedPtr<proxygen::WebTransport>(clientWt_.get()),
        version,
        SessionOwnedExecutor::sessionRef(clientExec_));
    serverWt_->setPeerHandler(clientSession_.get());
    clientSession_->setSubscriberStatsCallback(clientSubscriberStatsCallback_);
    clientSession_->setPublisherStatsCallback(clientPublisherStatsCallback_);

    serverTransport_ = std::make_unique<CreditHoldingTransport>(*serverWt_);
    serverSession_ = std::make_shared<MoQRelaySession>(
        folly::MaybeManagedPtr<proxygen::WebTransport>(serverTransport_.get()),
        version,
        *this,
        SessionOwnedExecutor::sessionRef(serverExec_),
        serverAuthTokenCacheEnabled_);
    clientWt_->setPeerHandler(serverSession_.get());
    serverSession_->setSubscriberStatsCallback(serverSubscriberStatsCallback_);
    serverSession_->setPublisherStatsCallback(serverPublisherStatsCallback_);
  }

  void TearDown() override {
    serverSession_.reset();
    serverTransport_.reset();
    MoQSessionTest::TearDown();
  }

 protected:
  std::shared_ptr<SessionOwnedExecutor> clientExec_{
      std::make_shared<SessionOwnedExecutor>(&eventBase_)};
  std::shared_ptr<SessionOwnedExecutor> serverExec_{
      std::make_shared<SessionOwnedExecutor>(&eventBase_)};
  std::unique_ptr<CreditHoldingTransport> serverTransport_;
};

} // namespace

INSTANTIATE_TEST_SUITE_P(
    SessionExecutorLifetimeTest,
    SessionExecutorLifetimeTest,
    testing::ValuesIn(getSupportedVersionParams()),
    versionParamsName);

// The peer withholds uni stream credit while a subgroup waits for it.  The
// session is closed and released, and its transport, destroyed afterwards,
// settles the credit wait after the session's executor is gone.
CO_TEST_P_X(SessionExecutorLifetimeTest, StreamCreditSettledAfterRelease) {
  co_await setupMoQSession();
  std::shared_ptr<TrackConsumer> serverPub;
  expectSubscribe([&](auto sub, auto pub) -> TaskSubscribeResult {
    serverPub = pub;
    co_return makeSubscribeOkResult(sub);
  });
  auto res = co_await clientSession_->subscribe(
      getSubscribe(kTestTrackName), subscribeCallback_);
  EXPECT_FALSE(res.hasError());
  serverWt_->setMaxLocalUniStreams(serverWt_->openLocalUniStreams().size());
  auto subgroup = serverPub->beginSubgroup(0, 0, 0);
  EXPECT_TRUE(subgroup.hasValue());
  EXPECT_TRUE(subgroup.value()->object(0, makeBuf(10)).hasValue());
  subgroup.value().reset();
  co_await rescheduleN(5);
  EXPECT_TRUE(serverTransport_->holdsCredit());

  EXPECT_CALL(*subscribeCallback_, publishDone(_))
      .WillOnce(testing::Return(folly::unit));
  serverSession_->close(SessionCloseErrorCode::NO_ERROR);
  co_await rescheduleN(5);
  serverPub.reset();
  std::weak_ptr<MoQSession> weakServer = serverSession_;
  serverSession_.reset();
  EXPECT_TRUE(weakServer.expired());
  EXPECT_TRUE(serverExec_->released());

  serverTransport_.reset();
  co_await rescheduleN(5);
  EXPECT_EQ(serverExec_->addsAfterRelease(), 0);
}

// The fetch consumer is BLOCKED when the session closes and is released.  Its
// readiness future completes after the session's executor is gone.
CO_TEST_P_X(SessionExecutorLifetimeTest, FetchReadinessSettledAfterRelease) {
  co_await setupMoQSession();
  std::shared_ptr<FetchConsumer> fetchPub;
  expectFetch([&fetchPub](Fetch fetch, auto inFetchPub) -> TaskFetchResult {
    fetchPub = std::move(inFetchPub);
    co_return makeFetchOkResult(fetch, AbsoluteLocation{100, 100});
  });
  folly::Promise<uint64_t> readyPromise;
  folly::coro::Baton blocked;
  EXPECT_CALL(
      *fetchCallback_, object(0, 0, 0, HasChainDataLengthOf(10), _, false, _))
      .WillOnce([&] {
        return folly::makeUnexpected(
            MoQPublishError(MoQPublishError::BLOCKED, "test blocked"));
      });
  EXPECT_CALL(*fetchCallback_, awaitReadyToConsume()).WillOnce([&] {
    auto [promise, future] = folly::makePromiseContract<uint64_t>();
    readyPromise = std::move(promise);
    blocked.post();
    return std::move(future);
  });
  expectFetchSuccess();
  EXPECT_CALL(*clientSubscriberStatsCallback_, recordFetchLatency(_));
  auto res =
      co_await clientSession_->fetch(getFetch({0, 0}, {0, 2}), fetchCallback_);
  EXPECT_FALSE(res.hasError());
  XCHECK(fetchPub);
  fetchPub->object(
      /*groupID=*/0,
      /*subgroupID=*/0,
      /*objectID=*/0,
      moxygen::test::makeBuf(10),
      noExtensions(),
      /*finFetch=*/false);
  co_await blocked;

  EXPECT_CALL(*fetchCallback_, reset(ResetStreamErrorCode::SESSION_CLOSED));
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
  co_await rescheduleN(5);
  res.value().reset();
  std::weak_ptr<MoQSession> weakClient = clientSession_;
  clientSession_.reset();
  EXPECT_TRUE(weakClient.expired());
  EXPECT_TRUE(clientExec_->released());

  readyPromise.setValue(0);
  co_await rescheduleN(5);
  EXPECT_EQ(clientExec_->addsAfterRelease(), 0);
}

// The fetch consumer returns BLOCKED, but its readiness future is already
// complete when the read loop awaits it.  The read loop goes on to the next
// object without scheduling anything on the session's executor.
CO_TEST_P_X(SessionExecutorLifetimeTest, FetchReadinessAlreadyDoneNoHop) {
  co_await setupMoQSession();
  expectFetch([](Fetch fetch, auto fetchPub) -> TaskFetchResult {
    fetchPub->object(
        /*groupID=*/0,
        /*subgroupID=*/0,
        /*objectID=*/0,
        moxygen::test::makeBuf(10),
        noExtensions(),
        /*finFetch=*/false);
    fetchPub->object(
        /*groupID=*/0,
        /*subgroupID=*/0,
        /*objectID=*/1,
        moxygen::test::makeBuf(10),
        noExtensions(),
        /*finFetch=*/true);
    co_return makeFetchOkResult(fetch, AbsoluteLocation{100, 100});
  });
  size_t addsWhenBlocked = 0;
  EXPECT_CALL(
      *fetchCallback_, object(0, 0, 0, HasChainDataLengthOf(10), _, false, _))
      .WillOnce([&] {
        addsWhenBlocked = clientExec_->adds();
        return folly::makeUnexpected(
            MoQPublishError(MoQPublishError::BLOCKED, "test blocked"));
      });
  EXPECT_CALL(*fetchCallback_, awaitReadyToConsume()).WillOnce([] {
    return folly::makeSemiFuture<uint64_t>(0);
  });
  size_t addsWhenResumed = 0;
  folly::coro::Baton resumed;
  EXPECT_CALL(
      *fetchCallback_, object(0, 0, 1, HasChainDataLengthOf(10), _, true, _))
      .WillOnce([&] {
        addsWhenResumed = clientExec_->adds();
        resumed.post();
        return folly::unit;
      });
  expectFetchSuccess();
  EXPECT_CALL(*clientSubscriberStatsCallback_, recordFetchLatency(_));
  auto res =
      co_await clientSession_->fetch(getFetch({0, 0}, {0, 2}), fetchCallback_);
  EXPECT_FALSE(res.hasError());
  co_await resumed;
  EXPECT_EQ(addsWhenResumed, addsWhenBlocked);
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
