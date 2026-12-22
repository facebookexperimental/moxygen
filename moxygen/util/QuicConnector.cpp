/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <moxygen/util/QuicConnector.h>

#include <fizz/protocol/DefaultCertificateVerifier.h>
#include <folly/coro/Promise.h>
#include <folly/coro/Timeout.h>
#include <folly/futures/ThreadWheelTimekeeper.h>
#include <folly/logging/xlog.h>
#include <proxygen/lib/http/coro/client/ProxygenCertVerifier.h>
#include <quic/client/QuicClientTransport.h>
#include <quic/common/address/QuicSocketAddressBridge.h>
#include <quic/common/events/FollyQuicEventBase.h>
#include <quic/common/udpsocket/FollyQuicAsyncUDPSocket.h>
#include <quic/fizz/client/handshake/FizzClientQuicHandshakeContext.h>
#include <quic/fizz/client/handshake/QuicPskCache.h>
#include <quic/state/EarlyDataAppParamsHandler.h>

#include <stdexcept>

namespace {

class QuicConnectCB : public quic::QuicSocket::ConnectionSetupCallback {
 public:
  QuicConnectCB(
      std::shared_ptr<quic::QuicClientTransport> quicClient,
      folly::CancellationToken cancellationToken)
      : quicClient_(std::move(quicClient)),
        cancellationToken_(std::move(cancellationToken)) {
    auto contract = folly::coro::makePromiseContract<folly::Unit>();
    promise_ = std::move(contract.first);
    future = std::move(contract.second);
  }

  folly::coro::Future<folly::Unit> future;
  folly::exception_wrapper quicException;

 private:
  void quicConnectErr(folly::exception_wrapper ex) noexcept {
    quicException = std::move(ex);
    promise_.setValue(folly::unit);
  }
  void onConnectionSetupError(quic::QuicError error) noexcept override {
    switch (error.code.type()) {
      case quic::QuicErrorCode::Type::ApplicationErrorCode:
        quicConnectErr(
            quic::QuicApplicationException(
                error.message, *error.code.asApplicationErrorCode()));
        break;
      case quic::QuicErrorCode::Type::LocalErrorCode:
        quicConnectErr(
            quic::QuicInternalException(
                error.message, *error.code.asLocalErrorCode()));
        break;
      case quic::QuicErrorCode::Type::TransportErrorCode:
        quicConnectErr(
            quic::QuicTransportException(
                error.message, *error.code.asTransportErrorCode()));
        break;
    }
  }
  void onReplaySafe() noexcept override {}
  void onTransportReady() noexcept override {
    if (cancellationToken_.isCancellationRequested()) {
      quicConnectErr(
          quic::QuicTransportException(
              "Connection has been cancelled",
              quic::TransportErrorCode::INTERNAL_ERROR));
    }
    promise_.setValue(folly::unit);
  }
  std::shared_ptr<quic::QuicClientTransport> quicClient_;
  folly::CancellationToken cancellationToken_;
  folly::coro::Promise<folly::Unit> promise_;
};

} // namespace

namespace moxygen {

namespace {

std::shared_ptr<const fizz::CertificateVerifier> makePeerVerifier(
    std::shared_ptr<fizz::CertificateVerifier> verifier,
    const folly::SocketAddress& connectAddr,
    const std::string& hostname) {
  if (!verifier) {
    std::unique_ptr<fizz::DefaultCertificateVerifier> defaultVerifier;
    fizz::Error err;
    FIZZ_THROW_ON_ERROR(
        fizz::DefaultCertificateVerifier::create(
            defaultVerifier, err, fizz::VerificationContext::Client),
        err);
    verifier = std::move(defaultVerifier);
  }

  proxygen::coro::ExpectedIdentity expectedIdentity = [&] {
    if (hostname.empty()) {
      return proxygen::coro::ExpectedIdentity::expectIP(
          connectAddr.getIPAddress());
    }
    if (auto ip = folly::IPAddress::tryFromString(hostname)) {
      return proxygen::coro::ExpectedIdentity::expectIP(std::move(*ip));
    }
    return proxygen::coro::ExpectedIdentity::expectDNS(hostname);
  }();
  return proxygen::coro::makeVerifier(
      std::move(verifier),
      std::move(expectedIdentity),
      proxygen::coro::ValidationPolicy::Enforcing,
      nullptr);
}

std::shared_ptr<quic::FizzClientQuicHandshakeContext>
makeDefaultHandshakeContext(
    const std::vector<std::string>& alpns,
    std::shared_ptr<fizz::CertificateVerifier> verifier,
    std::shared_ptr<quic::QuicPskCache> pskCache,
    const folly::SocketAddress& connectAddr,
    const std::string& hostname,
    quic::EarlyDataAppParamsHandler* earlyDataHandler,
    std::shared_ptr<fizz::client::CertManager> clientCertificates) {
  auto fizzContext = std::make_shared<fizz::client::FizzClientContext>();
  fizzContext->setSupportedAlpns(alpns);
  if (clientCertificates) {
    fizzContext->setClientCertManager(std::move(clientCertificates));
  }
  if (earlyDataHandler) {
    fizzContext->setSendEarlyData(true);
  }
  auto handshakeCtxBuilder =
      quic::FizzClientQuicHandshakeContext::Builder()
          .setFizzClientContext(fizzContext)
          .setCertificateVerifier(
              makePeerVerifier(std::move(verifier), connectAddr, hostname));
  if (pskCache) {
    handshakeCtxBuilder =
        std::move(handshakeCtxBuilder).setPskCache(std::move(pskCache));
  }
  return std::move(handshakeCtxBuilder).build();
}

folly::coro::movable_task<std::shared_ptr<quic::QuicClientTransport>>
connectQuicImpl(
    folly::EventBase* eventBase,
    folly::SocketAddress connectAddr,
    std::chrono::milliseconds timeoutMs,
    std::shared_ptr<quic::FizzClientQuicHandshakeContext> handshakeContext,
    const quic::TransportSettings& transportSettings,
    const std::string& hostname,
    folly::SocketOptionMap socketOptions,
    quic::EarlyDataAppParamsHandler* earlyDataHandler) {
  auto qEvb = std::make_shared<quic::FollyQuicEventBase>(eventBase);
  auto sock = std::make_unique<quic::FollyQuicAsyncUDPSocket>(qEvb);
  // Set UDP socket buffer sizes to 1 MB
  constexpr int kUdpBufferSize = 1024 * 1024; // 1 MB
  sock->setRcvBuf(kUdpBufferSize);
  sock->setSndBuf(kUdpBufferSize);
  auto quicClient = quic::QuicClientTransport::newClient(
      std::move(qEvb),
      std::move(sock),
      std::move(handshakeContext),
      /*connectionIdSize=*/0);
  // Make a copy of transportSettings and enable datagram support
  auto ts = transportSettings;
  ts.maxServerRecvPacketsPerLoop = 10;
  ts.datagramConfig.enabled = true;
  if (earlyDataHandler) {
    ts.attemptEarlyData = true;
    XLOG(DBG4) << "QuicConnector: 0-RTT enabled, hostname=" << hostname;
  }

  quicClient->setCongestionControllerFactory(
      std::make_shared<quic::DefaultCongestionControllerFactory>());
  quicClient->setTransportSettings(ts);
  if (!socketOptions.empty()) {
    quicClient->setSocketOptions(socketOptions);
  }
  quicClient->addNewPeerAddress(
      quic::fromFollySocketAddress<quic::SocketAddress>(connectAddr));
  quicClient->setSupportedVersions({quic::QuicVersion::QUIC_V1});
  if (!hostname.empty()) {
    quicClient->setHostname(hostname);
  }
  if (earlyDataHandler) {
    quicClient->setEarlyDataAppParamsHandler(earlyDataHandler);
  }
  folly::CancellationToken cancellationToken =
      co_await folly::coro::co_current_cancellation_token;
  QuicConnectCB cb(quicClient, std::move(cancellationToken));
  quicClient->start(&cb, nullptr);
  folly::EventBaseThreadTimekeeper tk(*eventBase);
  auto res = co_await co_awaitTry(
      folly::coro::timeout(std::move(cb.future), timeoutMs, &tk));
  quicClient->setConnectionSetupCallback(nullptr);
  if (res.hasException()) {
    quic::ApplicationErrorCode err(0);
    auto errString = folly::exceptionStr(res.exception()).toStdString();
    quicClient->close(
        quic::QuicError(quic::QuicErrorCode(err), std::string(errString)));
    co_yield folly::coro::co_error(
        quic::QuicInternalException(
            std::move(errString), quic::LocalErrorCode::CONNECT_FAILED));
  }
  if (cb.quicException) {
    co_yield folly::coro::co_error(std::move(cb.quicException));
  }
  co_return quicClient;
}

} // namespace

folly::coro::movable_task<std::shared_ptr<quic::QuicClientTransport>>
QuicConnector::connectQuic(
    folly::EventBase* eventBase,
    folly::SocketAddress connectAddr,
    std::chrono::milliseconds timeoutMs,
    std::shared_ptr<fizz::CertificateVerifier> verifier,
    const std::vector<std::string>& alpns,
    const quic::TransportSettings& transportSettings,
    std::shared_ptr<quic::QuicPskCache> pskCache,
    const std::string& hostname,
    quic::EarlyDataAppParamsHandler* earlyDataHandler,
    std::shared_ptr<fizz::client::CertManager> clientCertificates) {
  auto handshakeContext = makeDefaultHandshakeContext(
      alpns,
      std::move(verifier),
      std::move(pskCache),
      connectAddr,
      hostname,
      earlyDataHandler,
      std::move(clientCertificates));
  co_return co_await connectQuicImpl(
      eventBase,
      std::move(connectAddr),
      timeoutMs,
      std::move(handshakeContext),
      transportSettings,
      hostname,
      {},
      earlyDataHandler);
}

folly::coro::movable_task<std::shared_ptr<quic::QuicClientTransport>>
QuicConnector::connectQuicWithContext(
    folly::EventBase* eventBase,
    folly::SocketAddress connectAddr,
    std::chrono::milliseconds timeoutMs,
    std::shared_ptr<quic::FizzClientQuicHandshakeContext> handshakeContext,
    const quic::TransportSettings& transportSettings,
    const std::string& hostname,
    folly::SocketOptionMap socketOptions) {
  if (!handshakeContext) {
    throw std::invalid_argument("A QUIC handshake context is required");
  }
  co_return co_await connectQuicImpl(
      eventBase,
      std::move(connectAddr),
      timeoutMs,
      std::move(handshakeContext),
      transportSettings,
      hostname,
      std::move(socketOptions),
      nullptr);
}

} // namespace moxygen
