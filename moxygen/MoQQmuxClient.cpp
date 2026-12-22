/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <moxygen/MoQQmuxClient.h>

#include <folly/coro/CurrentExecutor.h>
#include <folly/logging/xlog.h>
#include <proxygen/lib/transport/qmux/QmuxConnector.h>
#include <moxygen/QmuxUtils.h>

#include <stdexcept>

namespace moxygen {

MoQQmuxClient::MoQQmuxClient(
    std::shared_ptr<MoQExecutor> exec,
    proxygen::URL url,
    std::shared_ptr<QmuxTransportFactory> transportFactory)
    : MoQQmuxClientBase(std::move(exec), std::move(url)),
      transportFactory_(std::move(transportFactory)) {
  if (!transportFactory_) {
    throw std::invalid_argument("MoQQmuxClient requires a transport factory");
  }
}

MoQQmuxClient::MoQQmuxClient(
    std::shared_ptr<MoQExecutor> exec,
    proxygen::URL url,
    SessionFactory sessionFactory,
    std::shared_ptr<QmuxTransportFactory> transportFactory)
    : MoQQmuxClientBase(
          std::move(exec),
          std::move(url),
          std::move(sessionFactory)),
      transportFactory_(std::move(transportFactory)) {
  if (!transportFactory_) {
    throw std::invalid_argument("MoQQmuxClient requires a transport factory");
  }
}

folly::coro::movable_task<void> MoQQmuxClient::setupMoQSession(
    std::chrono::milliseconds connectTimeout,
    std::chrono::milliseconds /*transactionTimeout*/,
    std::shared_ptr<Publisher> publishHandler,
    std::shared_ptr<Subscriber> subscribeHandler,
    const quic::TransportSettings& transportSettings,
    const std::vector<std::string>& alpns) {
  auto executor = co_await folly::coro::co_current_executor;
  XLOG(DBG1) << "MoQQmuxClient: connect to "
             << url_.getHostAndPortOmitDefault();
  auto connectStart = std::chrono::steady_clock::now();

  QmuxTransportConnectResult connectResult;
  if (adoptedTransport_) {
    // The caller connected it, so there is nothing to dial.
    XLOG(DBG1) << "MoQQmuxClient: adopting a caller-supplied transport";
    connectResult.transport = std::move(adoptedTransport_);
    connectResult.negotiatedProtocol = std::move(adoptedProtocol_);
    adoptedTransport_.reset();
    adoptedProtocol_.reset();
  } else {
    connectResult = co_await folly::coro::co_withExecutor(
        executor,
        transportFactory_->createQmuxTransport(url_, connectTimeout, alpns));
  }
  if (!connectResult.transport) {
    co_yield folly::coro::co_error(
        std::runtime_error("QMUX transport factory returned no transport"));
  }
  co_await setupOverTransport(
      std::move(connectResult.transport),
      std::move(connectResult.negotiatedProtocol),
      connectStart,
      connectTimeout,
      std::move(publishHandler),
      std::move(subscribeHandler),
      transportSettings);
}

MoQQmuxClientBase::~MoQQmuxClientBase() {
  if (qmuxSession_) {
    qmuxSession_->setHandler(nullptr);
  }
}

folly::coro::movable_task<void> MoQQmuxClientBase::setupOverTransport(
    std::unique_ptr<proxygen::qmux::QmuxTransport> transport,
    std::optional<std::string> negotiatedProtocol,
    std::chrono::steady_clock::time_point connectStart,
    std::chrono::milliseconds connectTimeout,
    std::shared_ptr<Publisher> publishHandler,
    std::shared_ptr<Subscriber> subscribeHandler,
    const quic::TransportSettings& transportSettings) {
  if (!transport) {
    throw std::logic_error("QMUX transport is null or already used");
  }
  auto executor = co_await folly::coro::co_current_executor;
  if (negotiatedProtocol) {
    negotiatedProtocol_ = std::move(negotiatedProtocol);
  }

  // Calculate the remaining timeout budget.
  auto elapsedSoFar = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::steady_clock::now() - connectStart);
  auto qmuxConnectTimeout = connectTimeout > elapsedSoFar
      ? connectTimeout - elapsedSoFar
      : std::chrono::milliseconds(0);

  auto ts = transportSettings;
  ts.datagramConfig.enabled = true;

  // Hand off to QmuxConnector, which writes our QX_TRANSPORT_PARAMETERS,
  // awaits the peer's, and returns a fully-formed QmuxSession ready to start.
  qmuxSession_ = co_await folly::coro::co_withExecutor(
      executor,
      proxygen::qmux::QmuxConnector::connect(
          exec_,
          proxygen::qmux::WtDir::Client,
          qmuxParamsFromTransportSettings(ts),
          std::move(transport),
          qmuxConnectTimeout,
          qmuxSessionConfig_));
  qmuxSession_->start(qmuxSession_);

  transportConnectTime_ = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::steady_clock::now() - connectStart);

  completeSetupMoQSession(
      qmuxSession_,
      url_.getPath(),
      std::move(publishHandler),
      std::move(subscribeHandler));
  qmuxSession_->setHandler(moqSession_.get());
  co_await folly::coro::co_withExecutor(executor, awaitSetupComplete());
}

folly::AsyncTransport* MoQQmuxClientBase::getUnderlyingTransport() const {
  return qmuxSession_ ? qmuxSession_->getUnderlyingTransport() : nullptr;
}

folly::coro::movable_task<std::shared_ptr<quic::QuicClientTransport>>
MoQQmuxClientBase::connectQuic(
    std::chrono::milliseconds /*timeoutMs*/,
    std::shared_ptr<fizz::CertificateVerifier> /*verifier*/,
    const std::vector<std::string>& /*alpns*/,
    const quic::TransportSettings& /*transportSettings*/) {
  LOG(FATAL) << "QMUX clients do not use QUIC transport";
}

MoQAdoptedQmuxClient::MoQAdoptedQmuxClient(
    std::shared_ptr<MoQExecutor> exec,
    proxygen::URL url,
    std::unique_ptr<proxygen::qmux::QmuxTransport> transport,
    std::optional<std::string> negotiatedProtocol)
    : MoQQmuxClientBase(std::move(exec), std::move(url)),
      transport_(std::move(transport)),
      adoptedProtocol_(std::move(negotiatedProtocol)) {}

folly::coro::movable_task<void> MoQAdoptedQmuxClient::setupMoQSession(
    std::chrono::milliseconds connectTimeout,
    std::chrono::milliseconds /*transactionTimeout*/,
    std::shared_ptr<Publisher> publishHandler,
    std::shared_ptr<Subscriber> subscribeHandler,
    const quic::TransportSettings& transportSettings,
    const std::vector<std::string>& /*alpns*/) {
  return setupOverTransport(
      std::move(transport_),
      std::move(adoptedProtocol_),
      std::chrono::steady_clock::now(),
      connectTimeout,
      std::move(publishHandler),
      std::move(subscribeHandler),
      transportSettings);
}

} // namespace moxygen
