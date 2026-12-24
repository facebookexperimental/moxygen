/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <moxygen/MoQWebTransportClient.h>

#include <folly/String.h>
#include <proxygen/lib/http/HQConnector.h>
#include <proxygen/lib/http/session/QuicProtocolInfo.h>
#include <proxygen/lib/http/webtransport/HTTPWebTransport.h>
#include <quic/common/address/QuicSocketAddressBridge.h>

namespace {

// mvfst's default connection flow control window. The receive window does not
// grow, so a session receives at most about this much data per RTT.
constexpr uint64_t kWtInitialMaxData = 1024 * 1024;
constexpr uint64_t kWtInitialMaxStreams = 100;

// Extended CONNECT has to wait for the server's SETTINGS, so the session is
// handed over once they arrive.
class ConnectCallback : public proxygen::HQConnector::Callback,
                        public proxygen::HTTPSessionBase::InfoCallback {
 public:
  ConnectCallback() = default;
  ConnectCallback(const ConnectCallback&) = delete;
  ConnectCallback& operator=(const ConnectCallback&) = delete;
  ConnectCallback(ConnectCallback&&) = delete;
  ConnectCallback& operator=(ConnectCallback&&) = delete;
  ~ConnectCallback() override {
    if (session_) {
      session_->setInfoCallback(nullptr);
    }
  }

  void connectSuccess(proxygen::HQUpstreamSession* session) override {
    XLOG(DBG1) << __func__;
    session_ = session;
    session->setInfoCallback(this);
    if (session->supportsWebTransport()) {
      settingsReceived();
    }
  }
  void connectError(const quic::QuicErrorCode& ex) override {
    XLOG(DBG1) << __func__;
    sessionContract.first.setException(std::runtime_error(quic::toString(ex)));
  }

  void onSettings(
      const proxygen::HTTPSessionBase&,
      const proxygen::SettingsList&) override {
    settingsReceived();
  }
  void onDestroy(const proxygen::HTTPSessionBase&) override {
    session_ = nullptr;
    if (!sessionContract.first.isFulfilled()) {
      sessionContract.first.setException(
          std::runtime_error("H3 connection closed before SETTINGS"));
    }
  }

  std::pair<
      folly::coro::Promise<proxygen::HQUpstreamSession*>,
      folly::coro::Future<proxygen::HQUpstreamSession*>>
      sessionContract{
          folly::coro::makePromiseContract<proxygen::HQUpstreamSession*>()};

  bool sessionAlive() const {
    return session_ != nullptr;
  }

 private:
  void settingsReceived() {
    if (!sessionContract.first.isFulfilled()) {
      sessionContract.first.setValue(session_);
    }
  }

  proxygen::HQUpstreamSession* session_{nullptr};
};

folly::coro::movable_task<proxygen::HQUpstreamSession*>
connectH3WithWebtransport(
    moxygen::MoQFollyExecutorImpl* exec,
    const folly::SocketAddress& address,
    const std::string& serverName,
    std::chrono::milliseconds connect_timeout,
    std::chrono::milliseconds transaction_timeout,
    std::shared_ptr<fizz::CertificateVerifier> verifier,
    std::shared_ptr<fizz::client::CertManager> clientCertificates,
    const quic::TransportSettings& transportSettings) {
  XLOG(DBG1) << __func__;
  auto g =
      folly::makeGuard([func = __func__] { XLOG(DBG1) << "exit " << func; });
  ConnectCallback connectCb;
  proxygen::HQConnector hqConnector(&connectCb, transaction_timeout);
  auto ts = transportSettings;
  ts.datagramConfig.enabled = true;
  ts.advertisedReliableResetStreamSupport = true;
  ts.maxServerRecvPacketsPerLoop = 10;
  hqConnector.setTransportSettings(ts);
  hqConnector.setSupportedQuicVersions({quic::QuicVersion::QUIC_V1});
  auto fizzContext = std::make_shared<fizz::client::FizzClientContext>();
  fizzContext->setSupportedAlpns({"h3"});
  if (clientCertificates) {
    fizzContext->setClientCertManager(std::move(clientCertificates));
  }
  hqConnector.setH3Settings(
      {{proxygen::SettingsId::ENABLE_CONNECT_PROTOCOL, 1},
       {proxygen::SettingsId::_HQ_DATAGRAM, 1},
       {proxygen::SettingsId::_HQ_DATAGRAM_RFC, 1},
       {proxygen::SettingsId::ENABLE_WEBTRANSPORT, 1},
       {proxygen::SettingsId::H3_WT_ENABLED, 1},
       {proxygen::SettingsId::WT_INITIAL_MAX_DATA, kWtInitialMaxData},
       {proxygen::SettingsId::WT_INITIAL_MAX_STREAMS_UNI, kWtInitialMaxStreams},
       {proxygen::SettingsId::WT_INITIAL_MAX_STREAMS_BIDI,
        kWtInitialMaxStreams}});
  hqConnector.connect(
      exec->getBackingEventBase(),
      folly::none,
      address,
      std::move(fizzContext),
      verifier,
      connect_timeout,
      folly::emptySocketOptionMap,
      serverName);
  auto session =
      co_await co_awaitTry(std::move(connectCb.sessionContract.second));
  if (session.hasException()) {
    XLOG(ERR) << session.exception().what();
    co_yield folly::coro::co_error(session.exception());
  }
  // The session can be destroyed before this coroutine resumes.
  if (!connectCb.sessionAlive()) {
    co_yield folly::coro::co_error(
        std::runtime_error("H3 connection closed after SETTINGS"));
  }
  co_return session.value();
}
} // namespace

namespace moxygen {

// The HqWtSession owns this handler and the MoQ session holds the HqWtSession,
// so the handler holds the session weakly.
class MoQWebTransportClient::WtHandler final
    : public proxygen::WebTransportHandler {
 public:
  explicit WtHandler(std::shared_ptr<WtState> state)
      : state_(std::move(state)) {}

  void onWebTransportSession(
      std::shared_ptr<proxygen::WebTransport> wt) noexcept override {
    state_->wt = wt;
  }
  void onNewUniStream(
      proxygen::WebTransport::StreamReadHandle* handle) noexcept override {
    if (auto session = state_->session.lock()) {
      session->onNewUniStream(handle);
    }
  }
  void onNewBidiStream(
      proxygen::WebTransport::BidiStreamHandle handle) noexcept override {
    if (auto session = state_->session.lock()) {
      session->onNewBidiStream(handle);
    }
  }
  void onDatagrams(
      std::vector<std::unique_ptr<folly::IOBuf>> datagrams) noexcept override {
    if (auto session = state_->session.lock()) {
      session->onDatagrams(std::move(datagrams));
    }
  }
  void onSessionEnd(folly::Optional<uint32_t> error) noexcept override {
    auto session = state_->session.lock();
    state_->session.reset();
    if (session) {
      session->onSessionEnd(error);
    }
  }
  void onSessionDrain() noexcept override {
    if (auto session = state_->session.lock()) {
      session->onSessionDrain();
    }
  }

 private:
  std::shared_ptr<WtState> state_;
};

folly::coro::movable_task<void> MoQWebTransportClient::setupMoQSession(
    std::chrono::milliseconds connect_timeout,
    std::chrono::milliseconds transaction_timeout,
    std::shared_ptr<Publisher> publishHandler,
    std::shared_ptr<Subscriber> subscribeHandler,
    const quic::TransportSettings& transportSettings,
    const std::vector<std::string>& alpns) noexcept {
  std::vector<std::string> wtProtocols =
      alpns.empty() ? getDefaultMoqtProtocols(false) : alpns;
  XLOG(DBG1) << "MoQWebTransportClient: WT ALPNs: "
             << folly::join(", ", wtProtocols);

  // Establish H3 connection
  auto target = connectTarget_
      ? *connectTarget_
      : ConnectTarget{
            folly::SocketAddress(
                url_.getHost(), url_.getPort(), true), // blocking DNS
            url_.getHost()};
  auto session = co_await connectH3WithWebtransport(
      exec_->getTypedExecutor<MoQFollyExecutorImpl>(),
      target.address,
      target.serverName,
      connect_timeout,
      transaction_timeout,
      verifier_,
      clientCertificates_,
      transportSettings);

  if (logger_) {
    auto quicInfo = session->getQuicInfo();
    if (quicInfo) {
      if (quicInfo->clientConnectionId) {
        logger_->setSrcCid(*quicInfo->clientConnectionId);
      }
      if (quicInfo->serverConnectionId) {
        logger_->setDcid(*quicInfo->serverConnectionId);
      }
    }
    logger_->setLocalAddress(
        quic::toFollySocketAddress(session->getLocalAddress()));
    logger_->setPeerAddress(
        quic::toFollySocketAddress(session->getPeerAddress()));
  }

  // Establish WebTransport session
  proxygen::HQSession::DestructorGuard dg(session);
  auto respFuture = session->sendWebTransportRequest(
      proxygen::HTTPWebTransport::makeConnectRequest(
          url_.getHostAndPortOmitDefault(),
          url_.makeRelativeURL(),
          wtProtocols),
      std::make_unique<WtHandler>(wtState_));
  auto resp = co_await folly::coro::co_awaitTry(std::move(respFuture));
  // One WebTransport session per QUIC connection: the connection closes when
  // the CONNECT stream ends.
  session->drain();
  if (resp.hasException()) {
    XLOG(ERR) << resp.exception().what();
    co_yield folly::coro::co_error(resp.exception());
  }
  if ((*resp)->getStatusCode() != 200) {
    co_yield folly::coro::co_error(
        std::runtime_error(
            fmt::format("Non-200 response: {0}", (*resp)->getStatusCode())));
  }

  // Read negotiated MoQT protocol from WT-Protocol header
  auto protocolResult = proxygen::HTTPWebTransport::getWTProtocol(**resp);
  if (protocolResult.hasValue()) {
    negotiatedProtocol_ = protocolResult.value();
    XLOG(DBG1) << "WebTransport client: Negotiated protocol: "
               << *negotiatedProtocol_;
  } else {
    // completeSetupMoQSession refuses the session without a protocol.
    XLOG(WARN) << "WebTransport: No WT-Protocol header in response";
  }

  auto wt = wtState_->wt.lock();
  if (!wt) {
    co_yield folly::coro::co_error(
        std::runtime_error("WebTransport session ended before setup"));
  }
  completeSetupMoQSession(
      std::move(wt),
      std::nullopt,
      std::move(publishHandler),
      std::move(subscribeHandler));
  co_await awaitSetupComplete();
}

std::shared_ptr<MoQSession> MoQWebTransportClient::createSession(
    folly::MaybeManagedPtr<proxygen::WebTransport> wt,
    uint64_t negotiatedVersion) {
  auto session = MoQClient::createSession(std::move(wt), negotiatedVersion);
  wtState_->session = session;
  return session;
}

} // namespace moxygen
