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

// WebTransportImpl never grants more credit, so the initial limits have to last
// the whole session. This is the largest value a SETTINGS varint can hold.
constexpr uint64_t kUnlimitedWtCredit = (1ULL << 62) - 1;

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
  // Establish an H3 connection
  class ConnectCallback : public proxygen::HQConnector::Callback {
   public:
    ~ConnectCallback() override = default;
    void connectSuccess(proxygen::HQUpstreamSession* session) override {
      XLOG(DBG1) << __func__;
      sessionContract.first.setValue(session);
    }
    void connectError(const quic::QuicErrorCode& ex) override {
      XLOG(DBG1) << __func__;
      sessionContract.first.setException(
          std::runtime_error(quic::toString(ex)));
    }

    std::pair<
        folly::coro::Promise<proxygen::HQUpstreamSession*>,
        folly::coro::Future<proxygen::HQUpstreamSession*>>
        sessionContract{
            folly::coro::makePromiseContract<proxygen::HQUpstreamSession*>()};
  };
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
       {proxygen::SettingsId::WT_INITIAL_MAX_DATA, kUnlimitedWtCredit},
       {proxygen::SettingsId::WT_INITIAL_MAX_STREAMS_UNI, kUnlimitedWtCredit},
       {proxygen::SettingsId::WT_INITIAL_MAX_STREAMS_BIDI,
        kUnlimitedWtCredit}});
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
  co_return session.value();
}
} // namespace

namespace moxygen {
folly::coro::movable_task<void> MoQWebTransportClient::setupMoQSession(
    std::chrono::milliseconds connect_timeout,
    std::chrono::milliseconds transaction_timeout,
    std::shared_ptr<Publisher> publishHandler,
    std::shared_ptr<Subscriber> subscribeHandler,
    const quic::TransportSettings& transportSettings,
    const std::vector<std::string>& alpns) noexcept {
  proxygen::WebTransport* wt = nullptr;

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
  auto txn = session->newTransaction(&httpHandler_);
  txn->sendHeaders(
      proxygen::HTTPWebTransport::makeConnectRequest(
          url_.getHostAndPortOmitDefault(),
          url_.makeRelativeURL(),
          wtProtocols));
  auto wtTry = co_await co_awaitTry(std::move(httpHandler_.wtContract.second));
  if (wtTry.hasException()) {
    XLOG(ERR) << wtTry.exception().what();
    co_yield folly::coro::co_error(wtTry.exception());
  }
  session->drain();
  wt = wtTry.value();

  completeSetupMoQSession(
      wt, std::nullopt, std::move(publishHandler), std::move(subscribeHandler));
  co_await awaitSetupComplete();
}

void MoQWebTransportClient::HTTPHandler::onHeadersComplete(
    std::unique_ptr<proxygen::HTTPMessage> resp) noexcept {
  if (resp->getStatusCode() != 200) {
    txn_->sendAbort();
    wtContract.first.setException(
        std::runtime_error(
            fmt::format("Non-200 response: {0}", resp->getStatusCode())));
    return;
  }

  // Read negotiated MoQT protocol from WT-Protocol header
  auto protocolResult = proxygen::HTTPWebTransport::getWTProtocol(*resp);
  if (protocolResult.hasValue()) {
    client_.negotiatedProtocol_ = protocolResult.value();
    XLOG(DBG1) << "WebTransport client: Negotiated protocol: "
               << *client_.negotiatedProtocol_;
  } else {
    // completeSetupMoQSession refuses the session without a protocol.
    XLOG(WARN) << "WebTransport: No WT-Protocol header in response";
  }

  auto wt = txn_->getWebTransport();
  if (!wt) {
    XLOG(ERR) << "Failed to get web transport, exiting";
    txn_->sendAbort();
    return;
  }
  wtContract.first.setValue(wt);
}

void MoQWebTransportClient::HTTPHandler::onError(
    const proxygen::HTTPException& ex) noexcept {
  XLOG(DBG1) << __func__;
  if (!wtContract.first.isFulfilled()) {
    wtContract.first.setException(
        std::runtime_error(
            fmt::format(
                "Error setting up WebTransport: {0}",
                folly::exceptionStr(ex))));
    return;
  }
  // the moq session has been torn down...
  XLOG(ERR) << folly::exceptionStr(ex);
  if (moqSession_) {
    moqSession_->onSessionEnd(folly::none);
  }
}

} // namespace moxygen
