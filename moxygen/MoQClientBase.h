/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <fizz/protocol/CertificateVerifier.h>
#include <folly/coro/Promise.h>
#include <proxygen/lib/http/webtransport/QuicWtSession.h>
#include <proxygen/lib/http/webtransport/WebTransport.h>
#include <proxygen/lib/utils/URL.h>
#include <quic/client/QuicClientTransport.h>
#include <quic/fizz/client/handshake/QuicPskCache.h>
#include <quic/state/TransportSettings.h>
#include <moxygen/MoQEarlyDataHandler.h>
#include <moxygen/MoQSession.h>
#include <moxygen/mlog/MLogger.h>
#include <functional>
#include <memory>
#include <vector>

namespace fizz::client {
class CertManager;
} // namespace fizz::client

namespace moxygen {

const std::string kDefaultClientFilePath = "./mlog_client.txt";

class Subscriber;

class MoQClientBase {
 public:
  using SessionFactory = std::function<std::shared_ptr<MoQSession>(
      folly::MaybeManagedPtr<proxygen::WebTransport>,
      uint64_t /* negotiatedVersion */,
      std::shared_ptr<MoQExecutor>)>;

  MoQClientBase(
      std::shared_ptr<MoQExecutor> exec,
      proxygen::URL url,
      std::shared_ptr<fizz::CertificateVerifier> verifier = nullptr)
      : exec_(std::move(exec)),
        url_(std::move(url)),
        sessionFactory_(defaultSessionFactory()),
        verifier_(std::move(verifier)) {}

  MoQClientBase(
      std::shared_ptr<MoQExecutor> exec,
      proxygen::URL url,
      SessionFactory sessionFactory,
      std::shared_ptr<fizz::CertificateVerifier> verifier = nullptr)
      : exec_(std::move(exec)),
        url_(std::move(url)),
        sessionFactory_(std::move(sessionFactory)),
        verifier_(std::move(verifier)) {}

  virtual ~MoQClientBase() {
    if (moqSession_) {
      moqSession_->close(SessionCloseErrorCode::NO_ERROR);
      moqSession_.reset();
    }
    if (quicWtSession_) {
      quicWtSession_->setHandler(nullptr);
    }
  }

  std::shared_ptr<MoQExecutor> getEventBase() {
    return exec_;
  }

  std::chrono::milliseconds getTransportConnectTime() {
    return transportConnectTime_;
  }

  std::chrono::milliseconds getMoQHandshakeTime() {
    return moqHandshakeTime_;
  }

  // True once a QUIC transport is established. False for transports that are
  // not QUIC at all, such as QMUX, and before the connect completes. Lets a
  // client report the transport a session actually ended up on rather than the
  // one its config asked for.
  [[nodiscard]] bool hasQuicTransport() const {
    return getQuicSocket() != nullptr;
  }

  // True when the session runs over a QuicWtSession rather than the older
  // QuicWebTransport path.
  [[nodiscard]] bool usesQuicWtSession() const {
    return quicWtSession_ != nullptr;
  }

  // Empty until the transport negotiates one, and for transports that do not
  // negotiate a protocol at all. Exposed so clients can report which ALPN a
  // session actually ended up on.
  [[nodiscard]] const std::optional<std::string>& getNegotiatedProtocol()
      const {
    return negotiatedProtocol_;
  }

  [[nodiscard]] quic::
      Expected<quic::QuicSocketLite::FlowControlState, quic::LocalErrorCode>
      getConnectionFlowControl() const {
    if (const auto* quicSocket = getQuicSocket()) {
      return quicSocket->getConnectionFlowControl();
    }
    return quic::make_unexpected(quic::LocalErrorCode::CONNECTION_CLOSED);
  }

  [[nodiscard]] std::optional<quic::TransportInfo> getTransportInfo() const {
    if (const auto* quicSocket = getQuicSocket()) {
      return quicSocket->getTransportInfo();
    }
    return std::nullopt;
  }

  // Largest datagram payload the connection can send right now, or 0 when
  // there is no QUIC transport or the peer does not support datagrams.
  [[nodiscard]] uint16_t getDatagramSizeLimit() const {
    if (const auto* quicSocket = getQuicSocket()) {
      return quicSocket->getDatagramSizeLimit();
    }
    return 0;
  }

  std::shared_ptr<MoQSession> moqSession_;
  virtual folly::coro::Task<void> setupMoQSession(
      std::chrono::milliseconds connect_timeout,
      std::chrono::milliseconds transaction_timeout,
      std::shared_ptr<Publisher> publishHandler,
      std::shared_ptr<Subscriber> subscribeHandler,
      const quic::TransportSettings& transportSettings,
      const std::vector<std::string>& alpns = {});

  // Phase 1: Connect QUIC, create session, send CLIENT_SETUP.
  // After this, moqSession_ is available for sending early requests.
  folly::coro::Task<void> connectAndSendSetup(
      std::chrono::milliseconds connect_timeout,
      std::chrono::milliseconds transaction_timeout,
      std::shared_ptr<Publisher> publishHandler,
      std::shared_ptr<Subscriber> subscribeHandler,
      const quic::TransportSettings& transportSettings,
      const std::vector<std::string>& alpns = {});

  // Phase 2: Await SERVER_SETUP, update earlyDataHandler params.
  folly::coro::Task<Setup> awaitSetupComplete();

  void setLogger(const std::shared_ptr<MLogger>& logger);

  // Adopt an already-connected transport instead of dialling one. When set,
  // session setup skips connectQuic() entirely, so the caller decides how the
  // connection is established -- racing QUIC against a fallback, reusing a
  // pooled transport, or anything else. Call before setupMoQSession().
  //
  // Ownership transfers to this client, which closes the transport when it is
  // destroyed, exactly as if it had dialled the connection itself.
  void setTransport(std::shared_ptr<quic::QuicClientTransport> transport) {
    adoptedTransport_ = std::move(transport);
  }

  void setPskCache(std::shared_ptr<quic::QuicPskCache> pskCache) {
    pskCache_ = std::move(pskCache);
  }

  void setEarlyDataHandler(MoQEarlyDataHandler* handler) {
    earlyDataHandler_ = handler;
  }

  // The certificates offered to a server that asks for one, over QUIC or
  // WebTransport. Call before setupMoQSession().
  void setClientCertificates(
      std::shared_ptr<fizz::client::CertManager> certificates) {
    clientCertificates_ = std::move(certificates);
  }

  // Added to every session this client creates. Call before setupMoQSession().
  void addExtension(std::shared_ptr<MoQExtension> extension) {
    extensions_.push_back(std::move(extension));
  }

  void goaway(const Goaway& goaway);
  std::shared_ptr<MLogger> logger_ = nullptr;

 protected:
  virtual folly::coro::Task<std::shared_ptr<quic::QuicClientTransport>>
  connectQuic(
      std::chrono::milliseconds timeoutMs,
      std::shared_ptr<fizz::CertificateVerifier> verifier,
      const std::vector<std::string>& alpns,
      const quic::TransportSettings& transportSettings) = 0;

  virtual std::shared_ptr<MoQSession> createSession(
      folly::MaybeManagedPtr<proxygen::WebTransport> wt,
      uint64_t negotiatedVersion);

  // Wraps the connected QUIC transport in the WebTransport the session runs
  // over. The default is a QuicWtSession.
  virtual folly::MaybeManagedPtr<proxygen::WebTransport> wrapQuicTransport(
      std::shared_ptr<quic::QuicClientTransport> quicClient);

  // Points the transport made by wrapQuicTransport() at the new session.
  virtual void setWebTransportHandler(proxygen::WebTransportHandler* handler);

  static SessionFactory defaultSessionFactory();

  void completeSetupMoQSession(
      folly::MaybeManagedPtr<proxygen::WebTransport> wt,
      const std::optional<std::string>& pathParam,
      std::shared_ptr<Publisher> publishHandler,
      std::shared_ptr<Subscriber> subscribeHandler);
  Setup getClientSetup(const std::optional<std::string>& path);

  std::shared_ptr<MoQExecutor> exec_;
  proxygen::URL url_;
  SessionFactory sessionFactory_;
  std::shared_ptr<proxygen::QuicWtSession> quicWtSession_;
  std::optional<std::string> negotiatedProtocol_;
  std::shared_ptr<fizz::CertificateVerifier> verifier_;
  std::shared_ptr<quic::QuicPskCache> pskCache_;
  MoQEarlyDataHandler* earlyDataHandler_{nullptr};
  std::shared_ptr<fizz::client::CertManager> clientCertificates_;
  // Non-null when the caller supplied a connected transport; consumed by the
  // first session setup.
  std::shared_ptr<quic::QuicClientTransport> adoptedTransport_;
  std::vector<std::shared_ptr<MoQExtension>> extensions_;
  std::chrono::milliseconds transportConnectTime_{0};
  std::chrono::milliseconds moqHandshakeTime_{0};

  const quic::QuicSocket* getQuicSocket() const {
    return quicSocket_.lock().get();
  }

 private:
  // temporary, remove weak_ptr when migration to QuicWtSession is complete
  std::weak_ptr<const quic::QuicClientTransport> quicSocket_;
};

} // namespace moxygen
