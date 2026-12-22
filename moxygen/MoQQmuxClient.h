/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <proxygen/lib/transport/qmux/QmuxSession.h>
#include <proxygen/lib/transport/qmux/QmuxTransport.h>
#include <moxygen/MoQClientBase.h>

namespace folly {
class AsyncTransport;
}

namespace moxygen {

struct QmuxTransportConnectResult {
  std::unique_ptr<proxygen::qmux::QmuxTransport> transport;
  std::optional<std::string> negotiatedProtocol;
};

class QmuxTransportFactory {
 public:
  virtual ~QmuxTransportFactory() = default;

  virtual folly::coro::movable_task<QmuxTransportConnectResult>
  createQmuxTransport(
      const proxygen::URL& url,
      std::chrono::milliseconds connectTimeout,
      const std::vector<std::string>& alpns) = 0;
};

// MoQ client that runs the MoQ session over a QMUX-on-TCP transport instead
// of QUIC.  The base WebTransport surface that MoQSession programs against is
// satisfied by QmuxSession (which is-a WebTransport via WtSessionBase), so no
// changes to MoQSession itself are required.
//
// This base runs the session over a connected transport; subclasses decide
// where that transport comes from.
class MoQQmuxClientBase : public MoQClientBase {
 public:
  ~MoQQmuxClientBase() override;

  // Call before setupMoQSession() to override the default QMUX settings.
  void setQmuxSessionConfig(proxygen::qmux::QmuxSession::Config config) {
    qmuxSessionConfig_ = config;
  }

  // Returns the underlying byte-stream transport carrying the QMUX session, or
  // nullptr when the transport does not expose a folly::AsyncTransport.
  folly::AsyncTransport* getUnderlyingTransport() const;

 protected:
  MoQQmuxClientBase(std::shared_ptr<MoQExecutor> exec, proxygen::URL url)
      : MoQClientBase(std::move(exec), std::move(url)) {}

  MoQQmuxClientBase(
      std::shared_ptr<MoQExecutor> exec,
      proxygen::URL url,
      SessionFactory sessionFactory)
      : MoQClientBase(
            std::move(exec),
            std::move(url),
            std::move(sessionFactory)) {}

  // Runs the QMUX handshake and then MoQ SETUP over `transport`.
  // `connectTimeout` is the whole connect budget, counted from `connectStart`.
  // A null `transport` fails the returned Task with std::logic_error.
  folly::coro::movable_task<void> setupOverTransport(
      std::unique_ptr<proxygen::qmux::QmuxTransport> transport,
      std::optional<std::string> negotiatedProtocol,
      std::chrono::steady_clock::time_point connectStart,
      std::chrono::milliseconds connectTimeout,
      std::shared_ptr<Publisher> publishHandler,
      std::shared_ptr<Subscriber> subscribeHandler,
      const quic::TransportSettings& transportSettings);

  // QMUX has no QUIC connection. The base class uses connectQuic() only from
  // its default setupMoQSession(), which every QMUX client overrides; this
  // implementation exists solely to satisfy the pure-virtual contract.
  folly::coro::movable_task<std::shared_ptr<quic::QuicClientTransport>>
  connectQuic(
      std::chrono::milliseconds timeoutMs,
      std::shared_ptr<fizz::CertificateVerifier> verifier,
      const std::vector<std::string>& alpns,
      const quic::TransportSettings& transportSettings) override;

 private:
  proxygen::qmux::QmuxSession::Config qmuxSessionConfig_{};
  proxygen::qmux::QmuxSession::Ptr qmuxSession_;
};

// QMUX client that dials its transport through a QmuxTransportFactory, unless
// one has been adopted with setQmuxTransport().
class MoQQmuxClient : public MoQQmuxClientBase {
 public:
  MoQQmuxClient(
      std::shared_ptr<MoQExecutor> exec,
      proxygen::URL url,
      std::shared_ptr<QmuxTransportFactory> transportFactory);

  // Overload that lets the caller install a custom session factory, e.g.
  // MoQRelaySession::createRelaySessionFactory() to enable publishNamespace /
  // subscribeNamespace on the resulting session. Mirrors the corresponding
  // overload on MoQClient.
  MoQQmuxClient(
      std::shared_ptr<MoQExecutor> exec,
      proxygen::URL url,
      SessionFactory sessionFactory,
      std::shared_ptr<QmuxTransportFactory> transportFactory);

  // Adopts an already-connected byte-stream transport instead of dialling
  // one. `negotiatedProtocol` is the ALPN the caller's handshake settled on,
  // which QMUX needs to pick the MoQ draft. Call before setupMoQSession().
  //
  // The QUIC-side equivalent is MoQClientBase::setTransport(); this is a
  // separate name because the transports are unrelated types. A client that
  // only ever adopts can be a MoQAdoptedQmuxClient instead.
  void setQmuxTransport(
      std::unique_ptr<proxygen::qmux::QmuxTransport> transport,
      std::optional<std::string> negotiatedProtocol = std::nullopt) {
    adoptedTransport_ = std::move(transport);
    adoptedProtocol_ = std::move(negotiatedProtocol);
  }

  folly::coro::movable_task<void> setupMoQSession(
      std::chrono::milliseconds connectTimeout,
      std::chrono::milliseconds transactionTimeout,
      std::shared_ptr<Publisher> publishHandler,
      std::shared_ptr<Subscriber> subscribeHandler,
      const quic::TransportSettings& transportSettings,
      const std::vector<std::string>& alpns = {}) override;

 private:
  std::shared_ptr<QmuxTransportFactory> transportFactory_;
  // Non-null when the caller supplied a connected transport; consumed by the
  // first session setup.
  std::unique_ptr<proxygen::qmux::QmuxTransport> adoptedTransport_;
  std::optional<std::string> adoptedProtocol_;
};

// QMUX client over a transport the caller has already connected, e.g. the TCP
// leg that won a QUIC/TCP race. It never dials, and its transport is consumed
// by the first setupMoQSession(). With a null transport, or on a later call,
// setupMoQSession() fails its Task with std::logic_error.
class MoQAdoptedQmuxClient final : public MoQQmuxClientBase {
 public:
  // `negotiatedProtocol` is the ALPN the caller's handshake settled on, which
  // QMUX needs to pick the MoQ draft.
  MoQAdoptedQmuxClient(
      std::shared_ptr<MoQExecutor> exec,
      proxygen::URL url,
      std::unique_ptr<proxygen::qmux::QmuxTransport> transport,
      std::optional<std::string> negotiatedProtocol = std::nullopt);

  folly::coro::movable_task<void> setupMoQSession(
      std::chrono::milliseconds connectTimeout,
      std::chrono::milliseconds transactionTimeout,
      std::shared_ptr<Publisher> publishHandler,
      std::shared_ptr<Subscriber> subscribeHandler,
      const quic::TransportSettings& transportSettings,
      const std::vector<std::string>& alpns = {}) override;

 private:
  std::unique_ptr<proxygen::qmux::QmuxTransport> transport_;
  std::optional<std::string> adoptedProtocol_;
};

} // namespace moxygen
