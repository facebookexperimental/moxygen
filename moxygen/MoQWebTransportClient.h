/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <folly/SocketAddress.h>
#include <moxygen/MoQClient.h>
#include <moxygen/events/MoQFollyExecutorImpl.h>
#include <memory>
#include <optional>
#include <string>

namespace moxygen {

class MoQWebTransportClient : public MoQClient {
 public:
  MoQWebTransportClient(
      std::shared_ptr<MoQFollyExecutorImpl> exec,
      proxygen::URL url,
      std::shared_ptr<fizz::CertificateVerifier> verifier = nullptr)
      : MoQClient(std::move(exec), std::move(url), std::move(verifier)) {}

  MoQWebTransportClient(
      std::shared_ptr<MoQFollyExecutorImpl> exec,
      proxygen::URL url,
      SessionFactory sessionFactory,
      std::shared_ptr<fizz::CertificateVerifier> verifier = nullptr)
      : MoQClient(
            std::move(exec),
            std::move(url),
            std::move(sessionFactory),
            std::move(verifier)) {}

  // Dials this address with this TLS server name in place of the URL host.
  // Call before setupMoQSession().
  void setConnectAddress(folly::SocketAddress address, std::string serverName) {
    connectTarget_ = ConnectTarget{std::move(address), std::move(serverName)};
  }

  folly::coro::movable_task<void> setupMoQSession(
      std::chrono::milliseconds connect_timeout,
      std::chrono::milliseconds transaction_timeout,
      std::shared_ptr<Publisher> publishHandler,
      std::shared_ptr<Subscriber> subscribeHandler,
      const quic::TransportSettings& transportSettings,
      const std::vector<std::string>& alpns = {}) noexcept override;

 protected:
  std::shared_ptr<MoQSession> createSession(
      folly::MaybeManagedPtr<proxygen::WebTransport> wt,
      uint64_t negotiatedVersion) override;

 private:
  // Shared by this client and the handler it gives the HqWtSession.
  struct WtState {
    std::weak_ptr<proxygen::WebTransport> wt;
    std::weak_ptr<MoQSession> session;
  };
  class WtHandler;

  struct ConnectTarget {
    folly::SocketAddress address;
    std::string serverName;
  };

  std::shared_ptr<WtState> wtState_{std::make_shared<WtState>()};
  std::optional<ConnectTarget> connectTarget_;
};

inline std::unique_ptr<MoQClient> makeMoQClient(
    std::shared_ptr<MoQFollyExecutorImpl> exec,
    proxygen::URL url,
    bool useQuic) {
  return useQuic
      ? std::make_unique<MoQClient>(exec, std::move(url))
      : std::make_unique<MoQWebTransportClient>(exec, std::move(url));
}

} // namespace moxygen
