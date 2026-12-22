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

#include <proxygen/lib/http/session/HTTPTransaction.h>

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

  class HTTPHandler : public proxygen::HTTPTransactionHandler {
   public:
    explicit HTTPHandler(MoQWebTransportClient& client)
        : client_(client), moqSession_(client.moqSession_) {}
    ~HTTPHandler() override {
      if (txn_) {
        txn_->setHandler(nullptr);
      }
    }

    void setTransaction(proxygen::HTTPTransaction* txn) noexcept override {
      txn_ = txn;
    }
    void detachTransaction() noexcept override {
      txn_ = nullptr;
    }
    void onHeadersComplete(
        std::unique_ptr<proxygen::HTTPMessage> resp) noexcept override;

    void onBody(std::unique_ptr<folly::IOBuf>) noexcept override {}
    void onTrailers(std::unique_ptr<proxygen::HTTPHeaders>) noexcept override {}
    void onEgressPaused() noexcept override {}
    void onEgressResumed() noexcept override {}

    void onEOM() noexcept override {
      if (moqSession_) {
        moqSession_->onSessionEnd(folly::none);
      }
    }
    void onError(const proxygen::HTTPException& ex) noexcept override;
    void onWebTransportBidiStream(
        proxygen::HTTPCodec::StreamID,
        proxygen::WebTransport::BidiStreamHandle handle) noexcept override {
      if (moqSession_) {
        moqSession_->onNewBidiStream(std::move(handle));
      }
    }
    void onWebTransportUniStream(
        proxygen::HTTPCodec::StreamID,
        proxygen::WebTransport::StreamReadHandle* handle) noexcept override {
      if (moqSession_) {
        moqSession_->onNewUniStream(handle);
      }
    }
    void onDatagram(std::unique_ptr<folly::IOBuf> datagram) noexcept override {
      if (moqSession_) {
        moqSession_->onDatagram(std::move(datagram));
      }
    }

    MoQWebTransportClient& client_;
    std::shared_ptr<MoQSession>& moqSession_;
    proxygen::HTTPTransaction* txn_{nullptr};
    std::pair<
        folly::coro::Promise<proxygen::WebTransport*>,
        folly::coro::Future<proxygen::WebTransport*>>
        wtContract{folly::coro::makePromiseContract<proxygen::WebTransport*>()};
  };

 private:
  struct ConnectTarget {
    folly::SocketAddress address;
    std::string serverName;
  };

  HTTPHandler httpHandler_{*this};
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
