/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <folly/coro/Sleep.h>
#include <folly/logging/xlog.h>
#include <quic/state/TransportSettings.h>
#include <moxygen/MoQClient.h>
#include <moxygen/MoQClientBase.h>
#include <moxygen/MoQRelaySession.h>

namespace moxygen {

class MoQRelayClient {
 public:
  explicit MoQRelayClient(std::unique_ptr<MoQClientBase> moqClient)
      : moqClient_(std::move(moqClient)) {}

  // Convenience constructor for QUIC transport with relay session
  MoQRelayClient(
      std::shared_ptr<MoQExecutor> exec,
      proxygen::URL url,
      std::shared_ptr<fizz::CertificateVerifier> verifier = nullptr)
      : moqClient_(
            std::make_unique<MoQClient>(
                std::move(exec),
                std::move(url),
                MoQRelaySession::createRelaySessionFactory(),
                std::move(verifier))) {}

  void setLogger(std::shared_ptr<MLogger> logger) {
    if (moqClient_ && logger) {
      moqClient_->setLogger(logger);
    }
  }

  folly::coro::movable_task<void> setup(
      std::shared_ptr<Publisher> publisher,
      std::shared_ptr<Subscriber> subscriber,
      std::chrono::milliseconds connectTimeout = std::chrono::seconds(5),
      std::chrono::milliseconds transactionTimeout = std::chrono::seconds(60),
      const quic::TransportSettings& transportSettings =
          quic::TransportSettings(),
      const std::vector<std::string>& alpns = {}) {
    co_await moqClient_->setupMoQSession(
        connectTimeout,
        transactionTimeout,
        std::move(publisher),
        std::move(subscriber),
        transportSettings,
        alpns);
  }

  folly::coro::movable_task<void> connectAndSendSetup(
      std::shared_ptr<Publisher> publisher,
      std::shared_ptr<Subscriber> subscriber,
      std::chrono::milliseconds connectTimeout = std::chrono::seconds(5),
      std::chrono::milliseconds transactionTimeout = std::chrono::seconds(60),
      const quic::TransportSettings& transportSettings =
          quic::TransportSettings(),
      const std::vector<std::string>& alpns = {}) {
    co_await moqClient_->connectAndSendSetup(
        connectTimeout,
        transactionTimeout,
        std::move(publisher),
        std::move(subscriber),
        transportSettings,
        alpns);
  }

  folly::coro::movable_task<Setup> awaitSetupComplete() {
    return moqClient_->awaitSetupComplete();
  }

  folly::coro::movable_task<void> run(
      std::shared_ptr<Publisher> publisher,
      std::vector<TrackNamespace> namespaces) {
    try {
      bool isPublisher = bool(publisher);
      // could parallelize
      if (!moqClient_->moqSession_) {
        XLOG(ERR) << "Session is dead now #sad";
        co_return;
      }
      for (auto& ns : namespaces) {
        PublishNamespace pubNs;
        pubNs.trackNamespace = std::move(ns);
        auto res = co_await moqClient_->moqSession_->publishNamespace(
            std::move(pubNs));
        if (!res) {
          XLOG(ERR) << "PublishNamespaceError reqID="
                    << res.error().requestID.value
                    << " code=" << folly::to_underlying(res.error().errorCode)
                    << " reason=" << res.error().reasonPhrase;
        } else {
          publishNamespaceHandles_.emplace_back(std::move(res.value()));
        }
      }
      if (isPublisher) {
        auto cancelToken = moqClient_->moqSession_->getCancelToken();
        while (moqClient_->moqSession_) {
          co_await folly::coro::co_withCancellation(
              cancelToken, folly::coro::sleep(std::chrono::seconds(30)));
          if (!moqClient_->moqSession_) {
            break;
          }
          PublishNamespace pubNs;
          pubNs.trackNamespace.trackNamespace.emplace_back("ping");
          auto handle =
              co_await moqClient_->moqSession_->publishNamespace(pubNs);
          if (handle.hasError()) {
            break;
          }
          handle.value()->publishNamespaceDone();
        }
      }
    } catch (const std::exception& ex) {
      XLOG(ERR) << folly::exceptionStr(ex);
      co_return;
    }
  }

  std::shared_ptr<MoQSession> getSession() const {
    return moqClient_ ? moqClient_->moqSession_ : nullptr;
  }

  MoQExecutor* getEventBase() const {
    return moqClient_->getEventBase().get();
  }

  void shutdown() {
    for (auto& handle : publishNamespaceHandles_) {
      if (handle) {
        handle->publishNamespaceDone();
      }
    }
    publishNamespaceHandles_.clear();
    // Flush mLogs before closing the session, since closeSession() does not
    // trigger onSessionEnd callback (where logs would normally be flushed)
    if (moqClient_ && moqClient_->logger_) {
      moqClient_->logger_->outputLogs();
    }
    moqClient_.reset();
  }

 private:
  std::unique_ptr<MoQClientBase> moqClient_;
  std::vector<std::shared_ptr<Subscriber::PublishNamespaceHandle>>
      publishNamespaceHandles_;
};

} // namespace moxygen
