/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <folly/coro/Task.h>
#include <proxygen/lib/http/webtransport/QuicWebTransport.h>
#include <proxygen/lib/utils/URL.h>
#include <moxygen/MoQClientBase.h>

namespace moxygen {

class MoQClient : public MoQClientBase {
 public:
  MoQClient(
      std::shared_ptr<MoQExecutor> exec,
      proxygen::URL url,
      std::shared_ptr<fizz::CertificateVerifier> verifier = nullptr,
      bool useQuicWtSession = false)
      : MoQClientBase(std::move(exec), std::move(url), std::move(verifier)),
        useQuicWtSession_(useQuicWtSession) {}

  MoQClient(
      std::shared_ptr<MoQExecutor> exec,
      proxygen::URL url,
      SessionFactory sessionFactory,
      std::shared_ptr<fizz::CertificateVerifier> verifier = nullptr,
      bool useQuicWtSession = false)
      : MoQClientBase(
            std::move(exec),
            std::move(url),
            std::move(sessionFactory),
            std::move(verifier)),
        useQuicWtSession_(useQuicWtSession) {}

  ~MoQClient() override;

 protected:
  folly::coro::movable_task<std::shared_ptr<quic::QuicClientTransport>>
  connectQuic(
      std::chrono::milliseconds timeoutMs,
      std::shared_ptr<fizz::CertificateVerifier> verifier,
      const std::vector<std::string>& alpns,
      const quic::TransportSettings& transportSettings) override;

  // Uses the older QuicWebTransport unless useQuicWtSession was requested.
  folly::MaybeManagedPtr<proxygen::WebTransport> wrapQuicTransport(
      std::shared_ptr<quic::QuicClientTransport> quicClient) override;

  void setWebTransportHandler(proxygen::WebTransportHandler* handler) override;

  std::shared_ptr<proxygen::QuicWebTransport> quicWebTransport_;

 private:
  bool useQuicWtSession_{false};
};

} // namespace moxygen
