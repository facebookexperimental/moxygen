/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <fizz/protocol/CertificateVerifier.h>
#include <folly/SocketAddress.h>
#include <folly/coro/Task.h>
#include <folly/io/SocketOptionMap.h>
#include <folly/io/async/EventBase.h>
#include <quic/state/TransportSettings.h>

namespace fizz::client {
class CertManager;
} // namespace fizz::client

namespace quic {
class QuicClientTransport;
class QuicPskCache;
class EarlyDataAppParamsHandler;
class FizzClientQuicHandshakeContext;
} // namespace quic

namespace moxygen {

class QuicConnector {
 public:
  static folly::coro::movable_task<std::shared_ptr<quic::QuicClientTransport>>
  connectQuic(
      folly::EventBase* eventBase,
      folly::SocketAddress connectAddr,
      std::chrono::milliseconds timeoutMs,
      std::shared_ptr<fizz::CertificateVerifier> verifier,
      const std::vector<std::string>& alpns,
      const quic::TransportSettings& transportSettings,
      std::shared_ptr<quic::QuicPskCache> pskCache = nullptr,
      const std::string& hostname = "",
      quic::EarlyDataAppParamsHandler* earlyDataHandler = nullptr,
      std::shared_ptr<fizz::client::CertManager> clientCertificates = nullptr);

  // The supplied context owns certificate verification, ALPN and PSK policy.
  static folly::coro::movable_task<std::shared_ptr<quic::QuicClientTransport>>
  connectQuicWithContext(
      folly::EventBase* eventBase,
      folly::SocketAddress connectAddr,
      std::chrono::milliseconds timeoutMs,
      std::shared_ptr<quic::FizzClientQuicHandshakeContext> handshakeContext,
      const quic::TransportSettings& transportSettings,
      const std::string& hostname = "",
      folly::SocketOptionMap socketOptions = {});
};

} // namespace moxygen
