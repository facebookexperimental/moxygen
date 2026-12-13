/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "moxygen/MoQQmuxServer.h"
#include "moxygen/MoQRelaySession.h"
#include "moxygen/MoQServer.h"
#include "moxygen/QmuxUtils.h"
#include "moxygen/relay/MoQRelay.h"

#include <folly/init/Init.h>
#include <folly/io/async/AsyncSignalHandler.h>
#include <folly/io/async/ScopedEventBaseThread.h>
#include <signal.h>
#include <memory>
#include <vector>

using namespace proxygen;

DEFINE_string(cert, "", "Cert path");
DEFINE_string(key, "", "Key path");
DEFINE_string(endpoint, "/moq-relay", "End point");
DEFINE_int32(port, 9668, "Relay Server Port");
DEFINE_bool(enable_cache, true, "Enable relay cache");
DEFINE_bool(
    insecure,
    false,
    "Use insecure verifier (skip certificate validation)");
DEFINE_string(
    versions,
    "",
    "Comma-separated MoQ draft versions (e.g. \"16,18\"). Empty = all supported.");
DEFINE_int32(
    max_cached_tracks,
    100,
    "Maximum number of cached tracks (0 to disable caching)");
DEFINE_int32(
    max_cached_groups_per_track,
    3,
    "Maximum groups per track in cache");
DEFINE_bool(
    quic,
    true,
    "Listen on QUIC/WebTransport (UDP). May be combined with --qmux for "
    "dual-stack.");
DEFINE_bool(
    qmux,
    false,
    "Listen on QMUX-on-TCP (TLS via Fizz is mandatory). May be combined with "
    "--quic for dual-stack.");
DEFINE_bool(
    rank_oldest_first_groups,
    false,
    "Order oldest-first subgroups by each group's first appearance on the "
    "session instead of the low 14 bits of its group ID");

namespace {
using namespace moxygen;

// The sessions the relay has taken, which SIGUSR1 sends a GOAWAY. Only the
// worker event base touches it.
class SessionList {
 public:
  void add(const std::shared_ptr<MoQSession>& session) {
    std::erase_if(sessions_, [](const auto& weak) { return weak.expired(); });
    sessions_.push_back(session);
  }

  // Sends each session still open a GOAWAY with no new URI, and returns how
  // many it sent.
  size_t goaway() {
    size_t sent = 0;
    for (const auto& weak : sessions_) {
      if (auto session = weak.lock()) {
        session->goaway(Goaway{});
        sent++;
      }
    }
    return sent;
  }

 private:
  std::vector<std::weak_ptr<MoQSession>> sessions_;
};

template <typename ServerBase>
class RelayServerImpl : public ServerBase {
 public:
  template <typename... BaseArgs>
  RelayServerImpl(
      std::shared_ptr<MoQRelay> relay,
      std::shared_ptr<SessionList> sessions,
      BaseArgs&&... baseArgs)
      : ServerBase(std::forward<BaseArgs>(baseArgs)...),
        relay_(std::move(relay)),
        sessions_(std::move(sessions)) {}

  void onNewSession(std::shared_ptr<MoQSession> clientSession) override {
    sessions_->add(clientSession);
    auto settings = clientSession->getMoqSettings();
    settings.rankOldestFirstGroups = FLAGS_rank_oldest_first_groups;
    clientSession->setMoqSettings(settings);
    auto handler = MoQRelay::makeSessionHandler(relay_);
    clientSession->setPublishHandler(handler);
    clientSession->setSubscribeHandler(handler);
  }

 protected:
  std::shared_ptr<MoQSession> createSession(
      folly::MaybeManagedPtr<proxygen::WebTransport> wt,
      uint64_t negotiatedVersion,
      std::shared_ptr<MoQExecutor> executor) override {
    return std::make_shared<MoQRelaySession>(
        folly::MaybeManagedPtr<proxygen::WebTransport>(std::move(wt)),
        negotiatedVersion,
        *this,
        std::move(executor));
  }

 private:
  std::shared_ptr<MoQRelay> relay_;
  std::shared_ptr<SessionList> sessions_;
};

using MoQRelayQuicServer = RelayServerImpl<MoQServer>;
using MoQRelayQmuxServer = RelayServerImpl<MoQQmuxServer>;

} // namespace

int main(int argc, char* argv[]) {
  folly::Init init(&argc, &argv, true);
  XLOG_IF(FATAL, !FLAGS_quic && !FLAGS_qmux)
      << "At least one of --quic or --qmux must be enabled";

  auto relay = std::make_shared<MoQRelay>(
      FLAGS_max_cached_tracks, FLAGS_max_cached_groups_per_track);
  auto sessions = std::make_shared<SessionList>();

  folly::EventBase evb;
  std::shared_ptr<MoQRelayQuicServer> quicServer;
  std::shared_ptr<MoQRelayQmuxServer> qmuxServer;
  std::vector<std::shared_ptr<MoQServerBase>> servers;

  if (FLAGS_quic) {
    std::vector<std::string> alpns = {"h3"};
    auto moqt = getMoqtProtocols(FLAGS_versions, true);
    alpns.insert(alpns.end(), moqt.begin(), moqt.end());
    auto fizzContext = FLAGS_insecure
        ? quic::samples::createFizzServerContextWithInsecureDefault(
              alpns,
              fizz::server::ClientAuthMode::None,
              "" /* cert */,
              "" /* key */)
        : quic::samples::createFizzServerContext(
              alpns,
              fizz::server::ClientAuthMode::Optional,
              FLAGS_cert,
              FLAGS_key);
    auto ts = MoQServer::defaultTransportSettings();
    ts.orderedReadCallbacks = true;
    ts.advertisedReliableResetStreamSupport = true;
    quicServer = std::make_shared<MoQRelayQuicServer>(
        relay,
        sessions,
        std::move(fizzContext),
        FLAGS_endpoint,
        MoQServer::Options{.transportSettings = ts});
    servers.push_back(quicServer);
  }

  if (FLAGS_qmux) {
    // QMUX runs straight on TCP+TLS — no WebTransport-over-HTTP/3, so the
    // ALPN list is just the MoQ versions (no "h3").
    auto qmuxAlpns = getMoqtProtocols(FLAGS_versions, true);
    auto fizzContext = FLAGS_insecure
        ? quic::samples::createFizzServerContextWithInsecureDefault(
              qmuxAlpns,
              fizz::server::ClientAuthMode::None,
              "" /* cert */,
              "" /* key */)
        : quic::samples::createFizzServerContext(
              qmuxAlpns,
              fizz::server::ClientAuthMode::Optional,
              FLAGS_cert,
              FLAGS_key);
    MoQRelayQmuxServer::Config config;
    config.selfTransportParams =
        qmuxParamsFromTransportSettings(quic::TransportSettings{});
    qmuxServer = std::make_shared<MoQRelayQmuxServer>(
        relay,
        sessions,
        FLAGS_endpoint,
        std::move(fizzContext),
        std::move(config));
    servers.push_back(qmuxServer);
  }

  // MoQRelay is single-threaded; share one worker EB across both stacks.
  folly::ScopedEventBaseThread worker("MoQRelayWorker");
  std::vector<folly::EventBase*> workerEvbs{worker.getEventBase()};
  folly::SocketAddress addr("::", FLAGS_port);
  if (quicServer) {
    quicServer->start(addr, workerEvbs);
  }
  if (qmuxServer) {
    qmuxServer->start(addr, workerEvbs);
  }

  struct SigHandler : public folly::AsyncSignalHandler {
    SigHandler(folly::EventBase* evb, std::function<void()> fn)
        : folly::AsyncSignalHandler(evb), fn_(std::move(fn)) {
      registerSignalHandler(SIGTERM);
      registerSignalHandler(SIGINT);
    }
    void signalReceived(int /*signum*/) noexcept override {
      unregisterSignalHandler(SIGTERM);
      unregisterSignalHandler(SIGINT);
      fn_();
    }
    std::function<void()> fn_;
  } sigHandler(&evb, [&] {
    XLOG(INFO) << "Caught signal, stopping relay server";
    for (auto& server : servers) {
      server->stop();
    }
    evb.terminateLoopSoon();
  });

  // SIGUSR1 sends every open session a GOAWAY, on the worker event base that
  // runs them.
  struct GoawayHandler : public folly::AsyncSignalHandler {
    GoawayHandler(folly::EventBase* evb, std::function<void()> fn)
        : folly::AsyncSignalHandler(evb), fn_(std::move(fn)) {
      registerSignalHandler(SIGUSR1);
    }
    void signalReceived(int /*signum*/) noexcept override {
      fn_();
    }
    std::function<void()> fn_;
  } goawayHandler(&evb, [&] {
    worker.getEventBase()->runInEventBaseThread([sessions] {
      auto sent = sessions->goaway();
      XLOG(INFO) << "Caught SIGUSR1, sent GOAWAY to " << sent << " sessions";
    });
  });
  evb.loopForever();
  return 0;
}
