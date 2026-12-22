/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

// A standalone MoQProxy in front of upstream servers, e.g. moqtest_server, so
// the moqtest conformance suite can run through it, or switch test origins.

#include "moxygen/MoQRelaySession.h"
#include "moxygen/MoQServer.h"
#include "moxygen/MoQVersions.h"
#include "moxygen/events/MoQFollyExecutorImpl.h"
#include "moxygen/facebook/lane_manager/PtmSwitchingPolicy.h"
#include "moxygen/lane_manager/MoQLaneRouter.h"
#include "moxygen/lane_manager/SwitchingSet.h"
#include "moxygen/proxy/MoQProxy.h"
#include "moxygen/samples/util/Utils.h"
#include "moxygen/util/InsecureVerifierDangerousDoNotUseInProduction.h"
#include "moxygen/util/SignalHandler.h"

#include <fizz/backend/openssl/certificate/CertUtils.h>
#include <fizz/client/CertManager.h>
#include <fmt/format.h>
#include <folly/FileUtil.h>
#include <folly/String.h>
#include <folly/coro/SharedPromise.h>
#include <folly/init/Init.h>
#include <folly/io/async/ScopedEventBaseThread.h>
#include <folly/synchronization/Baton.h>
#include <proxygen/facebook/lib/ptm/base/PTMConfigStore.h>
#include <proxygen/facebook/lib/ptm/base/PTMSharedStateProd.h>
#include <proxygen/httpserver/samples/hq/FizzContext.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>
#include <algorithm>
#include <chrono>
#include <csignal>
#include <iostream>
#include <optional>
#include <thread>
#include <utility>
#include <vector>

DEFINE_string(cert, "", "Cert path");
DEFINE_string(key, "", "Key path");
DEFINE_string(endpoint, "/moq-proxy", "End point");
DEFINE_int32(port, 9670, "Proxy server port");
DEFINE_string(bind_address, "::", "Proxy listener address");
DEFINE_bool(
    insecure,
    false,
    "Serve a self-signed certificate and skip upstream certificate validation");
DEFINE_string(
    versions,
    "",
    "Comma-separated MoQ draft versions (e.g. \"14,16\"). Empty = all supported.");
DEFINE_string(
    upstream_url,
    "",
    "Comma-separated URLs of the upstream servers, in routing order "
    "(required)");
DEFINE_bool(
    lane_manager_ptm,
    false,
    "Choose lanes with the ABR module PTM installs on each connection");
DEFINE_string(
    lane_manager_ptm_config,
    "",
    "Local PTM JSON profile for standalone ABR testing");
DEFINE_bool(
    lane_manager_catalog_init_only,
    false,
    "Client has compatible initial decoder setup from catalog");
DEFINE_bool(
    lane_manager_describe_lanes,
    false,
    "Name the lane on the virtual track's SUBSCRIBE_OK and on the first object "
    "of every subgroup");
DEFINE_string(
    lane_manager_wire_prefix,
    "file",
    "Client-facing namespace prefix");
DEFINE_string(
    lane_manager_virtual_track,
    "video--abr-video",
    "Virtual video track name");
DEFINE_string(
    lane_manager_namespace,
    "demo",
    "Broadcast name for the prototype file_ssts/<name>/video subscription");
DEFINE_string(
    lane_manager_initial_lane,
    "video1",
    "Initial physical lane for virtual video");
DEFINE_string(
    lane_manager_abr_module_name,
    "",
    "Installed PTM ABR module name; empty uses the unnamed module");
DEFINE_string(
    upstream_transport,
    "h3wt",
    "Upstream transport: 'quic', 'h3wt' or 'qmux'");
DEFINE_string(
    upstream_cert,
    "",
    "Certificate chain (PEM) presented to upstream servers that ask for a "
    "client certificate; needs --upstream_key and a quic or h3wt upstream");
DEFINE_string(
    upstream_key,
    "",
    "Private key (PEM) of --upstream_cert; may name the same file");
DEFINE_int32(upstream_connect_timeout_ms, 1000, "Upstream connect timeout");
DEFINE_int32(
    upstream_retry_ms,
    1000,
    "How long an upstream whose connect failed is passed over");
DEFINE_int32(
    upstream_idle_timeout_ms,
    0,
    "Upstream QUIC idle timeout; 0 keeps the transport's default");
DEFINE_bool(
    upstream_keepalive,
    false,
    "Keep quiet upstream QUIC connections alive within their idle timeout");
DEFINE_int32(
    upstream_transaction_timeout_ms,
    120000,
    "Upstream transaction timeout");
DEFINE_uint64(
    max_groups_per_track,
    3,
    "Newest groups cached per track; 0 sends every joining FETCH upstream");
DEFINE_uint64(max_cache_bytes, 10 * 1024 * 1024, "Shared cache byte budget");
DEFINE_int32(
    cache_completion_wait_ms,
    100,
    "How long a join waits for open streams to complete its range");
DEFINE_int32(
    drain_timeout_ms,
    0,
    "On SIGTERM, send downstream sessions a GOAWAY, with this timeout on draft "
    "18 and later, and wait up to it, and the sessions' drain flush timeout "
    "after it, for them to leave before closing; 0 closes at once");
DEFINE_int32(
    replay_stall_timeout_ms,
    5000,
    "Reset a local replay that has no accepted write for this long");
DEFINE_bool(
    lane_manager,
    false,
    "Serve <name>--abr-video and <name>--abr-audio from the broadcast's lanes");
DEFINE_int32(
    lane_max_wait_ms,
    100,
    "How long a switch may hold the live lane's group for the target's; 0 "
    "never holds");

namespace {
using namespace moxygen;

// Gives every track one upstream's session, connected when first needed and
// reconnected after it closes. The proxy tries one of these per upstream, in
// routing order, and moves on to the next when one fails. So for
// --upstream_retry_ms after a connect failed, this one fails at once. A session
// that received a GOAWAY refuses new SUBSCRIBEs, on draft 18 and later, which
// moves tracks on as a pool's health checks mark a draining server down.
class ClientUpstreamProvider : public MoQUpstreamProvider {
 public:
  ClientUpstreamProvider(
      std::shared_ptr<MoQFollyExecutorImpl> executor,
      proxygen::URL url,
      samples::TransportType transport,
      std::shared_ptr<fizz::client::CertManager> certificates)
      : executor_(std::move(executor)),
        url_(std::move(url)),
        transport_(transport),
        certificates_(std::move(certificates)) {}

  folly::coro::movable_task<MoQUpstreamSessionResult> getSession(
      const FullTrackName&,
      const TrackRequestParameters&,
      bool) override {
    const auto& cancelled = co_await folly::coro::co_current_cancellation_token;
    while (!shutdown_ && !cancelled.isCancellationRequested()) {
      if (open()) {
        co_return client_->moqSession_;
      }
      if (std::chrono::steady_clock::now() < retryAt_) {
        co_return failure("its last connect failed");
      }
      if (connecting_) {
        // Waits for the connect another track started, then looks again.
        co_await folly::coro::co_awaitTry(connecting_->getFuture());
        continue;
      }
      if (!co_await connect()) {
        co_return failure("its connect failed");
      }
    }
    co_return failure(
        shutdown_ ? "the proxy is shutting down"
                  : "cancelled while connecting");
  }

  // Closes the upstream session; call on the worker before it stops.
  void shutdown() {
    shutdown_ = true;
    client_.reset();
  }

 private:
  bool open() const {
    return client_ && client_->moqSession_ && !client_->moqSession_->isClosed();
  }

  MoQUpstreamSessionResult failure(std::string_view why) const {
    return folly::makeUnexpected(
        MoQUpstreamProviderError{fmt::format("{}: {}", url_.getUrl(), why)});
  }

  // Whether it connected. A connect that failed, unless cancelled, holds off
  // the next for --upstream_retry_ms.
  folly::coro::movable_task<bool> connect() {
    connecting_.emplace();
    auto client = co_await makeClient();
    const auto& cancelled = co_await folly::coro::co_current_cancellation_token;
    const bool connected = client && !shutdown_;
    if (connected) {
      client_ = std::move(client);
    } else if (!client && !cancelled.isCancellationRequested()) {
      retryAt_ = std::chrono::steady_clock::now() +
          std::chrono::milliseconds(FLAGS_upstream_retry_ms);
    }
    std::exchange(connecting_, std::nullopt)->setValue();
    co_return connected;
  }

  folly::coro::movable_task<std::unique_ptr<MoQClientBase>> makeClient() {
    // Named locals: gcc 11 mishandles temporaries in a co_await expression.
    quic::TransportSettings transportSettings;
    if (FLAGS_upstream_idle_timeout_ms > 0) {
      transportSettings.idleTimeout =
          std::chrono::milliseconds(FLAGS_upstream_idle_timeout_ms);
    }
    transportSettings.enableKeepalive = FLAGS_upstream_keepalive;
    const auto alpns = getMoqtProtocols(FLAGS_versions, true);
    std::shared_ptr<fizz::CertificateVerifier> verifier;
    if (FLAGS_insecure) {
      verifier = std::make_shared<
          test::InsecureVerifierDangerousDoNotUseInProduction>();
    }
    auto client = samples::makeRelayClientTransport(
        executor_, url_, std::move(verifier), transport_);
    if (!client) {
      co_return nullptr;
    }
    if (certificates_) {
      client->setClientCertificates(certificates_);
    }
    auto setup = co_await folly::coro::co_awaitTry(client->setupMoQSession(
        std::chrono::milliseconds(FLAGS_upstream_connect_timeout_ms),
        std::chrono::milliseconds(FLAGS_upstream_transaction_timeout_ms),
        /*publishHandler=*/nullptr,
        /*subscribeHandler=*/nullptr,
        transportSettings,
        alpns));
    if (setup.hasException() || !client->moqSession_) {
      XLOG(ERR) << "Upstream setup failed for " << url_.getUrl() << ": "
                << (setup.hasException() ? setup.exception().what()
                                         : "no session");
      co_return nullptr;
    }
    co_return client;
  }

  std::shared_ptr<MoQFollyExecutorImpl> executor_;
  proxygen::URL url_;
  samples::TransportType transport_;
  std::shared_ptr<fizz::client::CertManager> certificates_;
  std::unique_ptr<MoQClientBase> client_;
  std::optional<folly::coro::SharedPromise<void>> connecting_;
  std::chrono::steady_clock::time_point retryAt_;
  bool shutdown_{false};
};

class ConfiguredStartPolicy : public lane_manager::SwitchingPolicy {
 public:
  explicit ConfiguredStartPolicy(std::string lane) : lane_(std::move(lane)) {}

  std::string initialLane(const lane_manager::SwitchingSet& set) override {
    if (set.lanes.empty()) {
      return {};
    }
    return set.find(lane_) ? lane_ : set.lanes.front().trackName;
  }

  std::optional<lane_manager::SwitchPlan> select(
      const lane_manager::SwitchingSet& set,
      std::string_view liveLane,
      uint64_t,
      lane_manager::Clock::time_point,
      lane_manager::CurrentLaneState currentLaneState) override {
    if (!lane_manager::requiresReplacement(currentLaneState)) {
      return std::nullopt;
    }
    if (lane_ != liveLane && set.find(lane_)) {
      return lane_manager::SwitchPlan{.targetLane = lane_};
    }
    for (const auto& lane : set.lanes) {
      if (lane.trackName != liveLane) {
        return lane_manager::SwitchPlan{.targetLane = lane.trackName};
      }
    }
    return std::nullopt;
  }

 private:
  std::string lane_;
};

class StaticPtmSharedState final : public proxygen::PTMSharedStateProd {
 public:
  explicit StaticPtmSharedState(proxygen::PTMConfig config)
      : config_(std::move(config)) {}

  proxygen::PTMConfigStore& getConfigStore() override {
    return config_;
  }

 private:
  proxygen::PTMConfigStoreStatic config_;
};

std::shared_ptr<proxygen::PTMSharedState> loadPtmConfig(
    const std::string& path) {
  if (path.empty()) {
    return nullptr;
  }
  std::string json;
  XCHECK(folly::readFile(path.c_str(), json))
      << "Cannot read standalone PTM config " << path;
  try {
    proxygen::PTMConfig config;
    apache::thrift::SimpleJSONSerializer::deserialize(json, config);
    return std::make_shared<StaticPtmSharedState>(std::move(config));
  } catch (const std::exception& error) {
    XLOG(ERR) << "Cannot load standalone PTM config " << path << ": "
              << error.what();
    throw;
  }
}

class ProxySession final : public MoQRelaySession {
 public:
  using MoQRelaySession::MoQRelaySession;

  void setBandwidthProvider(
      std::shared_ptr<media_server::PtmBandwidthEstimateProvider> provider) {
    provider_ = std::move(provider);
  }

  [[nodiscard]] std::shared_ptr<media_server::PtmBandwidthEstimateProvider>
  takeBandwidthProvider() {
    return std::exchange(provider_, nullptr);
  }

 private:
  std::shared_ptr<media_server::PtmBandwidthEstimateProvider> provider_;
};

class ProxyServer : public MoQServer {
 public:
  // A null `policies` serves no virtual tracks.
  template <typename... BaseArgs>
  ProxyServer(
      std::shared_ptr<MoQProxy> proxy,
      lane_manager::MoQLaneRouter::PolicyFactory policies,
      std::shared_ptr<proxygen::PTMSharedState> ptmSharedState,
      bool ptmAbr,
      BaseArgs&&... baseArgs)
      : MoQServer(std::forward<BaseArgs>(baseArgs)...),
        proxy_(std::move(proxy)),
        policies_(std::move(policies)),
        ptmSharedState_(std::move(ptmSharedState)),
        ptmAbr_(ptmAbr) {}

  void onNewSession(std::shared_ptr<MoQSession> clientSession) override {
    std::erase_if(downstream_, [](const auto& downstream) {
      return downstream.session.expired();
    });
    downstream_.push_back({.session = clientSession});
    if (policies_) {
      if (ptmAbr_) {
        bindConfiguredManager(clientSession);
        return;
      }
      lane_manager::LaneManagerAbrOptions abr;
      abr.describeLanes = FLAGS_lane_manager_describe_lanes;
      clientSession->setPublishHandler(
          std::make_shared<lane_manager::MoQLaneRouter>(
              proxy_,
              policies_,
              std::chrono::milliseconds(FLAGS_lane_max_wait_ms),
              std::move(abr)));
    } else {
      clientSession->setPublishHandler(proxy_);
    }
    clientSession->setSubscribeHandler(proxy_);
  }

  folly::Try<Setup> onClientSetup(
      Setup clientSetup,
      const std::shared_ptr<MoQSession>& session) override {
    auto serverSetup =
        MoQServer::onClientSetup(std::move(clientSetup), session);
    if (serverSetup.hasValue()) {
      // Runs once the session has sent its SERVER_SETUP, so that a GOAWAY
      // follows it.
      session->getExecutor()->add([weakServer = weak_from_this(),
                                   weakSession = std::weak_ptr(session)] {
        auto server = weakServer.lock();
        auto session = weakSession.lock();
        if (server && session && !session->isClosed()) {
          static_cast<ProxyServer&>(*server).onSetupComplete(session);
        }
      });
    }
    return serverSetup;
  }

  // Asks every downstream session to move elsewhere within timeout, and each
  // still setting up to move within what is left of it once it has.
  void drain(std::chrono::milliseconds timeout) {
    drainDeadline_ = std::chrono::steady_clock::now() + timeout;
    for (const auto& downstream : downstream_) {
      auto session = downstream.session.lock();
      if (session && downstream.setUp) {
        sendDrainGoaway(*session);
      }
    }
  }

  // Counts sessions still setting up too, which a drain waits to send away.
  bool hasOpenDownstream() const {
    return std::ranges::any_of(downstream_, [](const auto& downstream) {
      auto session = downstream.session.lock();
      return session && !session->isClosed();
    });
  }

 protected:
  void onSessionTransportReady(
      const std::shared_ptr<MoQSession>& session,
      QuicTransportObservers& observers) override {
    if (!ptmAbr_) {
      return;
    }
    try {
      static_cast<ProxySession&>(*session).setBandwidthProvider(
          media_server::PtmBandwidthEstimateProvider::getOrCreate(
              observers, ptmSharedState_));
    } catch (const std::exception& error) {
      XLOG(ERR) << "LaneManager PTM setup failed: " << error.what();
    }
  }
  std::shared_ptr<MoQSession> createSession(
      folly::MaybeManagedPtr<proxygen::WebTransport> wt,
      uint64_t negotiatedVersion,
      std::shared_ptr<MoQExecutor> executor) override {
    return std::make_shared<ProxySession>(
        folly::MaybeManagedPtr<proxygen::WebTransport>(std::move(wt)),
        negotiatedVersion,
        *this,
        std::move(executor));
  }

 private:
  struct Downstream {
    std::weak_ptr<MoQSession> session;
    bool setUp{false};
  };

  void onSetupComplete(const std::shared_ptr<MoQSession>& session) {
    for (auto& downstream : downstream_) {
      if (downstream.session.lock() == session) {
        downstream.setUp = true;
      }
    }
    if (drainDeadline_) {
      sendDrainGoaway(*session);
    }
  }

  void sendDrainGoaway(MoQSession& session) const {
    // A GOAWAY timeout of 0 means none.
    const auto left = std::max<int64_t>(
        1,
        std::chrono::duration_cast<std::chrono::milliseconds>(
            *drainDeadline_ - std::chrono::steady_clock::now())
            .count());
    session.goaway(Goaway{.timeout = static_cast<uint64_t>(left)});
  }

  void bindConfiguredManager(const std::shared_ptr<MoQSession>& session) {
    const auto id = session->sessionId();
    auto provider =
        static_cast<ProxySession&>(*session).takeBandwidthProvider();
    const FullTrackName virtualTrack{
        TrackNamespace(
            {FLAGS_lane_manager_wire_prefix, FLAGS_lane_manager_namespace}),
        FLAGS_lane_manager_virtual_track};
    media_server::AbrPolicyFactory factory;
    try {
      factory = media_server::makePtmAbrPolicyFactory(
          provider, FLAGS_lane_manager_abr_module_name);
    } catch (const std::exception& error) {
      XLOG(ERR) << "[LaneManager-PTM] setup failed: " << error.what();
      factory = [](const media::abr::ClientStateProvider&) {
        return std::shared_ptr<media::abr::AbrPolicy>{};
      };
    }
    lane_manager::LaneManagerAbrOptions abr;
    abr.immutableCatalog = true;
    abr.initializationMode = FLAGS_lane_manager_catalog_init_only
        ? lane_manager::InitializationMode::PassThrough
        : lane_manager::InitializationMode::PrependCatalogInit;
    abr.describeLanes = FLAGS_lane_manager_describe_lanes;
    abr.onOutcome =
        [id](const FullTrackName&, const lane_manager::SwitchOutcome& outcome) {
          XLOG(INFO) << "[LaneManager-PTM-Switch] session=" << id
                     << " outcome=" << static_cast<int>(outcome.kind)
                     << " from=" << outcome.fromLane
                     << " to=" << outcome.targetLane
                     << " group=" << outcome.group;
        };
    lane_manager::MoQLaneRouter::RoutingOptions routing;
    routing.policyFactory =
        [factory = std::move(factory),
         virtualTrack,
         defaults = policies_,
         initial = FLAGS_lane_manager_initial_lane](
            const FullTrackName& track, RequestID, lane_manager::Role role)
        -> std::shared_ptr<lane_manager::SwitchingPolicy> {
      if (track != virtualTrack) {
        return defaults(role);
      }
      auto policy = factory([] { return media::abr::AbrClientState{}; });
      return policy ? std::make_shared<media_server::PtmSwitchingPolicy>(
                          std::move(policy), initial)
                    : nullptr;
    };
    routing.virtualVideoTrack = virtualTrack;
    routing.originNamespace =
        [wire = virtualTrack.trackNamespace,
         origin = TrackNamespace(
             std::vector<std::string>{"file", FLAGS_lane_manager_namespace})](
            const TrackNamespace& requested) {
          return requested == wire ? origin : requested;
        };
    auto router = std::make_shared<lane_manager::MoQLaneRouter>(
        proxy_,
        policies_,
        std::chrono::milliseconds(FLAGS_lane_max_wait_ms),
        std::move(abr),
        std::move(routing));
    std::shared_ptr<Publisher> publisher = router;
    session->setPublishHandler(std::move(publisher));
    session->setSubscribeHandler(proxy_);
  }

  std::shared_ptr<MoQProxy> proxy_;
  lane_manager::MoQLaneRouter::PolicyFactory policies_;
  std::vector<Downstream> downstream_;
  std::optional<std::chrono::steady_clock::time_point> drainDeadline_;
  std::shared_ptr<proxygen::PTMSharedState> ptmSharedState_;
  bool ptmAbr_{false};
};

// Drains the server, waiting up to timeout, and the sessions' drain flush
// after it, for its downstream sessions to close.
void drainDownstream(
    folly::EventBase& workerEvb,
    ProxyServer& server,
    std::chrono::milliseconds timeout) {
  constexpr std::chrono::milliseconds kPoll{50};
  XLOG(INFO) << "Draining for up to " << timeout.count() << "ms";
  workerEvb.runInEventBaseThreadAndWait([&] { server.drain(timeout); });
  const auto start = std::chrono::steady_clock::now();
  // A session still open at its GOAWAY timeout ends its requests, then waits
  // up to its drain flush timeout for the peer to have the replies.
  const auto deadline = start + timeout + MoQSettings{}.drainFlushTimeout;
  bool open = true;
  while (open && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(kPoll);
    workerEvb.runInEventBaseThreadAndWait(
        [&] { open = server.hasOpenDownstream(); });
  }
  const auto took = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::steady_clock::now() - start);
  if (open) {
    XLOG(WARN) << "Drain timed out with downstream sessions open";
  } else {
    XLOG(INFO) << "Drained in " << took.count() << "ms";
  }
}

void logJoinStats(const MoQProxyJoinStats& stats) {
  XLOG(INFO) << "Join stats: immediateHits=" << stats.immediateHits
             << " hitsAfterWait=" << stats.hitsAfterWait
             << " fallbacksMiss=" << stats.fallbacksMiss
             << " fallbacksWaitExpired=" << stats.fallbacksWaitExpired
             << " fallbacksPlanRejected=" << stats.fallbacksPlanRejected
             << " replayStallResets=" << stats.replayStallResets
             << " completionWaitTimeMs=" << stats.completionWaitTime.count();
}

std::vector<proxygen::URL> parseUpstreamUrls(
    const std::string& urls,
    samples::TransportType transport) {
  std::vector<std::string> specs;
  folly::split(',', urls, specs, /*ignoreEmpty=*/true);
  std::vector<proxygen::URL> parsed;
  for (const auto& spec : specs) {
    proxygen::URL url(std::string(folly::trimWhitespace(spec)));
    const bool validMoqt = transport == samples::TransportType::QUIC &&
        url.getScheme() == "moqt" && !url.getHost().empty();
    XLOG_IF(FATAL, (!url.isValid() || !url.hasHost()) && !validMoqt)
        << "Invalid URL in --upstream_url: " << spec;
    parsed.push_back(std::move(url));
  }
  XLOG_IF(FATAL, parsed.empty()) << "--upstream_url is required";
  return parsed;
}

// Null without --upstream_cert.
std::shared_ptr<fizz::client::CertManager> upstreamCertificates(
    samples::TransportType transport) {
  if (FLAGS_upstream_cert.empty() && FLAGS_upstream_key.empty()) {
    return nullptr;
  }
  XLOG_IF(FATAL, FLAGS_upstream_cert.empty() || FLAGS_upstream_key.empty())
      << "--upstream_cert and --upstream_key go together";
  XLOG_IF(FATAL, transport == samples::TransportType::QMUX)
      << "--upstream_cert needs --upstream_transport=quic or h3wt";
  std::string chain;
  XLOG_IF(FATAL, !folly::readFile(FLAGS_upstream_cert.c_str(), chain))
      << "Can't read --upstream_cert " << FLAGS_upstream_cert;
  std::string key;
  XLOG_IF(FATAL, !folly::readFile(FLAGS_upstream_key.c_str(), key))
      << "Can't read --upstream_key " << FLAGS_upstream_key;
  std::unique_ptr<fizz::SelfCert> certificate;
  fizz::Error err;
  FIZZ_THROW_ON_ERROR(
      fizz::openssl::CertUtils::makeSelfCert(
          certificate, err, std::move(chain), std::move(key)),
      err);
  auto certificates = std::make_shared<fizz::client::CertManager>();
  certificates->addCert(std::move(certificate));
  return certificates;
}

} // namespace

int main(int argc, char* argv[]) {
  folly::Init init(&argc, &argv, true);
  XLOG_IF(FATAL, FLAGS_upstream_idle_timeout_ms < 0)
      << "--upstream_idle_timeout_ms can't be negative";
  XLOG_IF(FATAL, FLAGS_upstream_retry_ms < 0)
      << "--upstream_retry_ms can't be negative";
  XLOG_IF(FATAL, FLAGS_drain_timeout_ms < 0)
      << "--drain_timeout_ms can't be negative";
  XCHECK(!FLAGS_lane_manager_ptm || FLAGS_lane_manager)
      << "--lane_manager_ptm requires --lane_manager";
  XCHECK(FLAGS_lane_manager_ptm_config.empty() || FLAGS_lane_manager_ptm)
      << "--lane_manager_ptm_config requires --lane_manager_ptm";
  auto ptmSharedState = loadPtmConfig(FLAGS_lane_manager_ptm_config);
  auto upstreamTransport =
      samples::parseTransportType(FLAGS_upstream_transport);
  XLOG_IF(FATAL, !upstreamTransport) << "Invalid --upstream_transport";
  auto upstreamUrls = parseUpstreamUrls(FLAGS_upstream_url, *upstreamTransport);
  const auto certificates = upstreamCertificates(*upstreamTransport);

  // MoQProxy is single-threaded, so one worker serves every session.
  folly::ScopedEventBaseThread worker("MoQProxyWorker");
  auto* workerEvbPtr = worker.getEventBase();
  XCHECK(workerEvbPtr);
  auto& workerEvb = *workerEvbPtr;
  auto executor = std::make_shared<MoQFollyExecutorImpl>(&workerEvb);
  std::vector<std::shared_ptr<ClientUpstreamProvider>> providers;
  for (auto& url : upstreamUrls) {
    providers.push_back(
        std::make_shared<ClientUpstreamProvider>(
            executor, std::move(url), *upstreamTransport, certificates));
  }
  auto proxy = MoQProxy::create(
      std::vector<std::shared_ptr<MoQUpstreamProvider>>(
          providers.begin(), providers.end()),
      MoQProxyOptions{
          .maxGroupsPerTrack = FLAGS_max_groups_per_track,
          .maxCacheBytes = FLAGS_max_cache_bytes,
          .cacheCompletionWait =
              std::chrono::milliseconds(FLAGS_cache_completion_wait_ms),
          .replayStallTimeout =
              std::chrono::milliseconds(FLAGS_replay_stall_timeout_ms)});

  std::vector<std::string> alpns = {"h3"};
  auto moqt = getMoqtProtocols(FLAGS_versions, true);
  alpns.insert(alpns.end(), moqt.begin(), moqt.end());
  auto fizzContext = FLAGS_insecure
      ? quic::samples::createFizzServerContextWithInsecureDefault(
            alpns, fizz::server::ClientAuthMode::None, "", "")
      : quic::samples::createFizzServerContext(
            alpns,
            fizz::server::ClientAuthMode::Optional,
            FLAGS_cert,
            FLAGS_key);
  auto ts = MoQServer::defaultTransportSettings();
  ts.orderedReadCallbacks = true;
  lane_manager::MoQLaneRouter::PolicyFactory policies;
  if (FLAGS_lane_manager) {
    policies = [](lane_manager::Role)
        -> std::shared_ptr<lane_manager::SwitchingPolicy> {
      return std::make_shared<ConfiguredStartPolicy>(
          FLAGS_lane_manager_initial_lane);
    };
  }
  auto server = std::make_shared<ProxyServer>(
      proxy,
      std::move(policies),
      std::move(ptmSharedState),
      FLAGS_lane_manager_ptm,
      std::move(fizzContext),
      FLAGS_endpoint,
      MoQServer::Options{.transportSettings = ts});
  server->start(
      folly::SocketAddress(FLAGS_bind_address, FLAGS_port), {&workerEvb});
  // Scripts wait for this line.
  std::cout << "ready port=" << server->getAddress().getPort() << std::endl;

  folly::EventBase evb;
  SignalHandler signalHandler(&evb, [&](int signum) {
    if (signum == SIGTERM && FLAGS_drain_timeout_ms > 0) {
      // A second signal stops the proxy at once.
      std::signal(SIGINT, SIG_DFL);
      std::signal(SIGTERM, SIG_DFL);
      drainDownstream(
          workerEvb,
          *server,
          std::chrono::milliseconds(FLAGS_drain_timeout_ms));
    }
    XLOG(INFO) << "Caught signal, stopping proxy server";
    workerEvb.runInEventBaseThreadAndWait([&proxy, &providers] {
      logJoinStats(proxy->joinStats());
      proxy->close();
      for (const auto& provider : providers) {
        provider->shutdown();
      }
    });
  });
  evb.loopForever();
  server->stop();
  // The proxy's tracks hold upstream sessions, whose transports must be
  // destroyed while the worker loop is still running.
  workerEvb.runInEventBaseThreadAndWait([&server, &proxy, &providers] {
    server.reset();
    proxy.reset();
    providers.clear();
  });
  // Closing QUIC connections finish on the worker loop; give them a moment
  // before it is destroyed.
  constexpr uint32_t kShutdownGraceMs = 1000;
  folly::Baton<> drained;
  workerEvb.runInEventBaseThread([&workerEvb, &drained] {
    workerEvb.runAfterDelay([&drained] { drained.post(); }, kShutdownGraceMs);
  });
  drained.wait();
  return 0;
}
