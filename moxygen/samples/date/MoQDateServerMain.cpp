/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <folly/coro/BlockingWait.h>
#include <folly/coro/Sleep.h>
#include <folly/executors/IOThreadPoolExecutor.h>
#include <folly/executors/thread_factory/NamedThreadFactory.h>
#include <folly/futures/ThreadWheelTimekeeper.h>
#include <folly/io/async/EventBaseManager.h>
#include <moxygen/MoQQmuxServer.h>
#include <moxygen/MoQServer.h>
#include <moxygen/events/MoQFollyExecutorImpl.h>
#include <moxygen/mlog/FileMLogger.h>
#include <moxygen/mlog/FileMLoggerFactory.h>
#include <moxygen/relay/MoQRelayClient.h>
#include <moxygen/samples/date/DatePublisher.h>
#include <moxygen/samples/util/Utils.h>
#include <moxygen/util/InsecureVerifierDangerousDoNotUseInProduction.h>
#include <moxygen/util/SignalHandler.h>

using namespace quic::samples;
using namespace proxygen;

DEFINE_string(relay_url, "", "Use specified relay");
DEFINE_int32(relay_connect_timeout, 1000, "Connect timeout (ms)");
DEFINE_int32(relay_transaction_timeout, 120, "Transaction timeout (s)");
DEFINE_string(cert, "", "Cert path");
DEFINE_string(key, "", "Key path");
DEFINE_int32(port, 9667, "Server Port");
DEFINE_string(
    mode,
    "spg",
    "Transmission mode for track: stream-per-group (spg), "
    "stream-per-object(spo), datagram");
DEFINE_bool(quic_transport, false, "Use raw QUIC transport");
DEFINE_bool(publish, false, "Send PUBLISH to subscriber");
DEFINE_string(ns, "moq-date", "Namespace for date track");
DEFINE_int32(
    interval_ms,
    1000,
    "Time between objects in ms. It must divide 60000 evenly. Each object's "
    "payload is its index in the minute");
DEFINE_string(
    versions,
    "",
    "Comma-separated MoQ draft versions (e.g. \"16,18\"). Empty = all supported.");
DEFINE_bool(
    insecure,
    false,
    "Use insecure verifier (skip certificate validation)");
DEFINE_string(mlog_path, "", "Path to mlog file");
DEFINE_bool(
    quic,
    true,
    "Listen on QUIC/WebTransport (UDP). May be combined with --qmux for "
    "dual-stack.");
DEFINE_bool(
    qmux,
    false,
    "Listen on QMUX-on-TCP (TLS via Fizz is mandatory). May be combined with "
    "--quic for dual-stack. --quic_transport still controls the relay-client "
    "transport when --relay_url is set.");

namespace {
using namespace moxygen;

template <typename ServerBase>
class DateServerImpl : public ServerBase {
 public:
  template <typename... BaseArgs>
  DateServerImpl(
      std::shared_ptr<DatePublisher> publisher,
      BaseArgs&&... baseArgs)
      : ServerBase(std::forward<BaseArgs>(baseArgs)...),
        publisher_(std::move(publisher)) {}

  void onNewSession(std::shared_ptr<MoQSession> clientSession) override {
    clientSession->setPublishHandler(publisher_);
  }

  void terminateClientSession(std::shared_ptr<MoQSession> session) override {
    XLOG(INFO) << __func__;
    publisher_->removeSubscriber(
        session->sessionId(), std::nullopt, "terminateClientSession");
  }

 private:
  std::shared_ptr<DatePublisher> publisher_;
};

using MoQDateServer = DateServerImpl<MoQServer>;
using MoQDateQmuxServer = DateServerImpl<MoQQmuxServer>;

std::unique_ptr<MoQRelayClient> createRelayClient(
    folly::EventBase* workerEvb,
    std::shared_ptr<DatePublisher> publisher,
    std::shared_ptr<MLoggerFactory> loggerFactory) {
  proxygen::URL url(FLAGS_relay_url);
  if (!url.isValid() || !url.hasHost()) {
    XLOG(ERR) << "Invalid url: " << FLAGS_relay_url;
    return nullptr;
  }

  auto moqEvb = std::make_shared<MoQFollyExecutorImpl>(workerEvb);

  auto verifier = FLAGS_insecure
      ? std::make_shared<
            moxygen::test::InsecureVerifierDangerousDoNotUseInProduction>()
      : nullptr;
  auto relayClient =
      std::make_unique<MoQRelayClient>(samples::makeRelayClientTransport(
          moqEvb,
          url,
          std::move(verifier),
          FLAGS_qmux                 ? samples::TransportType::QMUX
              : FLAGS_quic_transport ? samples::TransportType::QUIC
                                     : samples::TransportType::WEB_TRANSPORT));

  if (loggerFactory) {
    relayClient->setLogger(loggerFactory->createMLogger());
  }

  auto alpns = getMoqtProtocols(FLAGS_versions, true);

  folly::coro::blockingWait(
      co_withExecutor(
          workerEvb,
          relayClient->setup(
              /*publisher=*/publisher,
              /*subscriber=*/nullptr,
              std::chrono::milliseconds(FLAGS_relay_connect_timeout),
              std::chrono::seconds(FLAGS_relay_transaction_timeout),
              quic::TransportSettings(),
              alpns))
          .start());

  co_withExecutor(
      moqEvb.get(),
      relayClient->run(/*publisher=*/publisher,
                       {TrackNamespace(FLAGS_ns, "/")}))
      .start();

  if (FLAGS_publish) {
    co_withExecutor(
        workerEvb,
        publisher->callPublish(
            relayClient.get(), TrackNamespace(FLAGS_ns, "/"), 0, moqEvb))
        .start();
  }

  return relayClient;
}

} // namespace

int main(int argc, char* argv[]) {
  folly::Init init(&argc, &argv, true);
  XLOG_IF(FATAL, !FLAGS_quic && !FLAGS_qmux)
      << "At least one of --quic or --qmux must be enabled";

  // Parse mode
  DatePublisher::Mode mode;
  if (FLAGS_mode == "spg") {
    mode = DatePublisher::Mode::STREAM_PER_GROUP;
  } else if (FLAGS_mode == "spo") {
    mode = DatePublisher::Mode::STREAM_PER_OBJECT;
  } else if (FLAGS_mode == "datagram") {
    mode = DatePublisher::Mode::DATAGRAM;
  } else {
    XLOG(ERR) << "Invalid mode: " << FLAGS_mode;
    return 1;
  }

  if (FLAGS_interval_ms <= 0 || 60000 % FLAGS_interval_ms != 0) {
    XLOG(ERR) << "--interval_ms must divide 60000 evenly";
    return 1;
  }
  const std::chrono::milliseconds interval(FLAGS_interval_ms);

  // Create publisher
  auto publisher = std::make_shared<DatePublisher>(
      mode,
      FLAGS_ns,
      [] { return std::chrono::system_clock::now(); },
      interval);

  // Create logger factory if mlog path is specified
  std::shared_ptr<moxygen::FileMLoggerFactory> loggerFactory;
  if (!FLAGS_mlog_path.empty()) {
    loggerFactory = std::make_shared<moxygen::FileMLoggerFactory>(
        FLAGS_mlog_path, moxygen::VantagePoint::SERVER);
  }

  folly::EventBase evb;
  std::shared_ptr<MoQDateServer> quicServer;
  std::shared_ptr<MoQDateQmuxServer> qmuxServer;
  std::vector<std::shared_ptr<MoQServerBase>> servers;

  if (FLAGS_quic) {
    if (FLAGS_insecure) {
      quicServer = std::make_shared<MoQDateServer>(
          publisher,
          quic::samples::createFizzServerContextWithInsecureDefault(
              []() {
                std::vector<std::string> alpns = {"h3"};
                auto moqt = getMoqtProtocols(FLAGS_versions, true);
                alpns.insert(alpns.end(), moqt.begin(), moqt.end());
                return alpns;
              }(),
              fizz::server::ClientAuthMode::None,
              "" /* cert */,
              "" /* key */),
          "/moq-date");
    } else {
      quicServer = std::make_shared<MoQDateServer>(
          publisher, FLAGS_cert, FLAGS_key, "/moq-date");
    }
    servers.push_back(quicServer);
  }

  if (FLAGS_qmux) {
    auto qmuxAlpns = getMoqtProtocols(FLAGS_versions, true);
    auto fizzContext = FLAGS_insecure
        ? quic::samples::createFizzServerContextWithInsecureDefault(
              qmuxAlpns,
              fizz::server::ClientAuthMode::None,
              "" /* cert */,
              "" /* key */)
        : quic::samples::createFizzServerContext(
              qmuxAlpns,
              fizz::server::ClientAuthMode::None,
              FLAGS_cert,
              FLAGS_key);
    qmuxServer = std::make_shared<MoQDateQmuxServer>(
        publisher, "/moq-date", std::move(fizzContext));
    servers.push_back(qmuxServer);
  }

  for (auto& server : servers) {
    if (loggerFactory) {
      server->setMLoggerFactory(loggerFactory);
    }
  }

  // Outlives the worker, whose EB runs the session this owns.
  std::unique_ptr<MoQRelayClient> relayClient;

  // DatePublisher state is single-threaded; share one worker EB across stacks.
  // waitForAll: proxygen detaches this EB's WebTransport CONNECT stream only on
  // the delivery ack for the EOM that closing the relay session queues.
  folly::IOThreadPoolExecutor worker(
      1,
      std::make_shared<folly::NamedThreadFactory>("MoQDateWorker"),
      folly::EventBaseManager::get(),
      folly::IOThreadPoolExecutor::Options().setWaitForAll(true));
  auto* workerEvb = worker.getEventBase();
  std::vector<folly::EventBase*> workerEvbs{workerEvb};
  folly::SocketAddress addr("::", FLAGS_port);
  if (quicServer) {
    quicServer->start(addr, workerEvbs);
    quicServer->waitUntilInitialized();
  }
  if (qmuxServer) {
    qmuxServer->start(addr, workerEvbs);
  }

  // Create relay client if relay URL is specified
  if (!FLAGS_relay_url.empty()) {
    relayClient = createRelayClient(workerEvb, publisher, loggerFactory);
    if (!relayClient) {
      return 1;
    }
  }

  // Clock loop: runs on the main evb so the sleep continuation always targets
  // a live executor. tick() hops to the publisher's session evb for fan-out.
  // Each tick runs just after its interval starts, so the Largest Object that
  // a new subscriber sees is in the current interval.
  folly::CancellationSource cancelSrc;
  co_withExecutor(
      &evb,
      folly::coro::co_invoke(
          [&publisher, cancelSrc, &evb, interval]()
              -> folly::coro::movable_task<void> {
            folly::EventBaseThreadTimekeeper timekeeper(evb);
            // Small enough that each wakeup lands in its own interval.
            const auto offset = std::min<std::chrono::milliseconds>(
                std::chrono::milliseconds(5), interval / 2);
            while (!cancelSrc.isCancellationRequested()) {
              publisher->tick();
              auto now = std::chrono::system_clock::now();
              auto sinceEpoch =
                  std::chrono::duration_cast<std::chrono::milliseconds>(
                      now.time_since_epoch());
              auto next = std::chrono::system_clock::time_point(
                              sinceEpoch - sinceEpoch % interval + interval) +
                  offset;
              co_await folly::coro::co_withCancellation(
                  cancelSrc.getToken(),
                  folly::coro::sleep(
                      std::chrono::duration_cast<folly::HighResDuration>(
                          next - now),
                      &timekeeper));
            }
          }))
      .start();

  auto* relayClientPtr = relayClient.get();
  // terminateLoop=false: the loop has to outlive the relay session's close.
  moxygen::SignalHandler handler(
      &evb,
      [&cancelSrc, relayClientPtr, workerEvb](int) {
        cancelSrc.requestCancellation();
        if (relayClientPtr) {
          workerEvb->add([relayClientPtr] { relayClientPtr->shutdown(); });
        }
      },
      /*terminateLoop=*/false);

  evb.loop();
  for (auto& server : servers) {
    server->stop();
  }
  XLOG(DBG2) << "Exiting";
  return 0;
}
