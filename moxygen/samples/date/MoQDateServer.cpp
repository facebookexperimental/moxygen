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
#include <moxygen/FillFetch.h>
#include <moxygen/MoQLocation.h>
#include <moxygen/MoQQmuxServer.h>
#include <moxygen/MoQServer.h>
#include <moxygen/QmuxUtils.h>
#include <moxygen/events/MoQFollyExecutorImpl.h>
#include <moxygen/mlog/FileMLogger.h>
#include <moxygen/mlog/FileMLoggerFactory.h>
#include <moxygen/relay/MoQForwarder.h>
#include <moxygen/relay/MoQRelayClient.h>
#include <moxygen/samples/util/Utils.h>
#include <moxygen/util/InsecureVerifierDangerousDoNotUseInProduction.h>
#include <moxygen/util/SignalHandler.h>
#include <iomanip>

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

uint8_t extTestBuff[5] = {0x01, 0x02, 0x03, 0x04, 0x05};
static const Extensions kExtensions{
    std::vector<Extension>{
        {0xacedecade, 1977},
        {0xdeadbeef,
         folly::IOBuf::copyBuffer(extTestBuff, sizeof(extTestBuff))}},
    {} // empty immutable extensions
};

// DatePublisher - Publisher logic with no server dependencies
class DatePublisher : public Publisher,
                      public std::enable_shared_from_this<DatePublisher> {
 public:
  enum class Mode { STREAM_PER_GROUP, STREAM_PER_OBJECT, DATAGRAM };

  explicit DatePublisher(Mode mode, std::string ns = "moq-date")
      : mode_(mode), ns_(std::move(ns)), forwarder_(dateTrackName()) {
    forwarder_.setLargest(nowLocation());
    auto cb = std::make_shared<FillCallback>();
    cb->publisher = this;
    forwarder_.setCallback(std::move(cb));
  }

  folly::coro::Task<PublishRequest> callPublish(
      MoQRelayClient* relayClient,
      TrackNamespace ns,
      uint64_t requestId,
      std::shared_ptr<MoQExecutor> executor) {
    // Form PublishRequest
    PublishRequest req{
        requestId,
        FullTrackName{ns, "date"},
        TrackAlias(requestId),
        GroupOrder::OldestFirst,
        std::nullopt,
        true,
    };

    XLOG(INFO) << "PublishRequest track ns=" << req.fullTrackName.trackNamespace
               << " name=" << req.fullTrackName.trackName
               << " requestID=" << req.requestID
               << " track alias=" << req.trackAlias;

    // Use relayClient to publish to relayServer
    auto session = relayClient->getSession();
    if (!publisherEvb_) {
      publisherEvb_ = executor.get();
    }

    // MoQForwarder::Subscriber is itself a SubscriptionHandle, so add it to
    // the forwarder first and pass it directly as the handle to publish().
    auto subscriptionHandle =
        forwarder_.addSubscriber(session->sessionId(), req.forward);
    if (!subscriptionHandle) {
      XLOG(ERR) << "Publish failed: addSubscriber returned null (draining?)";
      co_return req;
    }
    auto guard = folly::makeGuard(
        [subscriptionHandle] { subscriptionHandle->unsubscribe(); });

    auto publishResponse = session->publish(req, subscriptionHandle);
    if (!publishResponse.hasValue()) {
      XLOG(ERR) << "Publish error: " << publishResponse.error().reasonPhrase;
      co_return req;
    }
    subscriptionHandle->trackConsumer =
        std::move(publishResponse.value().consumer);

    auto pubResult =
        co_await co_awaitTry(std::move(publishResponse.value().reply));
    if (pubResult.hasException()) {
      XLOG(ERR) << "Publish failed: " << pubResult.exception().what();
      co_return req;
    }
    if (pubResult.value().hasError()) {
      XLOG(ERR) << "Publish failed: " << pubResult.value().error().reasonPhrase;
      co_return req;
    }
    guard.dismiss();
    subscriptionHandle->onPublishOk(pubResult.value().value());

    co_return req;
  }

  void removeSubscriber(
      SessionId sessionId,
      std::optional<PublishDone> pubDone,
      const std::string& reason) {
    forwarder_.removeSubscriber(sessionId, std::move(pubDone), reason);
  }

  std::pair<uint64_t, uint64_t> now() {
    auto now = std::chrono::system_clock::now();
    auto in_time_t = std::chrono::system_clock::to_time_t(now);
    // +1 is because object two objects are published at second=0
    return {uint64_t(in_time_t / 60), uint64_t(in_time_t % 60)};
  }

  AbsoluteLocation nowLocation() {
    auto [minute, second] = now();
    // +1 is because object two objects are published at second=0
    return {minute, second + 1};
  }

  folly::coro::Task<TrackStatusResult> trackStatus(
      TrackStatus trackStatus) override {
    XLOG(DBG1) << __func__ << trackStatus.fullTrackName;
    if (trackStatus.fullTrackName != dateTrackName()) {
      co_return folly::makeUnexpected(
          TrackStatusError{
              trackStatus.requestID,
              TrackStatusErrorCode::DOES_NOT_EXIST,
              "The requested track does not exist"});
    }
    co_return TrackStatusOk{
        .requestID = trackStatus.requestID,
        .expires = std::chrono::milliseconds(0),
        .groupOrder = GroupOrder::OldestFirst,
        .largest = *forwarder_.largest()};
  }

  folly::coro::Task<SubscribeResult> subscribe(
      SubscribeRequest subReq,
      std::shared_ptr<TrackConsumer> consumer) override {
    XLOG(INFO) << "SubscribeRequest track ns="
               << subReq.fullTrackName.trackNamespace
               << " name=" << subReq.fullTrackName.trackName
               << " requestID=" << subReq.requestID;
    if (subReq.fullTrackName != dateTrackName()) {
      co_return folly::makeUnexpected(
          SubscribeError{
              subReq.requestID,
              SubscribeErrorCode::DOES_NOT_EXIST,
              "unexpected subscribe"});
    }
    auto largest = *forwarder_.largest();
    auto subEndGroup = subReq.filter.legacyEndGroup();
    if (subEndGroup && *subEndGroup < largest.group) {
      co_return folly::makeUnexpected(
          SubscribeError{
              subReq.requestID,
              SubscribeErrorCode::INVALID_RANGE,
              "Range in the past, use FETCH"});
    }

    auto alias = TrackAlias(subReq.requestID.value);
    consumer->setTrackAlias(alias);
    const auto reqCtx = MoQSession::getRequestContext();
    if (!publisherEvb_) {
      publisherEvb_ = reqCtx.executor;
    }

    auto subscriber =
        forwarder_.addSubscriber(reqCtx.sessionId, subReq, std::move(consumer));
    if (subscriber && subReq.fill) {
      subscriber->requestFill(
          subReq.requestID, *subReq.fill, subscriber->subscribeOk().largest);
    }
    co_return subscriber;
  }

  class FetchHandle : public Publisher::FetchHandle {
   public:
    explicit FetchHandle(FetchOk ok) : Publisher::FetchHandle(std::move(ok)) {}
    void fetchCancel(
        ResetStreamErrorCode /*code*/ =
            ResetStreamErrorCode::CANCELLED) override {
      cancelSource.requestCancellation();
    }
    folly::coro::Task<RequestUpdateResult> requestUpdate(
        RequestUpdate reqUpdate) override {
      co_return folly::makeUnexpected(
          RequestError{
              reqUpdate.requestID,
              RequestErrorCode::NOT_SUPPORTED,
              "Request update not implemented"});
    }
    folly::CancellationSource cancelSource;
  };

  folly::coro::Task<FetchResult> fetch(
      Fetch fetch,
      std::shared_ptr<FetchConsumer> consumer) override {
    const auto reqCtx = MoQSession::getRequestContext();
    XLOG(INFO) << "Fetch track ns=" << fetch.fullTrackName.trackNamespace
               << " name=" << fetch.fullTrackName.trackName
               << " requestID=" << fetch.requestID;
    if (fetch.fullTrackName != dateTrackName()) {
      co_return folly::makeUnexpected(
          FetchError{
              fetch.requestID,
              FetchErrorCode::DOES_NOT_EXIST,
              "unexpected fetch"});
    }
    auto largest = *forwarder_.largest();
    auto [standalone, joining] = fetchType(fetch);
    StandaloneFetch sf;
    if (joining) {
      auto res = forwarder_.resolveJoiningFetch(reqCtx.sessionId, *joining);
      if (res.hasError()) {
        XLOG(ERR) << "Bad joining fetch id=" << fetch.requestID
                  << " err=" << res.error().reasonPhrase;
        co_return folly::makeUnexpected(res.error());
      }
      sf = StandaloneFetch(res.value().start, res.value().end);
      standalone = &sf;
    } else if (standalone->end > largest) {
      standalone->end = largest;
      standalone->end.object++; // exclusive range, include largest
    }
    if (standalone->end < standalone->start &&
        !(standalone->start.group == standalone->end.group &&
          standalone->end.object == 0)) {
      co_return folly::makeUnexpected(
          FetchError{
              fetch.requestID, FetchErrorCode::INVALID_RANGE, "No objects"});
    }
    if (standalone->start > largest) {
      co_return folly::makeUnexpected(
          FetchError{
              fetch.requestID,
              FetchErrorCode::INVALID_RANGE,
              "fetch starts in future"});
    }
    XLOG(DBG1) << "Fetch {" << standalone->start.group << ","
               << standalone->start.object << "}.." << standalone->end.group
               << "," << standalone->end.object << "}";

    auto fetchHandle = std::make_shared<FetchHandle>(FetchOk{
        fetch.requestID,
        MoQSession::resolveGroupOrder(
            GroupOrder::OldestFirst, fetch.groupOrder),
        0, // not end of track
        largest});
    co_withExecutor(
        reqCtx.executor,
        folly::coro::co_withCancellation(
            fetchHandle->cancelSource.getToken(),
            catchup(std::move(consumer), {standalone->start, standalone->end})))
        .start();
    co_return fetchHandle;
  }

  void goaway(Goaway goaway) override {
    XLOG(INFO) << "Processing goaway uri=" << goaway.newSessionUri;
    // TODO: relay is going away
    forwarder_.removeSubscriber(
        MoQSession::getRequestContext().sessionId, std::nullopt, "goaway");
  }

  Payload minutePayload(uint64_t group) {
    time_t in_time_t = group * 60;
    struct tm local_tm;
    auto lt = ::localtime_r(&in_time_t, &local_tm);
    std::stringstream ss;
    ss << std::put_time(lt, "%Y-%m-%d %H:%M:");
    XLOG(DBG1) << ss.str() << lt->tm_sec;
    return folly::IOBuf::copyBuffer(ss.str());
  }

  Payload secondPayload(uint64_t object) {
    XCHECK_GT(object, 0llu);
    auto secBuf = folly::to<std::string>(object - 1);
    XLOG(DBG1) << (object - 1);
    return folly::IOBuf::copyBuffer(secBuf);
  }

  folly::coro::Task<void> catchup(
      std::shared_ptr<FetchConsumer> fetchPub,
      SubscribeRange range) {
    if (range.start.object > 61) {
      co_return;
    }
    XLOG(ERR) << "Range: start=" << range.start.group << "."
              << range.start.object << " end=" << range.end.group << "."
              << range.end.object;
    auto token = co_await folly::coro::co_current_cancellation_token;
    while (!token.isCancellationRequested() && range.start < range.end) {
      uint64_t subgroup =
          mode_ == Mode::STREAM_PER_OBJECT ? range.start.object : 0;
      folly::Expected<folly::Unit, MoQPublishError> res{folly::unit};
      if (range.start.object == 0) {
        res = fetchPub->object(
            range.start.group,
            subgroup,
            range.start.object,
            minutePayload(range.start.group),
            kExtensions);
      } else if (range.start.object <= 60) {
        res = fetchPub->object(
            range.start.group,
            subgroup,
            range.start.object,
            secondPayload(range.start.object));
      } else {
        res = fetchPub->endOfGroup(
            range.start.group, subgroup, range.start.object);
      }
      if (!res) {
        XLOG(ERR) << "catchup error: " << res.error().what();
        if (res.error().code == MoQPublishError::BLOCKED) {
          XLOG(DBG1) << "Fetch blocked, waiting";
          auto awaitRes = fetchPub->awaitReadyToConsume();
          if (!awaitRes) {
            XLOG(ERR) << "awaitReadyToConsume error: "
                      << awaitRes.error().what();
            fetchPub->reset(ResetStreamErrorCode::INTERNAL_ERROR);
            co_return;
          }
          co_await std::move(awaitRes.value());
        } else {
          fetchPub->reset(ResetStreamErrorCode::INTERNAL_ERROR);
          co_return;
        }
      }
      range.start.object++;
      if (range.start.object > 61) {
        range.start.group++;
        range.start.object = 0;
      }
    }
    if (token.isCancellationRequested()) {
      fetchPub->reset(ResetStreamErrorCode::CANCELLED);
    } else {
      // TODO - empty range may log an error?
      XLOG(ERR) << "endOfFetch";
      XLOG(ERR) << "Range: start=" << range.start.group << "."
                << range.start.object << " end=" << range.end.group << "."
                << range.end.object;
      fetchPub->endOfFetch();
    }
  }

  // Called each second from the clock loop running on the main evb.
  // Fires publishOnce on publisherEvb_ and returns immediately.
  void tick() {
    if (!publisherEvb_) {
      return;
    }
    co_withExecutor(publisherEvb_, publishOnce()).start();
  }

  // Runs on publisherEvb_. Publishes one second of date data to all
  // subscribers.
  folly::coro::Task<void> publishOnce() {
    auto [minute, second] = now();
    if (minute != currentMinute_) {
      subgroupPub_.reset();
      currentMinute_ = minute;
      lastSecond_.reset();
    }
    if (forwarder_.empty()) {
      // The forwarder detached the open subgroup when its last subscriber
      // left.
      subgroupPub_.reset();
      forwarder_.setLargest(nowLocation());
      co_return;
    }
    // Ticks can repeat a second, or go back after a wall-clock step.
    // MoQSession rejects an object ID that does not advance.
    if (lastSecond_ && second <= *lastSecond_) {
      co_return;
    }
    lastSecond_ = second;
    switch (mode_) {
      case Mode::STREAM_PER_GROUP:
        subgroupPub_ = publishDate(subgroupPub_, minute, second);
        break;
      case Mode::STREAM_PER_OBJECT:
        publishDate(minute, second);
        break;
      case Mode::DATAGRAM:
        publishDategram(minute, second);
        break;
    }
  }

  std::shared_ptr<SubgroupConsumer> publishDate(
      std::shared_ptr<SubgroupConsumer> subgroupPublisher,
      uint64_t group,
      uint64_t second) {
    uint64_t subgroup = 0;
    uint64_t object = second;
    if (!subgroupPublisher) {
      auto begun = forwarder_.beginSubgroup(group, subgroup, /*priority=*/0);
      if (begun.hasError()) {
        XLOG(DBG1) << "beginSubgroup failed: " << begun.error().what();
        return nullptr;
      }
      subgroupPublisher = std::move(begun.value());
    }
    folly::Expected<folly::Unit, MoQPublishError> res{folly::unit};
    if (object == 0) {
      res = subgroupPublisher->object(
          0, minutePayload(group), kExtensions, false);
    }
    object++;
    if (res.hasValue()) {
      res = subgroupPublisher->object(
          object, secondPayload(object), noExtensions(), false);
    }
    if (res.hasError()) {
      // The forwarder may have detached the subgroup. The next tick opens a
      // new one.
      XLOG(DBG1) << "subgroup write failed: " << res.error().what();
      return nullptr;
    }
    if (object >= 60) {
      object++;
      subgroupPublisher->endOfGroup(object);
      return nullptr;
    }
    return subgroupPublisher;
  }

  void publishDate(uint64_t group, uint64_t second) {
    uint64_t subgroup = second;
    uint64_t object = second;
    ObjectHeader header{
        group,
        subgroup,
        object,
        /*priorityIn=*/0,
        ObjectStatus::NORMAL,
        noExtensions(),
        std::nullopt};
    if (second == 0) {
      forwarder_.objectStream(header, minutePayload(group));
    }
    header.subgroup++;
    header.id++;
    forwarder_.objectStream(header, secondPayload(header.id));
    if (header.id >= 60) {
      header.subgroup++;
      header.id++;
      header.status = ObjectStatus::END_OF_GROUP;
      forwarder_.objectStream(header, nullptr);
    }
  }

  void publishDategram(uint64_t group, uint64_t second) {
    uint64_t object = second;
    ObjectHeader header{
        group,
        0, // subgroup unused for datagrams
        object,
        /*priorityIn=*/0, // priority
        ObjectStatus::NORMAL,
        noExtensions(),
        std::nullopt};
    if (second == 0) {
      forwarder_.datagram(header, minutePayload(group));
    }
    header.id++;
    forwarder_.datagram(header, secondPayload(header.id));
    if (header.id >= 60) {
      header.id++;
      header.status = ObjectStatus::END_OF_GROUP;
      forwarder_.datagram(header, nullptr);
    }
  }

 private:
  FullTrackName dateTrackName() const {
    return FullTrackName({TrackNamespace({ns_}), "date"});
  }

  // Serves fills from this publisher's own fetch(). The publisher owns the
  // forwarder that owns this callback, so the pointer outlives it.
  struct FillCallback : public MoQForwarder::Callback {
    DatePublisher* publisher{nullptr};

    void onEmpty(MoQForwarder*) override {}

    void fillRequested(
        MoQForwarder* /*forwarder*/,
        std::shared_ptr<TrackConsumer> consumer,
        Fetch fetch) override {
      serveFillFromFetch(
          publisher->shared_from_this(), std::move(consumer), std::move(fetch));
    }
  };

  Mode mode_{Mode::STREAM_PER_GROUP};
  std::string ns_;
  MoQForwarder forwarder_;
  folly::Executor* publisherEvb_{nullptr};
  std::shared_ptr<SubgroupConsumer> subgroupPub_;
  uint64_t currentMinute_{0};
  std::optional<uint64_t> lastSecond_;
};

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

  // Create publisher
  auto publisher = std::make_shared<DatePublisher>(mode, FLAGS_ns);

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
    MoQDateQmuxServer::Config config;
    config.selfTransportParams =
        qmuxParamsFromTransportSettings(quic::TransportSettings{});
    qmuxServer = std::make_shared<MoQDateQmuxServer>(
        publisher, "/moq-date", std::move(fizzContext), std::move(config));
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
  folly::CancellationSource cancelSrc;
  co_withExecutor(
      &evb,
      folly::coro::co_invoke(
          [&publisher, cancelSrc, &evb]() -> folly::coro::Task<void> {
            folly::EventBaseThreadTimekeeper timekeeper(evb);
            while (!cancelSrc.isCancellationRequested()) {
              publisher->tick();
              co_await folly::coro::co_withCancellation(
                  cancelSrc.getToken(),
                  folly::coro::sleep(std::chrono::seconds(1), &timekeeper));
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
