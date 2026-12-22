/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

// viewer <-> MoQLaneRouter(MoQProxy) <-> origin, over real sessions.

#include "moxygen/lane_manager/MoQLaneRouter.h"

#include "moxygen/MoQRelaySession.h"
#include "moxygen/MoQVersions.h"
#include "moxygen/ObjectReceiver.h"
#include "moxygen/events/MoQFollyExecutorImpl.h"
#include "moxygen/lane_manager/LaneProperties.h"
#include "moxygen/lane_manager/ManagedSubscription.h"
#include "moxygen/proxy/MoQProxy.h"
#include "moxygen/samples/lane_manager/ScriptedPolicy.h"
#include "moxygen/test/Mocks.h"

#include <folly/coro/BlockingWait.h>
#include <folly/coro/GtestHelpers.h>
#include <folly/coro/Invoke.h>
#include <folly/coro/SharedPromise.h>
#include <folly/coro/Timeout.h>
#include <folly/io/async/EventBase.h>
#include <folly/portability/GTest.h>
#include <proxygen/lib/http/webtransport/test/FakeSharedWebTransport.h>

namespace moxygen::lane_manager { namespace {

using proxygen::test::FakeSharedWebTransport;
using testing::NiceMock;

constexpr uint64_t kVersion = kVersionDraft18;
constexpr uint64_t kMaxRequestID = 100;
constexpr std::chrono::milliseconds kMaxWait{10000};
const TrackNamespace kBroadcast{std::vector<std::string>{"live"}};

const std::string kCatalog = R"({"tracks":[
{"name":"video0","role":"video","altGroup":0,"width":320,"height":176,"initRef":"v0"},
{"name":"video1","role":"video","altGroup":0,"width":1920,"height":1080,"initRef":"v1"}],
"initDataList":[{"id":"v0","data":"djA="},{"id":"v1","data":"djE="}]})";

// Serves the catalog as object {0,0} and each lane live from group 41.
class Origin : public Publisher {
 public:
  folly::coro::movable_task<SubscribeResult> subscribe(
      SubscribeRequest request,
      std::shared_ptr<TrackConsumer> consumer) override {
    const TrackAlias alias{request.requestID.value};
    consumer->setTrackAlias(alias);
    const auto& name = request.fullTrackName.trackName;
    tracks[name] = std::move(consumer);
    SubscribeOk ok;
    ok.requestID = request.requestID;
    ok.trackAlias = alias;
    ok.largest = AbsoluteLocation{name == "catalog" ? 0u : 40u, 0};
    co_return std::make_shared<NiceMock<MockSubscriptionHandle>>(std::move(ok));
  }

  folly::coro::movable_task<FetchResult> fetch(
      Fetch fetch,
      std::shared_ptr<FetchConsumer> consumer) override {
    if (fetch.fullTrackName.trackName != "catalog") {
      co_return folly::makeUnexpected(
          FetchError{fetch.requestID, FetchErrorCode::NOT_SUPPORTED, ""});
    }
    consumer->object(
        0, 0, 0, folly::IOBuf::copyBuffer(kCatalog), noExtensions(), true);
    FetchOk ok;
    ok.requestID = fetch.requestID;
    ok.endLocation = AbsoluteLocation{0, 1};
    co_return std::make_shared<NiceMock<MockFetchHandle>>(std::move(ok));
  }

  folly::F14FastMap<std::string, std::shared_ptr<TrackConsumer>> tracks;
};

class FixedUpstreamProvider : public MoQUpstreamProvider {
 public:
  explicit FixedUpstreamProvider(std::shared_ptr<MoQSession> session)
      : session_(std::move(session)) {}

  folly::coro::movable_task<MoQUpstreamSessionResult> getSession(
      const FullTrackName&,
      const TrackRequestParameters&,
      bool) override {
    co_return session_;
  }

 private:
  std::shared_ptr<MoQSession> session_;
};

class PausedRetryPublisher
    : public Publisher,
      public std::enable_shared_from_this<PausedRetryPublisher> {
 public:
  PausedRetryPublisher(std::shared_ptr<Publisher> proxy, MoQExecutor& executor)
      : proxy_(std::move(proxy)), executor_(executor) {}

  folly::coro::movable_task<SubscribeResult> subscribe(
      SubscribeRequest request,
      std::shared_ptr<TrackConsumer> consumer) override {
    if (request.fullTrackName.trackName == "video1" &&
        ++video1Subscriptions_ == 1) {
      initialVideo1Started.setValue();
      co_await releaseInitialVideo1.getFuture();
    }
    const bool retry = request.fullTrackName.trackName == "video0" &&
        ++video0Subscriptions_ == 2;
    if (retry) {
      retryConsumer = std::dynamic_pointer_cast<ManagedSubscription>(consumer);
      retryStarted.setValue();
      co_await releaseRetry.getFuture();
    }
    auto result =
        co_await proxy_->subscribe(std::move(request), std::move(consumer));
    if (retry && result.hasValue()) {
      retrySucceeded = true;
      executor_.add([self = shared_from_this()] {
        {
          auto consumer = self->retryConsumer.lock();
          if (consumer) {
            self->stateAtUnsubscribe = consumer->state();
          }
        }
        if (auto handle = self->virtualSubscription.lock()) {
          handle->unsubscribe();
          self->virtualUnsubscribed = true;
        }
        self->retryConsumer.reset();
      });
    }
    co_return result;
  }

  folly::coro::movable_task<FetchResult> fetch(
      Fetch fetch,
      std::shared_ptr<FetchConsumer> consumer) override {
    if (fetch.fullTrackName.trackName != "catalog") {
      ++laneFetches;
    }
    co_return co_await proxy_->fetch(std::move(fetch), std::move(consumer));
  }

  folly::coro::SharedPromise<void> initialVideo1Started;
  folly::coro::SharedPromise<void> releaseInitialVideo1;
  folly::coro::SharedPromise<void> retryStarted;
  folly::coro::SharedPromise<void> releaseRetry;
  std::weak_ptr<ManagedSubscription> retryConsumer;
  std::weak_ptr<SubscriptionHandle> virtualSubscription;
  std::optional<ManagedSubscription::State> stateAtUnsubscribe;
  bool retrySucceeded{false};
  bool virtualUnsubscribed{false};
  size_t laneFetches{0};

 private:
  std::shared_ptr<Publisher> proxy_;
  MoQExecutor& executor_;
  size_t video0Subscriptions_{0};
  size_t video1Subscriptions_{0};
};

class ObservedPublisher : public Publisher {
 public:
  explicit ObservedPublisher(std::shared_ptr<Publisher> publisher)
      : publisher_(std::move(publisher)) {}

  folly::coro::movable_task<SubscribeResult> subscribe(
      SubscribeRequest request,
      std::shared_ptr<TrackConsumer> consumer) override {
    if (request.fullTrackName.trackName == "video1") {
      targetSubscription =
          std::dynamic_pointer_cast<ManagedSubscription>(consumer);
    }
    auto result =
        co_await publisher_->subscribe(std::move(request), std::move(consumer));
    if (result.hasValue()) {
      subscription = result.value();
    } else {
      subscribeError = result.error();
    }
    co_return result;
  }

  folly::coro::movable_task<FetchResult> fetch(
      Fetch fetch,
      std::shared_ptr<FetchConsumer> consumer) override {
    fetchArrived.setValue();
    co_return co_await publisher_->fetch(std::move(fetch), std::move(consumer));
  }

  std::weak_ptr<ManagedSubscription> targetSubscription;
  std::weak_ptr<SubscriptionHandle> subscription;
  std::optional<SubscribeError> subscribeError;
  folly::coro::SharedPromise<void> fetchArrived;

 private:
  std::shared_ptr<Publisher> publisher_;
};

struct Received {
  uint64_t group;
  uint64_t object;
  std::string payload;
  bool operator==(const Received&) const = default;
};

class Recorder : public ObjectReceiverCallback {
 public:
  FlowControlState onObject(
      std::optional<TrackAlias> /*trackAlias*/,
      const ObjectHeader& header,
      Payload payload) override {
    lastPayload = payload ? payload->to<std::string>() : "";
    received.push_back({header.group, header.id, lastPayload});
    EXPECT_TRUE(header.extensions.empty());
    return FlowControlState::UNBLOCKED;
  }
  void onObjectStatus(
      std::optional<TrackAlias> /*trackAlias*/,
      const ObjectHeader& /*header*/) override {}
  void onEndOfStream() override {}
  void onError(ResetStreamErrorCode /*error*/) override {
    reset = true;
  }
  void onPublishDone(PublishDone done) override {
    end = done.statusCode;
  }
  void onAllDataReceived() override {
    allDataReceived = true;
  }

  std::vector<Received> received;
  std::string lastPayload;
  std::optional<PublishDoneStatusCode> end;
  bool reset{false};
  bool allDataReceived{false};
};

std::optional<std::string> laneNameOf(const Extensions& extensions) {
  for (const auto& extension : extensions.getMutableExtensions()) {
    if (extension.type == kLaneNameExtensionType && extension.arrayValue) {
      return extension.arrayValue->to<std::string>();
    }
  }
  return std::nullopt;
}

struct LaneReceived {
  uint64_t group;
  uint64_t object;
  std::optional<std::string> lane;
  bool operator==(const LaneReceived&) const = default;
};

class LaneRecorder : public Recorder {
 public:
  FlowControlState onObject(
      std::optional<TrackAlias> /*trackAlias*/,
      const ObjectHeader& header,
      Payload payload) override {
    lastPayload = payload ? payload->to<std::string>() : "";
    received.push_back({header.group, header.id, lastPayload});
    lanes.push_back({header.group, header.id, laneNameOf(header.extensions)});
    return FlowControlState::UNBLOCKED;
  }

  std::vector<LaneReceived> lanes;
};

class TerminalRecorder : public Recorder {
 public:
  FlowControlState onObject(
      std::optional<TrackAlias> trackAlias,
      const ObjectHeader& header,
      Payload payload) override {
    payloads.push_back(payload->to<std::string>());
    return Recorder::onObject(trackAlias, header, std::move(payload));
  }
  void onError(ResetStreamErrorCode) override {
    ++errors;
  }
  void onPublishDone(PublishDone done) override {
    EXPECT_EQ(done.statusCode, PublishDoneStatusCode::TRACK_ENDED);
    ++doneCount;
  }
  void onAllDataReceived() override {
    ++allDataReceived;
  }

  std::vector<std::string> payloads;
  size_t errors{0};
  size_t doneCount{0};
  size_t allDataReceived{0};
};

class TerminalPolicy : public samples::ScriptedPolicy {
 public:
  explicit TerminalPolicy(bool hold) : ScriptedPolicy(hold ? 1 : 10) {}

  std::optional<SwitchPlan> select(
      const SwitchingSet& set,
      std::string_view liveLane,
      uint64_t group,
      Clock::time_point now,
      CurrentLaneState state) override {
    auto plan = ScriptedPolicy::select(set, liveLane, group, now, state);
    if (plan) {
      plan->maxWait = kMaxWait;
    }
    return plan;
  }

  void onSwitchOutcome(const SwitchOutcome& outcome) override {
    if (outcome.kind == SwitchOutcome::Kind::Prepared) {
      ++prepared;
    } else if (outcome.kind == SwitchOutcome::Kind::Cancelled) {
      ++cancelled;
    }
  }

  size_t prepared{0};
  size_t cancelled{0};
};

SubscribeRequest liveSubscribe(const std::string& name) {
  auto request = SubscribeRequest::make(FullTrackName{kBroadcast, name});
  request.filter = LocationFilter::nextObject();
  return request;
}

class LaneManagerIntegrationTest : public testing::Test,
                                   public MoQSession::ServerSetupCallback {
 public:
  folly::Expected<folly::Unit, SessionCloseErrorCode> validateAuthority(
      const moxygen::Setup&,
      uint64_t,
      std::shared_ptr<MoQSession>) override {
    return folly::unit;
  }

  folly::Try<moxygen::Setup> onClientSetup(
      moxygen::Setup,
      const std::shared_ptr<MoQSession>&) override {
    moxygen::Setup setup;
    setup.params.insertParam(
        SetupParameter{
            folly::to_underlying(SetupKey::MAX_REQUEST_ID), kMaxRequestID});
    if (!useBidiRequestStreams(kVersion)) {
      setup.params.insertParam(
          SetupParameter{
              folly::to_underlying(SetupKey::MAX_AUTH_TOKEN_CACHE_SIZE), 16});
    }
    return folly::Try<moxygen::Setup>(std::move(setup));
  }

 protected:
  struct Link {
    std::unique_ptr<FakeSharedWebTransport> clientWt;
    std::unique_ptr<FakeSharedWebTransport> serverWt;
    std::shared_ptr<MoQSession> client;
    std::shared_ptr<MoQSession> server;
  };

  void TearDown() override {
    if (proxy_) {
      proxy_->close();
    }
    for (auto& link : links_) {
      link->client->close(SessionCloseErrorCode::NO_ERROR);
    }
    do {
      eventBase_.loopOnce(EVLOOP_NONBLOCK);
    } while (eventBase_.getNumLoopCallbacks() > 0 ||
             eventBase_.getNotificationQueueSize() > 0);
  }

  void run(folly::coro::movable_task<void> body) {
    folly::coro::blockingWait(std::move(body), &eventBase_);
  }

  folly::coro::movable_task<Link*> connect(
      std::shared_ptr<Publisher> publisher) {
    auto link = std::make_unique<Link>();
    std::tie(link->clientWt, link->serverWt) =
        FakeSharedWebTransport::makeSharedWebTransport();
    link->client = std::make_shared<MoQRelaySession>(
        folly::MaybeManagedPtr<proxygen::WebTransport>(link->clientWt.get()),
        kVersion,
        executor_);
    link->serverWt->setPeerHandler(link->client.get());
    link->server = std::make_shared<MoQRelaySession>(
        folly::MaybeManagedPtr<proxygen::WebTransport>(link->serverWt.get()),
        kVersion,
        *this,
        executor_);
    link->clientWt->setPeerHandler(link->server.get());
    link->server->setPublishHandler(std::move(publisher));
    link->client->start();
    link->server->start();
    if (useUniControlStreams(kVersion)) {
      moxygen::Setup serverSetup;
      serverSetup.params.insertParam(
          SetupParameter{
              folly::to_underlying(SetupKey::MAX_REQUEST_ID), kMaxRequestID});
      link->server->sendSetup(std::move(serverSetup));
    }
    moxygen::Setup clientSetup;
    clientSetup.params.insertParam(
        SetupParameter{folly::to_underlying(SetupKey::PATH), "/foo"});
    clientSetup.params.insertParam(
        SetupParameter{
            folly::to_underlying(SetupKey::MAX_REQUEST_ID), kMaxRequestID});
    clientSetup.params.insertParam(
        SetupParameter{
            folly::to_underlying(SetupKey::MAX_AUTH_TOKEN_CACHE_SIZE), 16});
    co_await link->client->setup(std::move(clientSetup));
    links_.push_back(std::move(link));
    co_return links_.back().get();
  }

  folly::coro::movable_task<void> startProxy() {
    auto* upstream = co_await connect(origin_);
    proxy_ = MoQProxy::create(
        {std::make_shared<FixedUpstreamProvider>(upstream->client)});
  }

  // A viewer session whose publish handler is a router over the proxy.
  folly::coro::movable_task<Link*> connectViewer(
      uint64_t groupsPerLane = 10,
      LaneManagerAbrOptions abr = {}) {
    co_return co_await connect(
        std::make_shared<MoQLaneRouter>(
            proxy_,
            [groupsPerLane](Role) {
              return std::make_shared<samples::ScriptedPolicy>(groupsPerLane);
            },
            kMaxWait,
            std::move(abr)));
  }

  template <typename Predicate>
  folly::coro::movable_task<bool> waitUntil(Predicate predicate) {
    for (int i = 0; i < 2000 && !predicate(); i++) {
      co_await folly::coro::co_reschedule_on_current_executor;
    }
    co_return predicate();
  }

  folly::coro::movable_task<void> checkTrackEndDrains(
      bool virtualTrack,
      bool closeProxy = false) {
    co_await startProxy();
    auto outcome = std::make_shared<std::optional<SwitchOutcome>>();
    LaneManagerAbrOptions abr;
    abr.onOutcome = [outcome](const FullTrackName&, const SwitchOutcome& next) {
      *outcome = next;
    };
    auto* viewer = virtualTrack
        ? co_await connectViewer(/*groupsPerLane=*/2, std::move(abr))
        : co_await connect(proxy_);
    auto recorder = std::make_shared<Recorder>();
    auto result = co_await viewer->client->subscribe(
        liveSubscribe(virtualTrack ? "r--abr-video" : "video0"),
        std::make_shared<ObjectReceiver>(ObjectReceiver::SUBSCRIBE, recorder));
    CO_ASSERT_TRUE(result.hasValue());
    handles_.push_back(std::move(result.value()));

    const uint64_t group = virtualTrack ? 43 : 41;
    if (virtualTrack) {
      CO_ASSERT_TRUE(co_await waitUntil([&] {
        return origin_->tracks.contains("video1");
      }));
      publishGroup("video0", 41, 1);
      CO_ASSERT_TRUE(
          co_await waitUntil([&] { return recorder->received.size() == 1; }));
      publishGroup("video0", 42, 1);
      CO_ASSERT_TRUE(co_await waitUntil([&] {
        return *outcome && (*outcome)->kind == SwitchOutcome::Kind::Prepared;
      }));
    }
    auto& track = origin_->tracks.at("video0");
    auto subgroup = track->beginSubgroup(group, 0, kDefaultPriority);
    CO_ASSERT_TRUE(subgroup.hasValue());
    CO_ASSERT_TRUE(
        (*subgroup)->object(0, folly::IOBuf::copyBuffer("first")).hasValue());
    if (!virtualTrack) {
      CO_ASSERT_TRUE(
          co_await waitUntil([&] { return recorder->received.size() == 1; }));
    }
    CO_ASSERT_TRUE(
        track
            ->publishDone(
                {RequestID(0), PublishDoneStatusCode::TRACK_ENDED, 0, "ended"})
            .hasValue());
    CO_ASSERT_TRUE(
        co_await waitUntil([&] { return recorder->end.has_value(); }));
    EXPECT_EQ(recorder->end, PublishDoneStatusCode::TRACK_ENDED);
    EXPECT_FALSE(recorder->allDataReceived);
    if (closeProxy) {
      proxy_->close();
      CO_ASSERT_TRUE(co_await waitUntil([&] { return recorder->reset; }));
      co_return;
    }
    if (virtualTrack) {
      CO_ASSERT_TRUE(outcome->has_value());
      EXPECT_EQ((*outcome)->kind, SwitchOutcome::Kind::Cancelled);
      EXPECT_EQ((*outcome)->group, group);
    }

    CO_ASSERT_TRUE(
        (*subgroup)
            ->object(1, folly::IOBuf::copyBuffer("tail"), noExtensions(), true)
            .hasValue());
    CO_ASSERT_TRUE(
        co_await waitUntil([&] { return recorder->allDataReceived; }));
    EXPECT_EQ(
        recorder->received,
        virtualTrack
            ? (std::vector<Received>{
                  {41, 0, "v0x"},
                  {42, 0, "v0x"},
                  {43, 0, "v0first"},
                  {43, 1, "tail"}})
            : (std::vector<Received>{{41, 0, "first"}, {41, 1, "tail"}}));
    EXPECT_EQ(recorder->lastPayload, "tail");
    EXPECT_FALSE(recorder->reset);
  }

  void publishGroup(const std::string& lane, uint64_t group, uint64_t count) {
    TrackConsumer::BeginSubgroupOptions options;
    options.containsLastInGroup = true;
    options.beginsWithFirstObject = true;
    auto subgroup = origin_->tracks.at(lane)->beginSubgroup(
        group, 0, kDefaultPriority, options);
    ASSERT_TRUE(subgroup.hasValue());
    for (uint64_t object = 0; object < count; object++) {
      (*subgroup)->object(
          object,
          folly::IOBuf::copyBuffer("x"),
          noExtensions(),
          object + 1 == count);
    }
  }

  folly::EventBase eventBase_;
  std::shared_ptr<MoQExecutor> executor_{
      std::make_shared<MoQFollyExecutorImpl>(&eventBase_)};
  std::shared_ptr<Origin> origin_{std::make_shared<Origin>()};
  std::shared_ptr<MoQProxy> proxy_;
  std::vector<std::unique_ptr<Link>> links_;
  std::vector<std::shared_ptr<SubscriptionHandle>> handles_;
};

TEST_F(LaneManagerIntegrationTest, VirtualSubscribeServesTheLaneWithItsInit) {
  run(folly::coro::co_invoke([&]() -> folly::coro::movable_task<void> {
    co_await startProxy();
    auto* viewer = co_await connectViewer();
    auto recorder = std::make_shared<Recorder>();
    auto result = co_await viewer->client->subscribe(
        liveSubscribe("r--abr-video"),
        std::make_shared<ObjectReceiver>(ObjectReceiver::SUBSCRIBE, recorder));
    CO_ASSERT_TRUE(result.hasValue());
    handles_.push_back(std::move(result.value()));

    publishGroup("video0", 41, 2);
    CO_ASSERT_TRUE(
        co_await waitUntil([&] { return recorder->received.size() == 2; }));
    publishGroup("video0", 42, 2);
    CO_ASSERT_TRUE(
        co_await waitUntil([&] { return recorder->received.size() == 4; }));
    EXPECT_EQ(
        recorder->received,
        (std::vector<Received>{
            {41, 0, "v0x"}, {41, 1, "x"}, {42, 0, "v0x"}, {42, 1, "x"}}));
  }));
}

TEST_F(LaneManagerIntegrationTest, UpstreamCloseBeforeSubscribeOkRecoversLane) {
  run(folly::coro::co_invoke([&]() -> folly::coro::movable_task<void> {
    struct ReconnectingProvider : MoQUpstreamProvider {
      folly::coro::movable_task<MoQUpstreamSessionResult> getSession(
          const FullTrackName& track,
          const TrackRequestParameters&,
          bool) override {
        if (track.trackName == "video1" && failedSession) {
          co_return std::exchange(failedSession, nullptr);
        }
        co_return healthySession;
      }
      std::shared_ptr<MoQSession> failedSession;
      std::shared_ptr<MoQSession> healthySession;
    };
    auto provider = std::make_shared<ReconnectingProvider>();
    provider->healthySession = (co_await connect(origin_))->client;
    auto failingOrigin = std::make_shared<NiceMock<MockPublisher>>();
    auto* upstream = co_await connect(failingOrigin);
    provider->failedSession = upstream->client;
    EXPECT_CALL(*failingOrigin, subscribe(testing::_, testing::_))
        .WillOnce(
            [upstream](
                SubscribeRequest request,
                auto) -> folly::coro::movable_task<Publisher::SubscribeResult> {
              EXPECT_EQ(request.fullTrackName.trackName, "video1");
              upstream->client->close(SessionCloseErrorCode::NO_ERROR);
              co_return folly::makeUnexpected(
                  SubscribeError{
                      request.requestID,
                      RequestErrorCode::CANCELLED,
                      "closed"});
            });
    proxy_ = MoQProxy::create({provider});
    auto observed = std::make_shared<ObservedPublisher>(proxy_);
    auto* viewer = co_await connect(
        std::make_shared<MoQLaneRouter>(
            observed,
            [](Role) { return std::make_shared<samples::ScriptedPolicy>(1); },
            kMaxWait));
    auto recorder = std::make_shared<Recorder>();
    auto result = co_await viewer->client->subscribe(
        liveSubscribe("r--abr-video"),
        std::make_shared<ObjectReceiver>(ObjectReceiver::SUBSCRIBE, recorder));
    CO_ASSERT_TRUE(result.hasValue());
    handles_.push_back(std::move(result.value()));
    CO_ASSERT_TRUE(co_await waitUntil([&] {
      return observed->subscribeError.has_value();
    }));
    EXPECT_EQ(
        observed->subscribeError->errorCode, RequestErrorCode::INTERNAL_ERROR);
    auto target = observed->targetSubscription.lock();
    CO_ASSERT_TRUE(target);
    CO_ASSERT_TRUE(
        (co_await folly::coro::timeout(target->subscribe(), kMaxWait))
            .hasValue());

    publishGroup("video0", 41, 1);
    CO_ASSERT_TRUE(
        co_await waitUntil([&] { return recorder->received.size() == 1; }));
    publishGroup("video1", 42, 1);
    CO_ASSERT_TRUE(
        co_await waitUntil([&] { return recorder->received.size() == 2; }));
    EXPECT_EQ(
        recorder->received,
        (std::vector<Received>{{41, 0, "v0x"}, {42, 0, "v1x"}}));
    EXPECT_FALSE(recorder->end);
    EXPECT_FALSE(recorder->reset);
  }));
}

TEST_F(LaneManagerIntegrationTest, ProxyDrainsSubgroupAfterTrackEnded) {
  run(checkTrackEndDrains(/*virtualTrack=*/false));
}

TEST_F(LaneManagerIntegrationTest, ProxyCloseResetsDrainingSubgroup) {
  run(checkTrackEndDrains(/*virtualTrack=*/false, /*closeProxy=*/true));
}

TEST_F(
    LaneManagerIntegrationTest,
    LaneManagerDrainsHeldSubgroupAfterTrackEnded) {
  run(checkTrackEndDrains(/*virtualTrack=*/true));
}

// Viewer A warms video0 at the proxy under its own alias; viewer B then joins
// the virtual track: history from the proxy's cache, then live.
TEST_F(LaneManagerIntegrationTest, JoinsTheVirtualTrackOnAWarmLane) {
  run(folly::coro::co_invoke([&]() -> folly::coro::movable_task<void> {
    co_await startProxy();
    auto* a = co_await connectViewer();
    auto warm = std::make_shared<Recorder>();
    auto warmResult = co_await a->client->subscribe(
        liveSubscribe("video0"),
        std::make_shared<ObjectReceiver>(ObjectReceiver::SUBSCRIBE, warm));
    CO_ASSERT_TRUE(warmResult.hasValue());
    handles_.push_back(std::move(warmResult.value()));
    publishGroup("video0", 41, 2);
    CO_ASSERT_TRUE(
        co_await waitUntil([&] { return warm->received.size() == 2; }));

    auto* b = co_await connectViewer();
    auto live = std::make_shared<Recorder>();
    auto history = std::make_shared<Recorder>();
    auto join = co_await b->client->join(
        liveSubscribe("r--abr-video"),
        std::make_shared<ObjectReceiver>(ObjectReceiver::SUBSCRIBE, live),
        /*joiningStart=*/0,
        kDefaultPriority,
        GroupOrder::OldestFirst,
        {},
        std::make_shared<ObjectReceiver>(ObjectReceiver::FETCH, history),
        FetchType::RELATIVE_JOINING);
    CO_ASSERT_TRUE(join.subscribeResult.hasValue());
    CO_ASSERT_TRUE(join.fetchResult.hasValue());
    handles_.push_back(std::move(join.subscribeResult.value()));

    publishGroup("video0", 42, 1);
    CO_ASSERT_TRUE(co_await waitUntil([&] {
      return history->received.size() == 2 && live->received.size() == 1;
    }));
    EXPECT_EQ(
        history->received,
        (std::vector<Received>{{41, 0, "v0x"}, {41, 1, "x"}}));
    EXPECT_EQ(live->received, (std::vector<Received>{{42, 0, "v0x"}}));
  }));
}

// The policy moves the viewer to video1 after two groups, so video1's group 43
// replaces video0's.
TEST_F(LaneManagerIntegrationTest, SwitchesLanesAtAGroupBoundary) {
  run(folly::coro::co_invoke([&]() -> folly::coro::movable_task<void> {
    co_await startProxy();
    auto* viewer = co_await connectViewer(/*groupsPerLane=*/2);
    auto recorder = std::make_shared<Recorder>();
    auto result = co_await viewer->client->subscribe(
        liveSubscribe("r--abr-video"),
        std::make_shared<ObjectReceiver>(ObjectReceiver::SUBSCRIBE, recorder));
    CO_ASSERT_TRUE(result.hasValue());
    handles_.push_back(std::move(result.value()));
    CO_ASSERT_TRUE(
        co_await waitUntil([&] { return origin_->tracks.contains("video1"); }));

    publishGroup("video0", 41, 1);
    CO_ASSERT_TRUE(
        co_await waitUntil([&] { return recorder->received.size() == 1; }));
    for (uint64_t group : {42, 43}) {
      publishGroup("video0", group, 1);
      publishGroup("video1", group, 1);
    }
    CO_ASSERT_TRUE(
        co_await waitUntil([&] { return recorder->received.size() == 3; }));
    EXPECT_EQ(
        recorder->received,
        (std::vector<Received>{
            {41, 0, "v0x"}, {42, 0, "v0x"}, {43, 0, "v1x"}}));
  }));
}

TEST_F(LaneManagerIntegrationTest, DescribedLanesReachTheViewer) {
  run(folly::coro::co_invoke([&]() -> folly::coro::movable_task<void> {
    co_await startProxy();
    LaneManagerAbrOptions abr;
    abr.describeLanes = true;
    auto* viewer = co_await connectViewer(/*groupsPerLane=*/2, std::move(abr));
    auto recorder = std::make_shared<LaneRecorder>();
    auto result = co_await viewer->client->subscribe(
        liveSubscribe("r--abr-video"),
        std::make_shared<ObjectReceiver>(ObjectReceiver::SUBSCRIBE, recorder));
    CO_ASSERT_TRUE(result.hasValue());
    const auto properties = result.value()->subscribeOk().extensions;
    handles_.push_back(std::move(result.value()));
    CO_ASSERT_TRUE(
        co_await waitUntil([&] { return origin_->tracks.contains("video1"); }));

    publishGroup("video0", 41, 2);
    CO_ASSERT_TRUE(
        co_await waitUntil([&] { return recorder->lanes.size() == 2; }));
    for (uint64_t group : {42, 43}) {
      publishGroup("video0", group, 1);
      publishGroup("video1", group, 1);
    }
    CO_ASSERT_TRUE(
        co_await waitUntil([&] { return recorder->lanes.size() == 4; }));

    EXPECT_EQ(laneNameOf(properties), "video0");
    bool hasSwitchingSet = false;
    for (const auto& property : properties.getMutableExtensions()) {
      hasSwitchingSet |= property.type == kSwitchingSetExtensionType;
    }
    EXPECT_TRUE(hasSwitchingSet);
    EXPECT_EQ(
        recorder->received,
        (std::vector<Received>{
            {41, 0, "v0x"}, {41, 1, "x"}, {42, 0, "v0x"}, {43, 0, "v1x"}}));
    EXPECT_EQ(
        recorder->lanes,
        (std::vector<LaneReceived>{
            {41, 0, "video0"},
            {41, 1, std::nullopt},
            {42, 0, "video0"},
            {43, 0, "video1"}}));
  }));
}

class TerminalLaneManagerIntegrationTest : public LaneManagerIntegrationTest {
 protected:
  enum class StreamEnd {
    FinAfterDone,
    ResetAfterDone,
    FinBeforeDone,
    DrainTimeout,
  };

  void terminalCase(bool hold, StreamEnd end) {
    run(folly::coro::co_invoke([&]() -> folly::coro::movable_task<void> {
      co_await startProxy();
      auto policy = std::make_shared<TerminalPolicy>(hold);
      LaneManagerAbrOptions abr;
      if (end == StreamEnd::DrainTimeout) {
        abr.drainTimeout = std::chrono::milliseconds(100);
      }
      auto observed =
          std::make_shared<ObservedPublisher>(std::make_shared<MoQLaneRouter>(
              proxy_,
              [policy](Role) { return policy; },
              kMaxWait,
              std::move(abr)));
      auto* viewer = co_await connect(observed);
      auto recorder = std::make_shared<TerminalRecorder>();
      auto result = co_await viewer->client->subscribe(
          liveSubscribe("r--abr-video"),
          std::make_shared<ObjectReceiver>(
              ObjectReceiver::SUBSCRIBE, recorder));
      CO_ASSERT_TRUE(result.hasValue());
      handles_.push_back(std::move(result.value()));
      CO_ASSERT_FALSE(observed->subscription.expired());
      CO_ASSERT_TRUE(co_await waitUntil([&] {
        return origin_->tracks.contains("video1");
      }));

      publishGroup("video0", 41, 1);
      CO_ASSERT_TRUE(
          co_await waitUntil([&] { return recorder->received.size() == 1; }));
      EXPECT_EQ(policy->prepared, hold ? 1 : 0);
      auto current = origin_->tracks.at("video0");
      auto subgroup = current->beginSubgroup(42, 0, kDefaultPriority, {});
      CO_ASSERT_TRUE(subgroup.hasValue());
      auto source = std::move(subgroup.value());
      CO_ASSERT_TRUE(
          source->beginObject(0, 6, folly::IOBuf::copyBuffer("ABCD"), {})
              .hasValue());
      if (end == StreamEnd::FinBeforeDone) {
        CO_ASSERT_TRUE(
            source->objectPayload(folly::IOBuf::copyBuffer("EF"), true)
                .hasValue());
      }
      CO_ASSERT_TRUE(co_await waitUntil([&] {
        for (const auto& [id, stream] :
             links_.front()->serverWt->writeHandles) {
          if (stream->dataRead_ != stream->dataWritten_) {
            return false;
          }
        }
        return true;
      }));
      co_await folly::coro::co_reschedule_on_current_executor;

      CO_ASSERT_TRUE(current
                         ->publishDone(
                             PublishDone{
                                 RequestID(0),
                                 PublishDoneStatusCode::TRACK_ENDED,
                                 0,
                                 "complete"})
                         .hasValue());
      CO_ASSERT_TRUE(
          co_await waitUntil([&] { return recorder->doneCount == 1; }));
      EXPECT_EQ(policy->cancelled, hold ? 1 : 0);
      // MoQSession releases the router handle when it sends PUBLISH_DONE.
      EXPECT_TRUE(observed->subscription.expired());
      if (end != StreamEnd::DrainTimeout) {
        EXPECT_EQ(recorder->errors, 0);
      }

      if (end == StreamEnd::DrainTimeout) {
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(1);
        while (recorder->allDataReceived == 0 &&
               std::chrono::steady_clock::now() < deadline) {
          co_await folly::coro::co_reschedule_on_current_executor;
        }
      } else if (end != StreamEnd::FinBeforeDone) {
        EXPECT_EQ(recorder->allDataReceived, 0);
        EXPECT_EQ(recorder->payloads, (std::vector<std::string>{"v0x"}));
        if (end == StreamEnd::ResetAfterDone) {
          source->reset(ResetStreamErrorCode::CANCELLED);
        } else {
          auto tail =
              source->objectPayload(folly::IOBuf::copyBuffer("EF"), false);
          CO_ASSERT_TRUE(tail.hasValue());
          EXPECT_EQ(*tail, ObjectPublishStatus::DONE);
          CO_ASSERT_TRUE(co_await waitUntil([&] {
            return recorder->received.size() == 2;
          }));
          EXPECT_EQ(recorder->allDataReceived, 0);
          EXPECT_EQ(recorder->errors, 0);
          CO_ASSERT_TRUE(source->endOfSubgroup().hasValue());
        }
      }
      CO_ASSERT_TRUE(
          co_await waitUntil([&] { return recorder->allDataReceived == 1; }));
      EXPECT_EQ(recorder->doneCount, 1);
      EXPECT_EQ(policy->prepared, hold ? 1 : 0);
      if (end == StreamEnd::ResetAfterDone || end == StreamEnd::DrainTimeout) {
        EXPECT_EQ(recorder->errors, 1);
        EXPECT_EQ(recorder->payloads, (std::vector<std::string>{"v0x"}));
      } else {
        EXPECT_EQ(recorder->errors, 0);
        EXPECT_EQ(
            recorder->payloads, (std::vector<std::string>{"v0x", "v0ABCDEF"}));
      }
    }));
  }
};

TEST_F(TerminalLaneManagerIntegrationTest, TrackEndDrainsAnOpenSubgroup) {
  terminalCase(false, StreamEnd::FinAfterDone);
}

TEST_F(TerminalLaneManagerIntegrationTest, TrackEndDrainsAHeldSubgroup) {
  terminalCase(true, StreamEnd::FinAfterDone);
}

TEST_F(TerminalLaneManagerIntegrationTest, DrainTimeoutResetsAnOpenSubgroup) {
  terminalCase(false, StreamEnd::DrainTimeout);
}

TEST_F(TerminalLaneManagerIntegrationTest, DrainTimeoutResetsAHeldSubgroup) {
  terminalCase(true, StreamEnd::DrainTimeout);
}

TEST_F(
    TerminalLaneManagerIntegrationTest,
    TrackEndForwardsResetToAHeldSubgroup) {
  terminalCase(true, StreamEnd::ResetAfterDone);
}

TEST_F(
    TerminalLaneManagerIntegrationTest,
    TrackEndReplaysAFinishedHeldSubgroup) {
  terminalCase(true, StreamEnd::FinBeforeDone);
}

TEST_F(
    LaneManagerIntegrationTest,
    PendingJoiningFetchSurvivesVirtualUnsubscribe) {
  run(folly::coro::co_invoke([&]() -> folly::coro::movable_task<void> {
    co_await startProxy();
    auto retry = std::make_shared<PausedRetryPublisher>(proxy_, *executor_);
    auto observed =
        std::make_shared<ObservedPublisher>(std::make_shared<MoQLaneRouter>(
            retry,
            [](Role) { return std::make_shared<samples::ScriptedPolicy>(10); },
            kMaxWait));
    auto* viewer = co_await connect(observed);
    auto live = std::make_shared<Recorder>();
    auto subscription = co_await viewer->client->subscribe(
        liveSubscribe("r--abr-video"),
        std::make_shared<ObjectReceiver>(ObjectReceiver::SUBSCRIBE, live));
    CO_ASSERT_TRUE(subscription.hasValue());
    const auto virtualRequestID = subscription.value()->subscribeOk().requestID;
    handles_.push_back(std::move(subscription.value()));
    retry->virtualSubscription = observed->subscription;
    CO_ASSERT_FALSE(retry->virtualSubscription.expired());
    co_await folly::coro::timeout(
        retry->initialVideo1Started.getFuture(), kMaxWait);
    retry->releaseInitialVideo1.setValue();
    publishGroup("video0", 41, 1);
    CO_ASSERT_TRUE(
        co_await waitUntil([&] { return live->received.size() == 1; }));
    EXPECT_EQ(live->received, (std::vector<Received>{{41, 0, "v0x"}}));

    CO_ASSERT_TRUE(origin_->tracks.at("video0")
                       ->publishDone(
                           PublishDone{
                               RequestID(0),
                               PublishDoneStatusCode::INTERNAL_ERROR,
                               0,
                               "retry"})
                       .hasValue());
    co_await folly::coro::timeout(retry->retryStarted.getFuture(), kMaxWait);

    // A ready proxy track makes alias registration and SUBSCRIBE_OK one turn.
    auto* warmer = co_await connect(proxy_);
    auto warm = std::make_shared<Recorder>();
    auto warmResult = co_await warmer->client->subscribe(
        liveSubscribe("video0"),
        std::make_shared<ObjectReceiver>(ObjectReceiver::SUBSCRIBE, warm));
    CO_ASSERT_TRUE(warmResult.hasValue());
    handles_.push_back(std::move(warmResult.value()));

    Fetch fetch(RequestID(0), virtualRequestID, 0, FetchType::RELATIVE_JOINING);
    fetch.fullTrackName = FullTrackName{kBroadcast, "r--abr-video"};
    auto history = std::make_shared<Recorder>();
    auto pendingFetch = folly::coro::co_withExecutor(
                            viewer->client->getExecutor(),
                            viewer->client->fetch(
                                std::move(fetch),
                                std::make_shared<ObjectReceiver>(
                                    ObjectReceiver::FETCH, history)))
                            .start();
    co_await folly::coro::timeout(observed->fetchArrived.getFuture(), kMaxWait);
    EXPECT_EQ(retry->laneFetches, 0);
    {
      auto consumer = retry->retryConsumer.lock();
      CO_ASSERT_TRUE(consumer);
      EXPECT_EQ(consumer->state(), ManagedSubscription::State::Pending);
    }
    retry->releaseRetry.setValue();

    auto result =
        co_await folly::coro::timeout(std::move(pendingFetch), kMaxWait);
    CO_ASSERT_TRUE(result.hasError());
    EXPECT_EQ(result.error().errorCode, FetchErrorCode::CANCELLED);
    EXPECT_TRUE(retry->retrySucceeded);
    EXPECT_TRUE(retry->virtualUnsubscribed);
    EXPECT_EQ(retry->stateAtUnsubscribe, ManagedSubscription::State::Active);
    EXPECT_EQ(retry->laneFetches, 0);
  }));
}

TEST_F(LaneManagerIntegrationTest, WarmStandbyPartialGroupCannotCommit) {
  run(folly::coro::co_invoke([&]() -> folly::coro::movable_task<void> {
    co_await startProxy();
    auto* warmer = co_await connect(proxy_);
    // Warm the source first so both catalog candidates are immediately ready.
    // Otherwise startup adopts B before A's first subscription completes.
    auto warmSource = std::make_shared<Recorder>();
    auto warmSourceResult = co_await warmer->client->subscribe(
        liveSubscribe("video0"),
        std::make_shared<ObjectReceiver>(
            ObjectReceiver::SUBSCRIBE, warmSource));
    CO_ASSERT_TRUE(warmSourceResult.hasValue());
    handles_.push_back(std::move(warmSourceResult.value()));
    auto warm = std::make_shared<Recorder>();
    auto warmResult = co_await warmer->client->subscribe(
        liveSubscribe("video1"),
        std::make_shared<ObjectReceiver>(ObjectReceiver::SUBSCRIBE, warm));
    CO_ASSERT_TRUE(warmResult.hasValue());
    handles_.push_back(std::move(warmResult.value()));
    auto bTrack = origin_->tracks.at("video1");
    auto bStream = bTrack->beginSubgroup(
        42, 0, kDefaultPriority, {.beginsWithFirstObject = true});
    CO_ASSERT_TRUE(bStream.hasValue());
    CO_ASSERT_TRUE(bStream.value()
                       ->object(0, folly::IOBuf::copyBuffer("first"), {}, false)
                       .hasValue());
    CO_ASSERT_TRUE(
        co_await waitUntil([&] { return warm->received.size() == 1; }));

    auto outcomes = std::make_shared<std::vector<SwitchOutcome>>();
    LaneManagerAbrOptions abr;
    abr.onOutcome = [outcomes](
                        const FullTrackName&, const SwitchOutcome& next) {
      outcomes->push_back(next);
    };
    auto observed = std::make_shared<ObservedPublisher>(proxy_);
    auto* viewer = co_await connect(
        std::make_shared<MoQLaneRouter>(
            observed,
            [](Role) { return std::make_shared<samples::ScriptedPolicy>(1); },
            kMaxWait,
            std::move(abr)));
    auto recorder = std::make_shared<Recorder>();
    auto result = co_await viewer->client->subscribe(
        liveSubscribe("r--abr-video"),
        std::make_shared<ObjectReceiver>(ObjectReceiver::SUBSCRIBE, recorder));
    CO_ASSERT_TRUE(result.hasValue());
    handles_.push_back(std::move(result.value()));
    CO_ASSERT_TRUE(co_await waitUntil([&] {
      auto target = observed->targetSubscription.lock();
      return target && target->ready();
    }));
    publishGroup("video0", 41, 1);
    CO_ASSERT_TRUE(
        co_await waitUntil([&] { return recorder->received.size() == 1; }));
    CO_ASSERT_FALSE(outcomes->empty());
    CO_ASSERT_EQ(outcomes->back().kind, SwitchOutcome::Kind::Prepared);

    // Only object 1 is new for this subscriber. The real forwarder opens its
    // B42 stream now with beginsWithFirstObject=false.
    CO_ASSERT_TRUE(bStream.value()
                       ->object(1, folly::IOBuf::copyBuffer("tail"), {}, true)
                       .hasValue());
    CO_ASSERT_TRUE(
        co_await waitUntil([&] { return warm->received.size() == 2; }));
    EXPECT_FALSE(co_await waitUntil([&] {
      return recorder->received.size() > 1;
    })) << "The newly subscribed standby exposed B42 starting at object 1";
    EXPECT_EQ(recorder->received, (std::vector<Received>{{41, 0, "v0x"}}));
    for (const auto& outcome : *outcomes) {
      EXPECT_NE(outcome.kind, SwitchOutcome::Kind::Committed)
          << "Committed B42 despite its missing first object";
    }
  }));
}

TEST_F(LaneManagerIntegrationTest, HeldStreamCancellationRemainsLocal) {
  run(folly::coro::co_invoke([&]() -> folly::coro::movable_task<void> {
    co_await startProxy();
    auto holdCancelled = std::make_shared<folly::coro::SharedPromise<void>>();
    LaneManagerAbrOptions abr;
    abr.onOutcome = [holdCancelled](
                        const FullTrackName&, const SwitchOutcome& next) {
      if (next.kind == SwitchOutcome::Kind::Cancelled &&
          !holdCancelled->isFulfilled()) {
        holdCancelled->setValue();
      }
    };
    auto observed = std::make_shared<ObservedPublisher>(proxy_);
    auto* viewer = co_await connect(
        std::make_shared<MoQLaneRouter>(
            observed,
            [](Role) { return std::make_shared<samples::ScriptedPolicy>(1); },
            std::chrono::milliseconds(1),
            std::move(abr)));
    auto recorder = std::make_shared<Recorder>();
    auto result = co_await viewer->client->subscribe(
        liveSubscribe("r--abr-video"),
        std::make_shared<ObjectReceiver>(ObjectReceiver::SUBSCRIBE, recorder));
    CO_ASSERT_TRUE(result.hasValue());
    handles_.push_back(std::move(result.value()));
    CO_ASSERT_TRUE(co_await waitUntil([&] {
      auto target = observed->targetSubscription.lock();
      return target && target->ready();
    }));
    publishGroup("video0", 41, 1);
    CO_ASSERT_TRUE(
        co_await waitUntil([&] { return recorder->received.size() == 1; }));
    const auto before = viewer->clientWt->readHandles;
    auto sourceTrack = origin_->tracks.at("video0");
    auto source = sourceTrack->beginSubgroup(
        42, 0, kDefaultPriority, {.beginsWithFirstObject = true});
    CO_ASSERT_TRUE(source.hasValue());
    CO_ASSERT_TRUE(source.value()
                       ->beginObject(0, 6, folly::IOBuf::copyBuffer("abcd"), {})
                       .hasValue());
    co_await folly::coro::timeout(holdCancelled->getFuture(), kMaxWait);
    std::shared_ptr<proxygen::test::FakeStreamHandle> stopped;
    CO_ASSERT_TRUE(co_await waitUntil([&] {
      for (const auto& [id, stream] : viewer->clientWt->readHandles) {
        if (!before.contains(id) && (id % 4 == 3) && stream->dataRead_ > 0) {
          stopped = stream;
          return true;
        }
      }
      return false;
    }));
    CO_ASSERT_FALSE(recorder->end.has_value());
    CO_ASSERT_TRUE(stopped
                       ->stopSending(toWireResetStreamErrorCode(
                           ResetStreamErrorCode::CANCELLED, kVersion))
                       .hasValue());
    CO_ASSERT_TRUE(co_await waitUntil([&] { return recorder->reset; }));
    // The upstream stays healthy. Only the client stopped this subgroup.
    CO_ASSERT_TRUE(source.value()
                       ->objectPayload(folly::IOBuf::copyBuffer("ef"), true)
                       .hasValue());
    EXPECT_FALSE(co_await waitUntil([&] { return recorder->end.has_value(); }))
        << "A subgroup CANCELLED after held replay terminated the virtual track";
    if (!recorder->end) {
      *holdCancelled = {};
      publishGroup("video0", 43, 1);
      co_await folly::coro::timeout(holdCancelled->getFuture(), kMaxWait);
      EXPECT_TRUE(
          co_await waitUntil([&] { return recorder->received.size() == 2; }));
      EXPECT_EQ(
          recorder->received,
          (std::vector<Received>{{41, 0, "v0x"}, {43, 0, "v0x"}}));
    }
  }));
}

TEST_F(LaneManagerIntegrationTest, FormerLiveTrackEndDrainsItsAcceptedStream) {
  run(folly::coro::co_invoke([&]() -> folly::coro::movable_task<void> {
    co_await startProxy();
    auto outcome = std::make_shared<std::optional<SwitchOutcome>>();
    auto commits = std::make_shared<size_t>(0);
    LaneManagerAbrOptions abr;
    abr.onOutcome = [outcome, commits](
                        const FullTrackName&, const SwitchOutcome& next) {
      *outcome = next;
      if (next.kind == SwitchOutcome::Kind::Committed) {
        ++*commits;
      }
    };
    auto* viewer = co_await connectViewer(1, std::move(abr));
    auto recorder = std::make_shared<Recorder>();
    auto result = co_await viewer->client->subscribe(
        liveSubscribe("r--abr-video"),
        std::make_shared<ObjectReceiver>(ObjectReceiver::SUBSCRIBE, recorder));
    CO_ASSERT_TRUE(result.hasValue());
    handles_.push_back(std::move(result.value()));
    CO_ASSERT_TRUE(
        co_await waitUntil([&] { return origin_->tracks.contains("video1"); }));
    auto& source = origin_->tracks.at("video0");
    auto stream = source->beginSubgroup(41, 0, kDefaultPriority);
    CO_ASSERT_TRUE(stream.hasValue());
    CO_ASSERT_TRUE(stream.value()
                       ->beginObject(0, 6, folly::IOBuf::copyBuffer("abcd"))
                       .hasValue());
    CO_ASSERT_TRUE(co_await waitUntil([&] {
      return *outcome && (*outcome)->kind == SwitchOutcome::Kind::Prepared;
    }));
    publishGroup("video1", 42, 1);
    CO_ASSERT_TRUE(
        co_await waitUntil([&] { return recorder->received.size() == 1; }));
    CO_ASSERT_TRUE(outcome->has_value());
    CO_ASSERT_EQ(*commits, 1);
    EXPECT_FALSE(recorder->reset);

    CO_ASSERT_TRUE(source
                       ->publishDone(
                           {RequestID(0),
                            PublishDoneStatusCode::TRACK_ENDED,
                            0,
                            "old source ended"})
                       .hasValue());
    EXPECT_FALSE(co_await waitUntil([&] { return recorder->reset; }))
        << "TRACK_ENDED on the former live lane reset its incomplete forwarded object";
    auto tail =
        stream.value()->objectPayload(folly::IOBuf::copyBuffer("ef"), true);
    EXPECT_TRUE(tail.hasValue());
    EXPECT_TRUE(
        co_await waitUntil([&] { return recorder->received.size() == 2; }));
    EXPECT_EQ(
        recorder->received,
        (std::vector<Received>{{42, 0, "v1x"}, {41, 0, "v0abcdef"}}));
    EXPECT_FALSE(recorder->end.has_value());
  }));
}

}} // namespace moxygen::lane_manager
