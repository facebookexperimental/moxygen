/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "moxygen/lane_manager/LaneProperties.h"
#include "moxygen/lane_manager/ManagedSubscription.h"
#include "moxygen/lane_manager/MoQLaneManager.h"
#include "moxygen/lane_manager/MoQLaneRouter.h"
#include "moxygen/lane_manager/SubscriptionRetryBackoff.h"

#include "moxygen/MoQFramer.h"
#include "moxygen/MoQVersions.h"
#include "moxygen/test/MockMoQSession.h"
#include "moxygen/test/Mocks.h"

#include <folly/CancellationToken.h>
#include <folly/coro/Baton.h>
#include <folly/coro/BlockingWait.h>
#include <folly/coro/Collect.h>
#include <folly/coro/SharedPromise.h>
#include <folly/coro/Timeout.h>
#include <folly/io/async/EventBase.h>
#include <folly/json.h>
#include <folly/portability/GMock.h>
#include <folly/portability/GTest.h>

#include <algorithm>
#include <array>
#include <functional>
#include <random>
#include <stdexcept>
#include <tuple>
#include <utility>

namespace moxygen::lane_manager { namespace {

using namespace std::chrono_literals;
using testing::_;
using testing::Invoke;
using testing::NiceMock;
using testing::Return;
using Kind = SwitchOutcome::Kind;

const TrackNamespace kBroadcast{std::vector<std::string>{"live", "1"}};
constexpr std::chrono::milliseconds kMaxWait{100};

const std::string kCatalog = R"({"tracks":[
{"name":"video0","role":"video","altGroup":0,"width":320,"height":176,"initRef":"v0"},
{"name":"video1","role":"video","altGroup":0,"width":1920,"height":1080,"initRef":"v1"},
{"name":"audio0","role":"audio","initRef":"a0"}],
"initDataList":[{"id":"v0","data":"djA="},{"id":"v1","data":"djE="},{"id":"a0","data":"YTA="}]})";

class MockSwitchingPolicy : public SwitchingPolicy {
 public:
  MOCK_METHOD(std::string, initialLane, (const SwitchingSet&), (override));
  MOCK_METHOD(
      std::optional<SwitchPlan>,
      select,
      (const SwitchingSet&,
       std::string_view,
       uint64_t,
       Clock::time_point,
       CurrentLaneState),
      (override));
  MOCK_METHOD(void, onSwitchOutcome, (const SwitchOutcome&), (override));
};

class MockLaneManagerStats : public LaneManagerStatsCallback {
 public:
  MOCK_METHOD(void, onVirtualSubscribe, (), (noexcept, override));
  MOCK_METHOD(void, onVirtualStarted, (), (noexcept, override));
  MOCK_METHOD(void, onVirtualClosed, (), (noexcept, override));
  MOCK_METHOD(void, onStartupFailed, (), (noexcept, override));
  MOCK_METHOD(void, onStartupTimeout, (), (noexcept, override));
  MOCK_METHOD(void, onDrainStarted, (), (noexcept, override));
  MOCK_METHOD(void, onDrainCompleted, (), (noexcept, override));
  MOCK_METHOD(void, onDrainTimeout, (), (noexcept, override));
  MOCK_METHOD(void, onReplacementWaitStarted, (), (noexcept, override));
  MOCK_METHOD(void, onReplacementWaitRecovered, (), (noexcept, override));
  MOCK_METHOD(void, onReplacementWaitTimeout, (), (noexcept, override));
  MOCK_METHOD(void, onCatalogFetchAttempt, (), (noexcept, override));
  MOCK_METHOD(void, onCatalogFetchError, (), (noexcept, override));
  MOCK_METHOD(void, onCatalogFetchRetry, (), (noexcept, override));
  MOCK_METHOD(void, onCatalogReady, (), (noexcept, override));
  MOCK_METHOD(void, onSwitchPrepared, (), (noexcept, override));
  MOCK_METHOD(void, onSwitchCommitted, (), (noexcept, override));
  MOCK_METHOD(
      void,
      onHardSwitchCommitted,
      (uint64_t, std::optional<uint64_t>, std::chrono::milliseconds),
      (noexcept, override));
  MOCK_METHOD(
      void,
      onSwitchCancelled,
      (SwitchCancelReason),
      (noexcept, override));
};

SwitchPlan planTo(std::string lane, std::chrono::milliseconds maxWait) {
  SwitchPlan plan;
  plan.targetLane = std::move(lane);
  plan.maxWait = maxWait;
  return plan;
}

// One object the client got, including any inline init.
struct Sent {
  Sent(uint64_t group, std::string payload)
      : group(group), payload(std::move(payload)) {}
  Sent(uint64_t group, std::string media, std::string expectedInit)
      : Sent(group, expectedInit + media) {}

  uint64_t group;
  std::string payload;
  bool operator==(const Sent&) const = default;
};

// The extensions of one object the client got, and whether its subgroup was
// opened with extensions.
struct SentExtensions {
  uint64_t group;
  bool includeExtensions;
  Extensions extensions;
  bool operator==(const SentExtensions&) const = default;
};

Extension laneName(std::string_view lane) {
  return Extension{kLaneNameExtensionType, folly::IOBuf::copyBuffer(lane)};
}

std::optional<std::string> byteProperty(
    const Extensions& properties,
    uint64_t type) {
  for (const auto& property : properties.getMutableExtensions()) {
    if (property.type == type && property.arrayValue) {
      return property.arrayValue->to<std::string>();
    }
  }
  return std::nullopt;
}

size_t countMutable(const Extensions& properties, uint64_t type) {
  const auto& entries = properties.getMutableExtensions();
  return std::count_if(entries.begin(), entries.end(), [&](const auto& ext) {
    return ext.type == type;
  });
}

class LaneManagerTest : public testing::Test {
 protected:
  void SetUp() override {
    // The proxy answers every SUBSCRIBE except failLane_'s, with largest {5,3};
    // heldLane_'s answer waits for heldReply_.
    ON_CALL(*proxy_, subscribe(_, _))
        .WillByDefault([this](
                           const SubscribeRequest& request,
                           std::shared_ptr<TrackConsumer> consumer) {
          return answerSubscribe(request, std::move(consumer));
        });
    // The catalog FETCH returns kCatalog; lane FETCHes are kept.
    ON_CALL(*proxy_, fetch(_, _))
        .WillByDefault([this](Fetch fetch, std::shared_ptr<FetchConsumer> c) {
          upstreamFetches_.push_back(fetch.fullTrackName);
          if (fetch.fullTrackName.trackName == "catalog") {
            c->object(0, 0, 0, folly::IOBuf::copyBuffer(servedCatalog_));
            c->endOfFetch();
          } else {
            laneFetch_ = std::move(fetch);
            laneFetchConsumer_ = std::move(c);
            if (failLaneFetch_) {
              return folly::coro::makeTask<Publisher::FetchResult>(
                  folly::makeUnexpected(
                      FetchError{
                          RequestID(3), FetchErrorCode::INTERNAL_ERROR, ""}));
            }
          }
          return folly::coro::makeTask<Publisher::FetchResult>(
              std::make_shared<MockFetchHandle>(FetchOk{}));
        });
    ON_CALL(*client_, setTrackAlias(_)).WillByDefault([this](TrackAlias alias) {
      alias_ = alias;
      return folly::unit;
    });
    ON_CALL(*policy_, initialLane(_))
        .WillByDefault([](const SwitchingSet& set) {
          return set.lanes.front().trackName;
        });
    ON_CALL(*policy_, onSwitchOutcome(_))
        .WillByDefault([this](const SwitchOutcome& outcome) {
          outcomes_.push_back(outcome.kind);
        });
    // The client keeps every object it gets in sent_.
    ON_CALL(*client_, beginSubgroup(_, _, _, _))
        .WillByDefault(
            [this](
                uint64_t group,
                uint64_t,
                Priority,
                BeginSubgroupOptions options)
                -> folly::Expected<
                    std::shared_ptr<SubgroupConsumer>,
                    MoQPublishError> {
              auto subgroup =
                  std::make_shared<NiceMock<MockSubgroupConsumer>>();
              ON_CALL(*subgroup, endOfSubgroup())
                  .WillByDefault(Return(folly::unit));
              ON_CALL(*subgroup, object(_, _, _, _))
                  .WillByDefault([this, group, options](
                                     uint64_t,
                                     Payload payload,
                                     const Extensions& extensions,
                                     bool) {
                    sent_.emplace_back(
                        group, payload ? payload->to<std::string>() : "");
                    sentExtensions_.push_back(
                        {group, options.includeExtensions, extensions});
                    return folly::unit;
                  });
              return subgroup;
            });
  }

  folly::coro::movable_task<Publisher::SubscribeResult> answerSubscribe(
      SubscribeRequest request,
      std::shared_ptr<TrackConsumer> consumer) {
    upstreamSubscriptions_.push_back(request.fullTrackName);
    const auto name = request.fullTrackName.trackName;
    const auto requestContext = MoQSession::getRequestContext();
    subscribeSessions_[name].push_back(requestContext.sessionId);
    EXPECT_EQ(requestContext.sessionId, session_->sessionId());
    ++subscribeAttempts_[name];
    if (name == heldLane_) {
      co_await heldReply_;
    }
    if (const auto remaining = subscribeFailures_.find(name);
        remaining != subscribeFailures_.end() && remaining->second > 0) {
      --remaining->second;
      SubscribeError error{
          request.requestID, RequestErrorCode::EXCESSIVE_LOAD, "retry"};
      error.retryInterval = 1ms;
      co_return folly::makeUnexpected(std::move(error));
    }
    if (name == failLane_) {
      co_return folly::makeUnexpected(
          SubscribeError{
              request.requestID, SubscribeErrorCode::NOT_SUPPORTED, ""});
    }
    lanes_[name] = std::move(consumer);
    aliasAtSubscribe_[name] = alias_;
    SubscribeOk ok;
    ok.requestID = request.requestID;
    ok.trackAlias = TrackAlias(99);
    ok.largest = AbsoluteLocation{5, 3};
    ok.extensions = laneTrackProperties_;
    handles_[name] = std::make_shared<NiceMock<MockSubscriptionHandle>>(ok);
    if (name == endBeforeSubscribeOkLane_) {
      lanes_.at(name)->publishDone(
          PublishDone{
              request.requestID,
              PublishDoneStatusCode::TRACK_ENDED,
              0,
              "ended"});
    }
    co_return handles_[name];
  }

  // Runs `task` as the client session's request, then the lane SUBSCRIBEs it
  // started.
  template <typename Awaitable>
  auto run(Awaitable&& task) {
    folly::RequestContextScopeGuard guard;
    folly::RequestContext::get()->setContextData(
        folly::RequestToken("moq_session"),
        std::make_unique<MoQSession::MoQSessionRequestData>(session_));
    auto result =
        folly::coro::blockingWait(std::forward<Awaitable>(task), &evb_);
    for (size_t i = 0; i < 4; ++i) {
      evb_.loopOnce(EVLOOP_NONBLOCK);
    }
    return result;
  }

  Publisher::SubscribeResult subscribe(Role role, uint64_t requestID = 1) {
    auto request = SubscribeRequest::make(FullTrackName{kBroadcast, "r--abr"});
    request.requestID = requestID;
    return run(manager_->subscribe(request, client_, role, policy_));
  }

  template <typename Predicate>
  folly::coro::movable_task<bool> waitUntil(Predicate predicate) {
    const auto token = co_await folly::coro::co_current_cancellation_token;
    while (!predicate()) {
      if (token.isCancellationRequested()) {
        co_return false;
      }
      co_await folly::coro::co_reschedule_on_current_executor;
    }
    co_return true;
  }

  static void endFirstTwoRecoveries(
      std::weak_ptr<ManagedSubscription> weak,
      std::shared_ptr<size_t> readyCount) {
    if (++*readyCount >= 3) {
      return;
    }
    const auto subscription = weak.lock();
    ASSERT_TRUE(subscription);
    EXPECT_TRUE(subscription
                    ->publishDone(
                        PublishDone{
                            RequestID(1),
                            PublishDoneStatusCode::GOING_AWAY,
                            0,
                            "retry"})
                    .hasValue());
  }

  // `lane` sends one object of `group`, carrying the lane's name.
  void
  publish(const std::string& lane, uint64_t group, uint64_t subgroupId = 0) {
    auto subgroup = lanes_.at(lane)->beginSubgroup(
        group, subgroupId, kDefaultPriority, {.beginsWithFirstObject = true});
    ASSERT_TRUE(subgroup.hasValue());
    subgroup.value()->object(
        subgroupId, folly::IOBuf::copyBuffer(lane), noExtensions(), true);
  }

  folly::coro::movable_task<Publisher::FetchResult> holdFetch(
      Fetch fetch,
      std::shared_ptr<FetchConsumer> consumer,
      std::shared_ptr<folly::coro::SharedPromise<void>> started,
      std::shared_ptr<folly::coro::SharedPromise<void>> release) {
    laneFetch_ = std::move(fetch);
    laneFetchConsumer_ = std::move(consumer);
    started->setValue();
    co_await release->getFuture();
    co_return std::make_shared<MockFetchHandle>(FetchOk{});
  }

  folly::coro::movable_task<void> unsubscribeWithPendingFetch(
      std::shared_ptr<Publisher::SubscriptionHandle> video,
      folly::coro::SharedPromise<void>& fetchStarted,
      folly::coro::SharedPromise<void>& releaseFetch,
      folly::coro::SharedPromise<void>& lateOutcome) {
    co_await fetchStarted.getFuture();
    publish("video0", 6);
    publish("video0", 7);
    video->unsubscribe();
    auto outcome = co_await folly::coro::co_awaitTry(
        folly::coro::timeout(lateOutcome.getFuture(), 1s));
    EXPECT_TRUE(outcome.hasException<folly::FutureTimeout>());
    releaseFetch.setValue();
  }

  folly::EventBase evb_;
  std::shared_ptr<MoQFollyExecutorImpl> executor_{
      std::make_shared<MoQFollyExecutorImpl>(&evb_)};
  std::shared_ptr<test::MockMoQSession> session_{
      std::make_shared<NiceMock<test::MockMoQSession>>(executor_)};
  std::shared_ptr<NiceMock<MockPublisher>> proxy_{
      std::make_shared<NiceMock<MockPublisher>>()};
  std::shared_ptr<NiceMock<MockTrackConsumer>> client_{
      std::make_shared<NiceMock<MockTrackConsumer>>()};
  std::shared_ptr<NiceMock<MockSwitchingPolicy>> policy_{
      std::make_shared<NiceMock<MockSwitchingPolicy>>()};
  std::shared_ptr<MoQLaneManager> manager_{
      std::make_shared<MoQLaneManager>(proxy_, kBroadcast, kMaxWait)};
  std::string failLane_;
  std::string servedCatalog_{kCatalog};
  std::string heldLane_;
  folly::coro::Baton heldReply_;
  std::string endBeforeSubscribeOkLane_;
  folly::F14FastMap<std::string, size_t> subscribeAttempts_;
  folly::F14FastMap<std::string, std::vector<SessionId>> subscribeSessions_;
  folly::F14FastMap<std::string, size_t> subscribeFailures_;
  bool failLaneFetch_{false};
  std::optional<TrackAlias> alias_;
  folly::F14FastMap<std::string, std::shared_ptr<TrackConsumer>> lanes_;
  folly::F14FastMap<std::string, std::optional<TrackAlias>> aliasAtSubscribe_;
  folly::F14FastMap<std::string, std::shared_ptr<MockSubscriptionHandle>>
      handles_;
  std::optional<Fetch> laneFetch_;
  std::shared_ptr<FetchConsumer> laneFetchConsumer_;
  std::vector<Sent> sent_;
  std::vector<SentExtensions> sentExtensions_;
  Extensions laneTrackProperties_;
  std::vector<Kind> outcomes_;
  std::vector<FullTrackName> upstreamSubscriptions_;
  std::vector<FullTrackName> upstreamFetches_;
};

class LaneManagerCatalogTerminalTest : public LaneManagerTest {
 public:
  using Terminal = std::pair<uint64_t, PublishDoneStatusCode>;

  folly::Expected<folly::Unit, MoQPublishError> publishCatalogDone(
      PublishDoneStatusCode status) {
    return lanes_.at("catalog")->publishDone(
        PublishDone{
            handles_.at("catalog")->subscribeOk().requestID,
            status,
            0,
            "catalog test"});
  }

  folly::Expected<folly::Unit, MoQPublishError> recordCatalogTerminal(
      const PublishDone& done) {
    catalogTerminals_.emplace_back(done.requestID.value, done.statusCode);
    return folly::unit;
  }

  bool hasCatalogTerminals(size_t count) const {
    return catalogTerminals_.size() >= count;
  }

  folly::coro::movable_task<Publisher::FetchResult> answerCatalogWithoutObject(
      const Fetch& fetch,
      std::shared_ptr<FetchConsumer> /*consumer*/) {
    upstreamFetches_.push_back(fetch.fullTrackName);
    catalogFetchStarted_.setValue();
    return folly::coro::makeTask<Publisher::FetchResult>(emptyCatalogFetch_);
  }

  folly::coro::movable_task<
      std::tuple<Publisher::SubscribeResult, Publisher::FetchResult>>
  endCatalogBeforeInitialReady() {
    auto request = SubscribeRequest::make(FullTrackName{kBroadcast, "r--abr"});
    request.requestID = 1;
    auto subscribing =
        folly::coro::co_withExecutor(
            executor_.get(),
            manager_->subscribe(
                std::move(request), client_, Role::Video, policy_))
            .start();
    co_await catalogFetchStarted_.getFuture();

    Fetch fetch(RequestID(3), RequestID(1), 0, FetchType::RELATIVE_JOINING);
    fetch.fullTrackName = FullTrackName{kBroadcast, "r--abr"};
    auto fetching = folly::coro::co_withExecutor(
                        executor_.get(),
                        manager_->fetch(
                            std::move(fetch),
                            std::make_shared<NiceMock<MockFetchConsumer>>(),
                            Role::Video))
                        .start();
    co_await folly::coro::co_reschedule_on_current_executor;
    EXPECT_FALSE(laneFetch_);
    EXPECT_TRUE(
        publishCatalogDone(PublishDoneStatusCode::TRACK_ENDED).hasValue());

    auto subscribed = co_await std::move(subscribing);
    auto fetched = co_await std::move(fetching);
    co_return std::make_tuple(std::move(subscribed), std::move(fetched));
  }

 protected:
  folly::coro::SharedPromise<void> catalogFetchStarted_;
  std::shared_ptr<MockFetchHandle> emptyCatalogFetch_;
  std::vector<Terminal> catalogTerminals_;
};

TEST_F(LaneManagerCatalogTerminalTest, TrackEndClosesBothRolesExactlyOnce) {
  auto video = subscribe(Role::Video, 1);
  ASSERT_TRUE(video.hasValue());
  auto audio = subscribe(Role::Audio, 2);
  ASSERT_TRUE(audio.hasValue());
  for (const auto& lane : {"video0", "video1", "audio0"}) {
    EXPECT_CALL(*handles_.at(lane), unsubscribe(testing::_)).Times(1);
  }
  EXPECT_CALL(*client_, publishDone(_))
      .Times(2)
      .WillRepeatedly(
          Invoke(this, &LaneManagerCatalogTerminalTest::recordCatalogTerminal));

  EXPECT_TRUE(
      publishCatalogDone(PublishDoneStatusCode::TRACK_ENDED).hasValue());
  EXPECT_TRUE(
      publishCatalogDone(PublishDoneStatusCode::TRACK_ENDED).hasValue());
  ASSERT_TRUE(
      run(folly::coro::timeout(
          waitUntil(
              std::bind_front(
                  &LaneManagerCatalogTerminalTest::hasCatalogTerminals,
                  this,
                  size_t{2})),
          5s)));

  std::sort(catalogTerminals_.begin(), catalogTerminals_.end());
  EXPECT_EQ(
      catalogTerminals_,
      (std::vector<Terminal>{
          {1, PublishDoneStatusCode::TRACK_ENDED},
          {2, PublishDoneStatusCode::TRACK_ENDED}}));
  auto rejected = subscribe(Role::Video, 3);
  ASSERT_TRUE(rejected.hasError());
  EXPECT_EQ(rejected.error().errorCode, RequestErrorCode::DOES_NOT_EXIST);
  video.value()->unsubscribe();
  audio.value()->unsubscribe();
}

TEST_F(
    LaneManagerCatalogTerminalTest,
    TrackEndUnblocksInitialSubscribeAndJoiningFetch) {
  emptyCatalogFetch_ = std::make_shared<NiceMock<MockFetchHandle>>(FetchOk{});
  EXPECT_CALL(*emptyCatalogFetch_, fetchCancel(testing::_)).Times(1);
  EXPECT_CALL(
      *proxy_,
      fetch(
          testing::Field(
              &Fetch::fullTrackName, FullTrackName{kBroadcast, "catalog"}),
          _))
      .WillOnce(Invoke(
          this, &LaneManagerCatalogTerminalTest::answerCatalogWithoutObject));
  EXPECT_CALL(*client_, publishDone(_)).Times(0);

  auto [subscribed, fetched] =
      run(folly::coro::timeout(endCatalogBeforeInitialReady(), 5s));

  ASSERT_TRUE(subscribed.hasError());
  EXPECT_EQ(subscribed.error().errorCode, RequestErrorCode::DOES_NOT_EXIST);
  ASSERT_TRUE(fetched.hasError());
  EXPECT_EQ(fetched.error().errorCode, FetchErrorCode::DOES_NOT_EXIST);
  EXPECT_FALSE(laneFetch_);
  EXPECT_EQ(
      upstreamSubscriptions_,
      (std::vector<FullTrackName>{FullTrackName{kBroadcast, "catalog"}}));
}

TEST_F(LaneManagerCatalogTerminalTest, TransientEndKeepsBothRolesLive) {
  auto video = subscribe(Role::Video, 1);
  ASSERT_TRUE(video.hasValue());
  auto audio = subscribe(Role::Audio, 2);
  ASSERT_TRUE(audio.hasValue());
  auto catalog =
      std::dynamic_pointer_cast<ManagedSubscription>(lanes_.at("catalog"));
  ASSERT_TRUE(catalog);
  publish("video0", 6);
  publish("audio0", 6);
  EXPECT_CALL(*client_, publishDone(_)).Times(0);

  EXPECT_TRUE(publishCatalogDone(PublishDoneStatusCode::GOING_AWAY).hasValue());
  ASSERT_TRUE(run(folly::coro::timeout(catalog->subscribe(), 5s)).hasValue());
  publish("video0", 7);
  publish("audio0", 7);

  EXPECT_EQ(subscribeAttempts_.at("catalog"), 2);
  EXPECT_EQ(subscribeAttempts_.at("video0"), 1);
  EXPECT_EQ(subscribeAttempts_.at("video1"), 1);
  EXPECT_EQ(subscribeAttempts_.at("audio0"), 1);
  EXPECT_EQ(
      sent_,
      (std::vector<Sent>{
          {6, "video0", "v0"},
          {6, "audio0", "a0"},
          {7, "video0", "v0"},
          {7, "audio0", "a0"}}));
}

const std::string kBitrateCatalog = R"({"tracks":[
{"name":"video0","role":"video","altGroup":0,"codec":"avc1","bitrate":300000,"initRef":"v0"},
{"name":"video1","role":"video","altGroup":0,"codec":"avc1","bitrate":600000,"initRef":"v1"},
{"name":"audio0","role":"audio","bitrate":160000,"initRef":"a0"}],
"initDataList":[{"id":"v0","type":"inline","data":"djA="},
{"id":"v1","type":"inline","data":"djE="},{"id":"a0","type":"inline","data":"YTA="}]})";

class LaneManagerCatalogFetchFallbackTest : public LaneManagerTest {
 protected:
  void SetUp() override {
    LaneManagerTest::SetUp();
    EXPECT_CALL(*proxy_, fetch(_, _))
        .WillOnce(Invoke(
            this, &LaneManagerCatalogFetchFallbackTest::rejectCatalogFetch))
        .WillOnce(Invoke(
            this, &LaneManagerCatalogFetchFallbackTest::acceptLaneFetch));
  }

  folly::coro::movable_task<Publisher::FetchResult> rejectCatalogFetch(
      Fetch fetch,
      std::shared_ptr<FetchConsumer>) {
    EXPECT_EQ(fetch.fullTrackName.trackName, "catalog");
    upstreamFetches_.push_back(fetch.fullTrackName);
    catalogFetchStarted_.setValue();
    co_await releaseFailure_.getFuture();
    catalogFetchRejected_.setValue();
    co_return folly::makeUnexpected(
        FetchError{
            fetch.requestID,
            FetchErrorCode::NOT_SUPPORTED,
            "fetch unsupported"});
  }

  folly::coro::movable_task<Publisher::FetchResult> acceptLaneFetch(
      Fetch fetch,
      std::shared_ptr<FetchConsumer> consumer) {
    EXPECT_EQ(fetch.fullTrackName.trackName, "video0");
    upstreamFetches_.push_back(fetch.fullTrackName);
    laneFetch_ = std::move(fetch);
    laneFetchConsumer_ = std::move(consumer);
    return folly::coro::makeTask<Publisher::FetchResult>(
        std::make_shared<MockFetchHandle>(FetchOk{}));
  }

  folly::coro::movable_task<Publisher::SubscribeResult> subscribeRole(
      Role role,
      RequestID requestID) {
    auto request = SubscribeRequest::make(FullTrackName{kBroadcast, "r--abr"});
    request.requestID = requestID;
    return manager_->subscribe(std::move(request), client_, role, policy_);
  }

  folly::coro::movable_task<Publisher::FetchResult> fetchVideo(
      RequestID requestID) {
    Fetch fetch(requestID, RequestID(1), 0, FetchType::RELATIVE_JOINING);
    fetch.fullTrackName = FullTrackName{kBroadcast, "r--abr"};
    return manager_->fetch(
        std::move(fetch),
        std::make_shared<NiceMock<MockFetchConsumer>>(),
        Role::Video);
  }

  folly::coro::movable_task<Publisher::FetchResult> fetchBeforeLiveCatalog() {
    co_await catalogFetchStarted_.getFuture();
    EXPECT_CALL(*handles_.at("catalog"), unsubscribe(testing::_)).Times(0);
    auto fetching =
        folly::coro::co_withExecutor(executor_.get(), fetchVideo(RequestID(3)))
            .start();
    co_await folly::coro::co_reschedule_on_current_executor;
    releaseFailure_.setValue();
    co_await catalogFetchRejected_.getFuture();
    co_await folly::coro::co_reschedule_on_current_executor;
    EXPECT_TRUE(
        lanes_.at("catalog")
            ->objectStream(
                ObjectHeader(1, 0, 0), folly::IOBuf::copyBuffer(kCatalog))
            .hasValue());
    co_return co_await std::move(fetching);
  }

  folly::coro::SharedPromise<void> catalogFetchStarted_;
  folly::coro::SharedPromise<void> releaseFailure_;
  folly::coro::SharedPromise<void> catalogFetchRejected_;
};

TEST_F(
    LaneManagerCatalogFetchFallbackTest,
    LiveCatalogCompletesConcurrentAndLaterRequests) {
  auto results =
      run(folly::coro::timeout(
          folly::coro::collectAll(
              subscribeRole(Role::Video, RequestID(1)),
              subscribeRole(Role::Audio, RequestID(2)),
              fetchBeforeLiveCatalog()),
          1s));

  auto& video = std::get<0>(results);
  ASSERT_TRUE(video.hasValue());
  EXPECT_EQ(video.value()->subscribeOk().requestID, RequestID(1));
  const auto& audio = std::get<1>(results);
  ASSERT_TRUE(audio.hasValue());
  EXPECT_EQ(audio.value()->subscribeOk().requestID, RequestID(2));
  EXPECT_TRUE(std::get<2>(results).hasValue());

  video.value()->unsubscribe();
  auto laterSubscription = run(subscribeRole(Role::Video, RequestID(4)));
  ASSERT_TRUE(laterSubscription.hasValue());
  EXPECT_EQ(laterSubscription.value()->subscribeOk().requestID, RequestID(4));
  EXPECT_EQ(subscribeAttempts_.at("catalog"), 1);
  EXPECT_EQ(
      upstreamFetches_,
      (std::vector<FullTrackName>{
          FullTrackName{kBroadcast, "catalog"},
          FullTrackName{kBroadcast, "video0"}}));
  testing::Mock::VerifyAndClearExpectations(handles_.at("catalog").get());
}

const std::string kAddedLaneCatalog = R"({"tracks":[
{"name":"video0","role":"video","altGroup":0,"codec":"avc1","bitrate":300000,"initRef":"v0"},
{"name":"video1","role":"video","altGroup":0,"codec":"avc1","bitrate":600000,"initRef":"v1"},
{"name":"video2","role":"video","altGroup":0,"codec":"avc1","bitrate":900000,"initRef":"v2"},
{"name":"audio0","role":"audio","bitrate":160000,"initRef":"a0"}],
"initDataList":[{"id":"v0","type":"inline","data":"djA="},
{"id":"v1","type":"inline","data":"djE="},{"id":"v2","type":"inline","data":"djI="},
{"id":"a0","type":"inline","data":"YTA="}]})";

const std::string kReplacementCohortCatalog = R"({"tracks":[
{"name":"video2","role":"video","altGroup":7,"codec":"hvc1","bitrate":900000,"initRef":"v2"},
{"name":"audio0","role":"audio","bitrate":160000,"initRef":"a0"}],
"initDataList":[{"id":"v2","type":"inline","data":"djI="},
{"id":"a0","type":"inline","data":"YTA="}]})";

const std::string kUpdatedMetadataCatalog = R"({"tracks":[
{"name":"video0","role":"video","altGroup":0,"codec":"avc1","bitrate":300000,"initRef":"v0"},
{"name":"video1","role":"video","altGroup":0,"codec":"avc1","bitrate":1200000,"initRef":"v1"},
{"name":"audio0","role":"audio","bitrate":192000,"initRef":"a0"}],
"initDataList":[{"id":"v0","type":"inline","data":"djA="},
{"id":"v1","type":"inline","data":"djE="},{"id":"a0","type":"inline","data":"YTA="}]})";

const std::string kOnlyVideo0Catalog = R"({"tracks":[
{"name":"video0","role":"video","altGroup":0,"codec":"avc1","bitrate":300000,"initRef":"v0"},
{"name":"audio0","role":"audio","bitrate":160000,"initRef":"a0"}],
"initDataList":[{"id":"v0","type":"inline","data":"djA="},
{"id":"a0","type":"inline","data":"YTA="}]})";

const std::string kOnlyVideo1Catalog = R"({"tracks":[
{"name":"video1","role":"video","altGroup":0,"codec":"avc1","bitrate":600000,"initRef":"v1"},
{"name":"audio0","role":"audio","bitrate":160000,"initRef":"a0"}],
"initDataList":[{"id":"v1","type":"inline","data":"djE="},
{"id":"a0","type":"inline","data":"YTA="}]})";

const std::string kVideo0And2Catalog = R"({"tracks":[
{"name":"video0","role":"video","altGroup":0,"codec":"avc1","bitrate":300000,"initRef":"v0"},
{"name":"video2","role":"video","altGroup":0,"codec":"avc1","bitrate":900000,"initRef":"v2"}],
"initDataList":[{"id":"v0","type":"inline","data":"djA="},
{"id":"v2","type":"inline","data":"djI="}]})";

const std::string kNoVideo0WithIncompatible2Catalog = R"({"tracks":[
{"name":"video1","role":"video","altGroup":0,"codec":"avc1","bitrate":600000,"initRef":"v1"},
{"name":"video2","role":"video","altGroup":0,"codec":"hvc1","bitrate":900000,"initRef":"v2"},
{"name":"audio0","role":"audio","bitrate":160000,"initRef":"a0"}],
"initDataList":[{"id":"v1","type":"inline","data":"djE="},
{"id":"v2","type":"inline","data":"djI="},
{"id":"a0","type":"inline","data":"YTA="}]})";

class LaneManagerCatalogAdditionsTest : public LaneManagerTest {
 protected:
  void SetUp() override {
    LaneManagerTest::SetUp();
    servedCatalog_ = kBitrateCatalog;
  }

  void TearDown() override {
    if (pendingInitial_) {
      pendingInitial_->unsubscribe();
    }
    if (retryingInitial_) {
      retryingInitial_->unsubscribe();
    }
    manager_.reset();
    heldReply_.post();
    evb_.loop();
  }

  bool publishCatalogUpdate(uint64_t group, const std::string& catalog) {
    auto source = lanes_.find("catalog");
    if (source == lanes_.end()) {
      return false;
    }
    auto subgroup =
        source->second->beginSubgroup(group, 0, kDefaultPriority, {});
    return subgroup.hasValue() &&
        subgroup.value()
            ->object(0, folly::IOBuf::copyBuffer(catalog))
            .hasValue();
  }

  bool laneReady(const std::string& name) const {
    auto found = lanes_.find(name);
    if (found == lanes_.end()) {
      return false;
    }
    auto subscription =
        std::dynamic_pointer_cast<ManagedSubscription>(found->second);
    return subscription && subscription->ready();
  }

  bool awaitReadyLane(std::string name) {
    return run(
        folly::coro::timeout(
            waitUntil(
                std::bind_front(
                    &LaneManagerCatalogAdditionsTest::laneReady,
                    this,
                    std::move(name))),
            5s));
  }

  void holdInitialCandidates() {
    heldLane_ = "video0";
    subscribeFailures_["video1"] = 1;
    ON_CALL(*proxy_, subscribe(_, _))
        .WillByDefault(Invoke(
            this,
            &LaneManagerCatalogAdditionsTest::answerUnavailableInitialLanes));
  }

  folly::coro::movable_task<Publisher::SubscribeResult>
  answerUnavailableInitialLanes(
      SubscribeRequest request,
      std::shared_ptr<TrackConsumer> consumer) {
    const auto name = request.fullTrackName.trackName;
    if (name == "video0") {
      pendingInitial_ =
          std::dynamic_pointer_cast<ManagedSubscription>(consumer);
    } else if (name == "video1") {
      retryingInitial_ =
          std::dynamic_pointer_cast<ManagedSubscription>(consumer);
    }
    auto result =
        co_await answerSubscribe(std::move(request), std::move(consumer));
    if (name == "video1" && result.hasError()) {
      result.error().retryInterval = 1h;
    }
    co_return result;
  }

  bool originalCandidatesUnavailable() const {
    return pendingInitial_ && retryingInitial_ &&
        pendingInitial_->state() == ManagedSubscription::State::Pending &&
        retryingInitial_->state() == ManagedSubscription::State::RetryWaiting;
  }

  folly::coro::movable_task<void> addHealthyLaneWhenOriginalsUnavailable() {
    if (co_await waitUntil(
            std::bind_front(
                &LaneManagerCatalogAdditionsTest::originalCandidatesUnavailable,
                this))) {
      EXPECT_TRUE(publishCatalogUpdate(7, kAddedLaneCatalog));
    }
  }

  folly::coro::movable_task<void> replaceInitialCohort(
      bool publishBeforeUpdate) {
    if (!co_await waitUntil(
            std::bind_front(
                &LaneManagerCatalogAdditionsTest::originalCandidatesUnavailable,
                this))) {
      co_return;
    }
    if (publishBeforeUpdate) {
      auto subgroup =
          pendingInitial_->beginSubgroup(6, 0, kDefaultPriority, {});
      EXPECT_TRUE(subgroup.hasValue());
      if (subgroup.hasValue()) {
        EXPECT_TRUE(subgroup.value()
                        ->object(0, folly::IOBuf::copyBuffer("video0"))
                        .hasValue());
      }
    }
    EXPECT_TRUE(publishCatalogUpdate(7, kReplacementCohortCatalog));
  }

 public:
  bool lanePending(std::shared_ptr<ManagedSubscription> lane) const {
    return lane && lane->state() == ManagedSubscription::State::Pending;
  }

  std::optional<SwitchPlan> selectCompatibleVideo1(
      const SwitchingSet& set,
      std::string_view live,
      uint64_t group,
      Clock::time_point,
      CurrentLaneState state) {
    EXPECT_EQ(live, "video0");
    EXPECT_EQ(group, 7);
    EXPECT_EQ(state, CurrentLaneState::Retired);
    EXPECT_EQ(set.lanes.size(), 1);
    EXPECT_EQ(set.find("video0"), nullptr);
    EXPECT_NE(set.find("video1"), nullptr);
    EXPECT_EQ(set.find("video2"), nullptr);
    return planTo("video1", 10s);
  }

 protected:
  std::shared_ptr<ManagedSubscription> pendingInitial_;
  std::shared_ptr<ManagedSubscription> retryingInitial_;
};

TEST_F(
    LaneManagerCatalogAdditionsTest,
    RepeatedCatalogAdditionsSubscribeEachLaneOnce) {
  EXPECT_CALL(*proxy_, subscribe(_, _)).Times(4);
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  ASSERT_TRUE(awaitReadyLane("video1"));

  ASSERT_TRUE(publishCatalogUpdate(7, kAddedLaneCatalog));
  ASSERT_TRUE(awaitReadyLane("video2"));
  ASSERT_TRUE(publishCatalogUpdate(8, kAddedLaneCatalog));
  ASSERT_TRUE(publishCatalogUpdate(9, kAddedLaneCatalog));

  EXPECT_EQ(subscribeAttempts_.at("catalog"), 1);
  EXPECT_EQ(subscribeAttempts_.at("video0"), 1);
  EXPECT_EQ(subscribeAttempts_.at("video1"), 1);
  EXPECT_EQ(subscribeAttempts_.at("video2"), 1);
  EXPECT_EQ(upstreamSubscriptions_.size(), 4);
}

TEST_F(
    LaneManagerCatalogAdditionsTest,
    AudioCohortReselectionUpdatesTheActiveVideoPolicy) {
  EXPECT_CALL(*proxy_, subscribe(_, _)).Times(5);
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  auto audio = subscribe(Role::Audio, 2);
  ASSERT_TRUE(audio.hasValue());
  publish("video0", 6);
  ASSERT_TRUE(publishCatalogUpdate(7, R"({"tracks":[
{"name":"video0","role":"video","altGroup":0,"codec":"avc1","bitrate":300000,"initRef":"v0"},
{"name":"video1","role":"video","altGroup":0,"codec":"avc1","bitrate":600000,"initRef":"v1"},
{"name":"audio1","role":"audio","bitrate":192000,"initRef":"a0"}],
"initDataList":[{"id":"v0","type":"inline","data":"djA="},
{"id":"v1","type":"inline","data":"djE="},{"id":"a0","type":"inline","data":"YTA="}]})"));
  audio.value()->unsubscribe();
  EXPECT_CALL(*policy_, select(_, "video0", 6, _, CurrentLaneState::Available))
      .WillOnce([](const SwitchingSet& set, auto, auto, auto, auto) {
        EXPECT_EQ(set.audioAllowanceBps, 192000);
        return std::nullopt;
      });

  auto replacement = subscribe(Role::Audio, 3);

  ASSERT_TRUE(replacement.hasValue());
  EXPECT_EQ(subscribeAttempts_.at("audio1"), 1);
}

TEST_F(
    LaneManagerCatalogAdditionsTest,
    NewSubscriptionReselectsAfterThePreviousCohortDisappears) {
  EXPECT_CALL(*proxy_, subscribe(_, _)).Times(4);
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  ASSERT_TRUE(awaitReadyLane("video1"));
  publish("video0", 6);
  EXPECT_CALL(*client_, publishDone(_)).Times(0);

  ASSERT_TRUE(publishCatalogUpdate(7, R"({"tracks":[
{"name":"video2","role":"video","altGroup":7,"codec":"hvc1","bitrate":900000,"initRef":"v2"},
{"name":"audio0","role":"audio","bitrate":160000,"initRef":"a0"}],
"initDataList":[{"id":"v2","type":"inline","data":"djI="},
{"id":"a0","type":"inline","data":"YTA="}]})"));
  auto duplicate = subscribe(Role::Video, 2);
  ASSERT_TRUE(duplicate.hasError());
  EXPECT_EQ(
      duplicate.error().errorCode, RequestErrorCode::DUPLICATE_SUBSCRIPTION);
  EXPECT_FALSE(lanes_.contains("video2"));
  publish("video0", 7);
  video.value()->unsubscribe();

  auto replacement = subscribe(Role::Video, 3);
  ASSERT_TRUE(replacement.hasValue());
  ASSERT_TRUE(awaitReadyLane("video2"));
  publish("video2", 8);

  EXPECT_EQ(
      sent_,
      (std::vector<Sent>{
          {6, "video0", "v0"}, {7, "video0", "v0"}, {8, "video2", "v2"}}));
  EXPECT_EQ(subscribeAttempts_.at("catalog"), 1);
  EXPECT_EQ(subscribeAttempts_.at("video2"), 1);
}

TEST_F(
    LaneManagerCatalogAdditionsTest,
    MetadataOnlyUpdateReachesPolicyWithoutSubscriptionChurn) {
  EXPECT_CALL(*proxy_, subscribe(_, _)).Times(3);
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  ASSERT_TRUE(awaitReadyLane("video1"));
  const auto original0 = lanes_.at("video0");
  const auto original1 = lanes_.at("video1");
  publish("video0", 6);

  SwitchingSet observed;
  EXPECT_CALL(*policy_, select(_, "video0", 6, _, CurrentLaneState::Available))
      .WillOnce(
          testing::DoAll(testing::SaveArg<0>(&observed), Return(std::nullopt)));
  ASSERT_TRUE(publishCatalogUpdate(7, kUpdatedMetadataCatalog));

  const auto* updated = observed.find("video1");
  ASSERT_NE(updated, nullptr);
  EXPECT_EQ(updated->bitrateBps, 1200000);
  EXPECT_EQ(observed.audioAllowanceBps, 192000);
  EXPECT_EQ(lanes_.at("video0"), original0);
  EXPECT_EQ(lanes_.at("video1"), original1);
  EXPECT_EQ(subscribeAttempts_.at("video0"), 1);
  EXPECT_EQ(subscribeAttempts_.at("video1"), 1);
  EXPECT_EQ(upstreamSubscriptions_.size(), 3);
}

TEST_F(
    LaneManagerCatalogAdditionsTest,
    AddedHealthyLaneDoesNotReplaceTheInitialSelection) {
  holdInitialCandidates();
  EXPECT_CALL(*proxy_, subscribe(_, _)).Times(4);
  EXPECT_CALL(*policy_, initialLane(_)).WillOnce(Return("video0"));
  auto releaseSelected = [this]() -> folly::coro::movable_task<void> {
    co_await addHealthyLaneWhenOriginalsUnavailable();
    EXPECT_TRUE(co_await waitUntil([this] { return laneReady("video2"); }));
    publish("video2", 6);
    EXPECT_TRUE(sent_.empty());
    heldReply_.post();
  };
  auto request = SubscribeRequest::make(FullTrackName{kBroadcast, "r--abr"});
  request.requestID = 1;

  auto [video, added] =
      run(folly::coro::timeout(
          folly::coro::collectAll(
              manager_->subscribe(request, client_, Role::Video, policy_),
              releaseSelected()),
          5s));

  ASSERT_TRUE(video.hasValue());
  EXPECT_TRUE(laneReady("video0"));
  EXPECT_EQ(subscribeAttempts_.at("video0"), 1);
  EXPECT_EQ(subscribeAttempts_.at("video1"), 1);
  EXPECT_EQ(subscribeAttempts_.at("video2"), 1);
  publish("video0", 6);
  EXPECT_EQ(sent_, (std::vector<Sent>{{6, "video0", "v0"}}));

  Fetch fetch(RequestID(3), RequestID(1), 0, FetchType::RELATIVE_JOINING);
  fetch.fullTrackName = FullTrackName{kBroadcast, "r--abr"};
  ASSERT_TRUE(run(manager_->fetch(
                      fetch,
                      std::make_shared<NiceMock<MockFetchConsumer>>(),
                      Role::Video))
                  .hasValue());
  ASSERT_TRUE(laneFetch_);
  EXPECT_EQ(laneFetch_->fullTrackName.trackName, "video0");
}

TEST_F(
    LaneManagerCatalogAdditionsTest,
    MissingInitialCohortReselectsBeforeAnyData) {
  size_t observedStarts = 0;
  LaneManagerAbrOptions abr;
  abr.onStartupObserved = [&](const StartupObservation& observation) {
    ++observedStarts;
    EXPECT_EQ(observation.requestID, RequestID(1));
    EXPECT_EQ(observation.track, (FullTrackName{kBroadcast, "r--abr"}));
    EXPECT_EQ(observation.lane.trackName, "video2");
    EXPECT_EQ(observation.lane.bitrateBps, 900000);
    EXPECT_EQ(observation.lane.codec, "hvc1");
    EXPECT_TRUE(sent_.empty());
  };
  manager_ =
      std::make_shared<MoQLaneManager>(proxy_, kBroadcast, kMaxWait, abr);
  holdInitialCandidates();
  EXPECT_CALL(*proxy_, subscribe(_, _)).Times(4);
  EXPECT_CALL(*client_, publishDone(_)).Times(0);
  auto request = SubscribeRequest::make(FullTrackName{kBroadcast, "r--abr"});
  request.requestID = 1;

  auto [video, replaced] =
      run(folly::coro::timeout(
          folly::coro::collectAll(
              manager_->subscribe(request, client_, Role::Video, policy_),
              replaceInitialCohort(false)),
          5s));

  ASSERT_TRUE(video.hasValue());
  EXPECT_EQ(observedStarts, 1);
  EXPECT_TRUE(sent_.empty());
  EXPECT_EQ(pendingInitial_->state(), ManagedSubscription::State::Stopped);
  EXPECT_EQ(retryingInitial_->state(), ManagedSubscription::State::Stopped);
  const auto oldSubgroup =
      pendingInitial_->beginSubgroup(6, 0, kDefaultPriority, {});
  ASSERT_TRUE(oldSubgroup.hasError());
  EXPECT_EQ(oldSubgroup.error().code, MoQPublishError::CANCELLED);
  EXPECT_TRUE(
      pendingInitial_
          ->publishDone(
              PublishDone{
                  RequestID(1), PublishDoneStatusCode::TRACK_ENDED, 0, ""})
          .hasValue());
  heldReply_.post();
  evb_.loop();
  publish("video2", 6);

  EXPECT_EQ(sent_, (std::vector<Sent>{{6, "video2", "v2"}}));
  EXPECT_EQ(subscribeAttempts_.at("video0"), 1);
  EXPECT_EQ(subscribeAttempts_.at("video1"), 1);
  EXPECT_EQ(subscribeAttempts_.at("video2"), 1);
}

TEST_F(
    LaneManagerCatalogAdditionsTest,
    MissingInitialCohortDoesNotReselectAfterData) {
  holdInitialCandidates();
  EXPECT_CALL(*proxy_, subscribe(_, _)).Times(3);
  auto request = SubscribeRequest::make(FullTrackName{kBroadcast, "r--abr"});
  request.requestID = 1;

  auto [video, replaced] =
      run(folly::coro::timeout(
          folly::coro::collectAll(
              manager_->subscribe(request, client_, Role::Video, policy_),
              replaceInitialCohort(true)),
          5s));

  ASSERT_TRUE(video.hasError());
  EXPECT_EQ(video.error().errorCode, RequestErrorCode::DOES_NOT_EXIST);
  EXPECT_EQ(video.error().retryInterval, 1ms);
  EXPECT_EQ(sent_, (std::vector<Sent>{{6, "video0", "v0"}}));
  EXPECT_FALSE(subscribeAttempts_.contains("video2"));
}

class LaneManagerRemovedLaneTest : public LaneManagerCatalogAdditionsTest {
 protected:
  void SetUp() override {
    LaneManagerCatalogAdditionsTest::SetUp();
    LaneManagerAbrOptions abr;
    abr.removedLaneWait = 100ms;
    abr.stats = stats_;
    manager_ =
        std::make_shared<MoQLaneManager>(proxy_, kBroadcast, kMaxWait, abr);
    ON_CALL(*client_, publishDone(_)).WillByDefault([this](PublishDone done) {
      completed_.push_back(std::move(done));
      return folly::unit;
    });
  }

  bool endLane(const std::string& name, PublishDoneStatusCode status) {
    return lanes_.at(name)
        ->publishDone(
            {handles_.at(name)->subscribeOk().requestID, status, 0, "test"})
        .hasValue();
  }

  void runPastRemovedLaneWait() {
    const auto deadline = Clock::now() + 200ms;
    EXPECT_TRUE(
        run(folly::coro::timeout(
            waitUntil([deadline] { return Clock::now() >= deadline; }), 1s)));
  }

  std::vector<PublishDone> completed_;
  std::shared_ptr<NiceMock<MockLaneManagerStats>> stats_{
      std::make_shared<NiceMock<MockLaneManagerStats>>()};
};

TEST_F(LaneManagerRemovedLaneTest, RetiredLaneTimeoutAllowsCohortReselection) {
  EXPECT_CALL(*stats_, onReplacementWaitStarted()).Times(1);
  EXPECT_CALL(*stats_, onReplacementWaitTimeout()).Times(1);
  EXPECT_CALL(*stats_, onReplacementWaitRecovered()).Times(0);
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  publish("video0", 6);
  ASSERT_TRUE(publishCatalogUpdate(7, kReplacementCohortCatalog));
  runPastRemovedLaneWait();
  EXPECT_TRUE(completed_.empty());
  publish("video0", 7);
  EXPECT_EQ(sent_.back().payload, "v0video0");
  EXPECT_FALSE(subscribeAttempts_.contains("video2"));

  ASSERT_TRUE(endLane("video0", PublishDoneStatusCode::GOING_AWAY));
  EXPECT_TRUE(completed_.empty());
  ASSERT_TRUE(
      run(folly::coro::timeout(
          waitUntil([&] { return !completed_.empty(); }), 1s)));

  ASSERT_EQ(completed_.size(), 1);
  EXPECT_EQ(completed_.front().requestID, RequestID(1));
  EXPECT_EQ(
      completed_.front().statusCode, PublishDoneStatusCode::SUBSCRIPTION_ENDED);
  auto retry = subscribe(Role::Video, 2);
  ASSERT_TRUE(retry.hasValue());
  publish("video2", 8);
  EXPECT_EQ(sent_.back(), (Sent{8, "video2", "v2"}));
}

TEST_F(
    LaneManagerRemovedLaneTest,
    PendingReadditionAndCatalogUpdatesDoNotExtendTheDeadline) {
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  publish("video0", 6);
  ASSERT_TRUE(publishCatalogUpdate(7, kReplacementCohortCatalog));
  ASSERT_TRUE(endLane("video0", PublishDoneStatusCode::GOING_AWAY));
  heldLane_ = "video0";
  failLane_ = "video1";
  ASSERT_TRUE(publishCatalogUpdate(8, kBitrateCatalog));
  uint64_t catalogGroup = 8;

  ASSERT_TRUE(
      run(folly::coro::timeout(
          waitUntil([&] {
            if (!completed_.empty()) {
              return true;
            }
            ++catalogGroup;
            EXPECT_TRUE(publishCatalogUpdate(
                catalogGroup,
                catalogGroup % 2 ? kUpdatedMetadataCatalog : kBitrateCatalog));
            return false;
          }),
          1s)));

  EXPECT_EQ(subscribeAttempts_.at("video0"), 2);
  EXPECT_EQ(subscribeAttempts_.at("video1"), 2);
  ASSERT_EQ(completed_.size(), 1);
  EXPECT_EQ(
      completed_.front().statusCode, PublishDoneStatusCode::SUBSCRIPTION_ENDED);
}

TEST_F(LaneManagerRemovedLaneTest, LastBackupTrackEndKeepsTheRecoveryDeadline) {
  heldLane_ = "video1";
  endBeforeSubscribeOkLane_ = "video1";
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  publish("video0", 6);
  ASSERT_TRUE(publishCatalogUpdate(
      7,
      R"({"tracks":[{"name":"video1","role":"video","altGroup":0,"codec":"avc1","initRef":"v1"}],"initDataList":[{"id":"v1","data":"djE="}]})"));
  ASSERT_TRUE(endLane("video0", PublishDoneStatusCode::GOING_AWAY));
  EXPECT_TRUE(completed_.empty());

  heldReply_.post();
  ASSERT_TRUE(
      run(folly::coro::timeout(
          waitUntil([&] { return !completed_.empty(); }), 1s)));

  ASSERT_EQ(completed_.size(), 1);
  EXPECT_EQ(
      completed_.front().statusCode, PublishDoneStatusCode::SUBSCRIPTION_ENDED);
}

TEST_F(
    LaneManagerRemovedLaneTest,
    ReadyCompatibleReplacementCancelsTheDeadline) {
  EXPECT_CALL(*stats_, onReplacementWaitStarted()).Times(1);
  EXPECT_CALL(*stats_, onReplacementWaitRecovered()).Times(1);
  EXPECT_CALL(*stats_, onReplacementWaitTimeout()).Times(0);
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  publish("video0", 6);
  ASSERT_TRUE(publishCatalogUpdate(7, kReplacementCohortCatalog));
  ASSERT_TRUE(endLane("video0", PublishDoneStatusCode::GOING_AWAY));
  heldLane_ = "video0";
  ON_CALL(*policy_, select(_, "video0", _, _, _))
      .WillByDefault(Return(planTo("video1", 10s)));

  ASSERT_TRUE(publishCatalogUpdate(8, kBitrateCatalog));
  ASSERT_TRUE(awaitReadyLane("video1"));
  publish("video1", 7);
  runPastRemovedLaneWait();

  EXPECT_TRUE(completed_.empty());
  EXPECT_EQ(sent_.back(), (Sent{7, "video1", "v1"}));
  ASSERT_FALSE(outcomes_.empty());
  EXPECT_EQ(outcomes_.back(), Kind::Committed);
}

TEST_F(LaneManagerRemovedLaneTest, UnsubscribeAndCatalogEndCancelTheDeadline) {
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  publish("video0", 6);
  ASSERT_TRUE(publishCatalogUpdate(7, kReplacementCohortCatalog));
  ASSERT_TRUE(endLane("video0", PublishDoneStatusCode::GOING_AWAY));
  video.value()->unsubscribe();
  ASSERT_TRUE(publishCatalogUpdate(8, kBitrateCatalog));
  auto replacement = subscribe(Role::Video, 2);
  ASSERT_TRUE(replacement.hasValue());
  runPastRemovedLaneWait();
  EXPECT_TRUE(completed_.empty());
  publish("video0", 8);
  EXPECT_EQ(sent_.back(), (Sent{8, "video0", "v0"}));

  ASSERT_TRUE(publishCatalogUpdate(9, kReplacementCohortCatalog));
  ASSERT_TRUE(endLane("video0", PublishDoneStatusCode::GOING_AWAY));
  ASSERT_TRUE(endLane("catalog", PublishDoneStatusCode::TRACK_ENDED));
  runPastRemovedLaneWait();

  ASSERT_EQ(completed_.size(), 1);
  EXPECT_EQ(completed_.front().requestID, RequestID(2));
  EXPECT_EQ(completed_.front().statusCode, PublishDoneStatusCode::TRACK_ENDED);
  auto ended = subscribe(Role::Video, 3);
  ASSERT_TRUE(ended.hasError());
  EXPECT_FALSE(ended.error().retryInterval);
}

TEST_F(LaneManagerRemovedLaneTest, AdvertisedLaneRecoveryRemainsUntimed) {
  auto audio = subscribe(Role::Audio);
  ASSERT_TRUE(audio.hasValue());
  heldLane_ = "audio0";
  ASSERT_TRUE(endLane("audio0", PublishDoneStatusCode::GOING_AWAY));
  ASSERT_TRUE(
      run(folly::coro::timeout(
          waitUntil([&] { return subscribeAttempts_.at("audio0") == 2; }),
          1s)));
  runPastRemovedLaneWait();
  EXPECT_EQ(subscribeAttempts_.at("audio0"), 2);
  EXPECT_TRUE(completed_.empty());
  audio.value()->unsubscribe();
}

TEST_F(LaneManagerRemovedLaneTest, CatalogEndPreservesStreamsPastTheDeadline) {
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  auto source = lanes_.at("video0")->beginSubgroup(6, 0, 0, {});
  ASSERT_TRUE(source.hasValue());
  ASSERT_TRUE(
      source.value()->object(0, folly::IOBuf::copyBuffer("head")).hasValue());
  ON_CALL(*policy_, select(_, "video0", 6, _, _))
      .WillByDefault(Return(planTo("video1", 10s)));
  ASSERT_TRUE(publishCatalogUpdate(7, kOnlyVideo1Catalog));
  publish("video1", 7);
  ASSERT_FALSE(outcomes_.empty());
  ASSERT_EQ(outcomes_.back(), Kind::Committed);
  ASSERT_TRUE(publishCatalogUpdate(8, kReplacementCohortCatalog));
  ASSERT_TRUE(endLane("video1", PublishDoneStatusCode::GOING_AWAY));
  EXPECT_TRUE(completed_.empty());
  EXPECT_CALL(*handles_.at("video0"), unsubscribe(testing::_)).Times(0);

  ASSERT_TRUE(endLane("catalog", PublishDoneStatusCode::TRACK_ENDED));
  runPastRemovedLaneWait();
  ASSERT_EQ(completed_.size(), 1);
  EXPECT_EQ(completed_.front().requestID, RequestID(1));
  EXPECT_EQ(completed_.front().statusCode, PublishDoneStatusCode::TRACK_ENDED);
  EXPECT_TRUE(
      testing::Mock::VerifyAndClearExpectations(handles_.at("video0").get()));
  EXPECT_CALL(*handles_.at("video0"), unsubscribe(testing::_)).Times(1);

  ASSERT_TRUE(source.value()
                  ->object(1, folly::IOBuf::copyBuffer("tail"), {}, true)
                  .hasValue());
  EXPECT_EQ(sent_.back(), (Sent{6, "tail", ""}));
  evb_.loopOnce(EVLOOP_NONBLOCK);
  EXPECT_EQ(completed_.size(), 1);
}

TEST_F(
    LaneManagerCatalogAdditionsTest,
    MissingInitialRoleAllowsImmediateRetry) {
  servedCatalog_ = R"({"tracks":[{"name":"audio0","role":"audio"}]})";
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasError());
  EXPECT_EQ(video.error().errorCode, RequestErrorCode::DOES_NOT_EXIST);
  EXPECT_EQ(video.error().retryInterval, 1ms);
  ASSERT_TRUE(publishCatalogUpdate(1, kBitrateCatalog));
  EXPECT_TRUE(subscribe(Role::Video, 2).hasValue());
}

TEST_F(
    LaneManagerCatalogAdditionsTest,
    TrackEndedBackgroundLaneStaysTerminalAfterReappearance) {
  EXPECT_CALL(*proxy_, subscribe(_, _)).Times(3);
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  ASSERT_TRUE(awaitReadyLane("video1"));
  auto ended =
      std::dynamic_pointer_cast<ManagedSubscription>(lanes_.at("video1"));
  ASSERT_TRUE(ended);
  EXPECT_CALL(*client_, publishDone(_)).Times(0);

  ASSERT_TRUE(ended
                  ->publishDone(
                      PublishDone{
                          RequestID(1),
                          PublishDoneStatusCode::TRACK_ENDED,
                          0,
                          "complete"})
                  .hasValue());
  EXPECT_TRUE(ended->trackEnded());
  ASSERT_TRUE(publishCatalogUpdate(7, kOnlyVideo0Catalog));
  ASSERT_TRUE(publishCatalogUpdate(8, kBitrateCatalog));

  EXPECT_FALSE(laneReady("video1"));
  EXPECT_EQ(subscribeAttempts_.at("video1"), 1);
  EXPECT_EQ(upstreamSubscriptions_.size(), 3);
}

TEST_F(
    LaneManagerCatalogAdditionsTest,
    LostRetiredSourceWaitsForAReadyCompatibleAdvertisedLane) {
  size_t observedPreparations = 0;
  LaneManagerAbrOptions abr;
  abr.onSwitchObserved = [&](const SwitchObservation& observation) {
    if (observation.outcome.kind == Kind::Prepared) {
      ++observedPreparations;
      EXPECT_EQ(observation.outcome.fromLane, "video0");
      EXPECT_EQ(observation.fromLaneBitrateBps, 300000);
      EXPECT_EQ(observation.targetLaneBitrateBps, 600000);
    }
  };
  manager_ =
      std::make_shared<MoQLaneManager>(proxy_, kBroadcast, kMaxWait, abr);
  servedCatalog_ = kAddedLaneCatalog;
  EXPECT_CALL(*proxy_, subscribe(_, _)).Times(5);
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  ASSERT_TRUE(awaitReadyLane("video1"));
  ASSERT_TRUE(awaitReadyLane("video2"));
  auto retired =
      std::dynamic_pointer_cast<ManagedSubscription>(lanes_.at("video0"));
  auto recovering =
      std::dynamic_pointer_cast<ManagedSubscription>(lanes_.at("video1"));
  ASSERT_TRUE(retired);
  ASSERT_TRUE(recovering);
  publish("video0", 6);

  heldLane_ = "video1";
  ASSERT_TRUE(
      recovering
          ->publishDone(
              PublishDone{
                  RequestID(1), PublishDoneStatusCode::GOING_AWAY, 0, "retry"})
          .hasValue());
  ASSERT_TRUE(
      run(folly::coro::timeout(
          waitUntil(
              std::bind_front(
                  &LaneManagerCatalogAdditionsTest::lanePending,
                  this,
                  recovering)),
          5s)));

  EXPECT_CALL(*client_, publishDone(_)).Times(0);
  EXPECT_CALL(*policy_, initialLane(_)).Times(0);
  EXPECT_CALL(*policy_, select(_, _, _, _, _)).Times(0);
  ASSERT_TRUE(publishCatalogUpdate(7, kNoVideo0WithIncompatible2Catalog));
  publish("video0", 7);
  ASSERT_TRUE(
      retired
          ->publishDone(
              PublishDone{
                  RequestID(1), PublishDoneStatusCode::GOING_AWAY, 0, "gone"})
          .hasValue());
  EXPECT_EQ(
      sent_, (std::vector<Sent>{{6, "video0", "v0"}, {7, "video0", "v0"}}));
  EXPECT_TRUE(testing::Mock::VerifyAndClearExpectations(policy_.get()));

  EXPECT_CALL(*policy_, select(_, "video0", 7, _, CurrentLaneState::Retired))
      .WillOnce(Invoke(
          this, &LaneManagerCatalogAdditionsTest::selectCompatibleVideo1));
  heldReply_.post();
  ASSERT_TRUE(awaitReadyLane("video1"));
  EXPECT_TRUE(testing::Mock::VerifyAndClearExpectations(policy_.get()));
  publish("video1", 8);

  EXPECT_EQ(
      sent_,
      (std::vector<Sent>{
          {6, "video0", "v0"}, {7, "video0", "v0"}, {8, "video1", "v1"}}));
  EXPECT_EQ(outcomes_, (std::vector<Kind>{Kind::Prepared, Kind::Committed}));
  EXPECT_EQ(observedPreparations, 1);
  EXPECT_EQ(subscribeAttempts_.at("video0"), 1);
  EXPECT_EQ(subscribeAttempts_.at("video1"), 2);
  EXPECT_EQ(subscribeAttempts_.at("video2"), 1);
}

TEST_F(
    LaneManagerCatalogAdditionsTest,
    JoiningFetchStaysBoundToTheOriginalHolder) {
  EXPECT_CALL(*proxy_, subscribe(_, _)).Times(4);
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  ASSERT_TRUE(awaitReadyLane("video1"));
  auto original =
      std::dynamic_pointer_cast<ManagedSubscription>(lanes_.at("video0"));
  ASSERT_TRUE(original);
  publish("video0", 6);
  EXPECT_CALL(*client_, publishDone(_)).Times(0);
  EXPECT_CALL(*policy_, select(_, "video0", 6, _, CurrentLaneState::Retired))
      .WillOnce(Return(planTo("video1", 10s)));
  EXPECT_CALL(*handles_.at("video0"), unsubscribe(testing::_)).Times(1);

  ASSERT_TRUE(publishCatalogUpdate(7, kOnlyVideo1Catalog));
  EXPECT_TRUE(testing::Mock::VerifyAndClearExpectations(policy_.get()));
  publish("video1", 7);
  EXPECT_EQ(original->state(), ManagedSubscription::State::Stopped);
  ASSERT_TRUE(publishCatalogUpdate(8, kBitrateCatalog));
  ASSERT_TRUE(awaitReadyLane("video0"));
  auto replacement =
      std::dynamic_pointer_cast<ManagedSubscription>(lanes_.at("video0"));
  ASSERT_TRUE(replacement);
  EXPECT_NE(replacement, original);

  Fetch fetch(RequestID(3), RequestID(1), 0, FetchType::RELATIVE_JOINING);
  fetch.fullTrackName = FullTrackName{kBroadcast, "r--abr"};
  auto fetched = run(manager_->fetch(
      std::move(fetch),
      std::make_shared<NiceMock<MockFetchConsumer>>(),
      Role::Video));

  ASSERT_TRUE(fetched.hasError());
  EXPECT_EQ(fetched.error().errorCode, FetchErrorCode::CANCELLED);
  EXPECT_FALSE(laneFetch_);
  EXPECT_EQ(
      upstreamFetches_,
      (std::vector<FullTrackName>{FullTrackName{kBroadcast, "catalog"}}));
  EXPECT_EQ(subscribeAttempts_.at("video0"), 2);
}

const std::array<std::string, 3> kChurnLanes{"video0", "video1", "video2"};

class LaneManagerChurnTest : public LaneManagerTest {
 protected:
  struct SubscribeGate {
    folly::coro::SharedPromise<void> started;
    folly::coro::Baton release;
    std::shared_ptr<MockSubscriptionHandle> handle;
  };

  static constexpr uint32_t kSeed = 0x4c414e45;

  void SetUp() override {
    LaneManagerTest::SetUp();
    servedCatalog_ = R"({"tracks":[
{"name":"video0","role":"video","altGroup":0,"codec":"avc1","bitrate":300000,"initRef":"v0"},
{"name":"video1","role":"video","altGroup":0,"codec":"avc1","bitrate":600000,"initRef":"v1"},
{"name":"video2","role":"video","altGroup":0,"codec":"avc1","bitrate":900000,"initRef":"v2"}],
"initDataList":[{"id":"v0","type":"inline","data":"djA="},
{"id":"v1","type":"inline","data":"djE="},{"id":"v2","type":"inline","data":"djI="}]})";
    manager_ = std::make_shared<MoQLaneManager>(proxy_, kBroadcast, 10s);
    ON_CALL(*proxy_, subscribe(_, _))
        .WillByDefault([this](
                           SubscribeRequest request,
                           std::shared_ptr<TrackConsumer> consumer) {
          return answerGatedSubscribe(std::move(request), std::move(consumer));
        });
    EXPECT_CALL(*proxy_, subscribe(_, _)).WillRepeatedly(testing::DoDefault());
    ON_CALL(*policy_, select(_, _, _, _, _))
        .WillByDefault([this](
                           const SwitchingSet& set,
                           std::string_view live,
                           uint64_t group,
                           Clock::time_point,
                           CurrentLaneState state) {
          return chooseReplacement(set, live, group, state);
        });
    EXPECT_CALL(*policy_, select(_, _, _, _, _))
        .WillRepeatedly(testing::DoDefault());
    ON_CALL(*policy_, onSwitchOutcome(_))
        .WillByDefault(
            [this](const SwitchOutcome& outcome) { recordOutcome(outcome); });
  }

  void TearDown() override {
    if (virtualSubscription_) {
      virtualSubscription_->unsubscribe();
      virtualSubscription_.reset();
    }
    manager_.reset();
    for (const auto& gate : paused_) {
      if (gate) {
        gate->release.post();
      }
    }
    for (const auto& entry : nextGates_) {
      entry.second->release.post();
    }
    nextGates_.clear();
    for (const auto& gate : cleanupGates_) {
      gate->release.post();
    }
    cleanupGates_.clear();
    evb_.loop();
  }

  bool publishCatalogUpdate(uint64_t group, const std::string& catalog) {
    auto source = lanes_.find("catalog");
    if (source == lanes_.end()) {
      return false;
    }
    auto subgroup =
        source->second->beginSubgroup(group, 0, kDefaultPriority, {});
    return subgroup.hasValue() &&
        subgroup.value()
            ->object(0, folly::IOBuf::copyBuffer(catalog))
            .hasValue();
  }

 public:
  void recordStaleAttemptUnsubscribed() {
    staleAttemptUnsubscribed_ = true;
  }

  bool staleAttemptUnsubscribed() const {
    return staleAttemptUnsubscribed_;
  }

 protected:
  folly::coro::movable_task<Publisher::SubscribeResult> answerGatedSubscribe(
      SubscribeRequest request,
      std::shared_ptr<TrackConsumer> consumer) {
    std::shared_ptr<SubscribeGate> gate;
    if (auto found = nextGates_.find(request.fullTrackName.trackName);
        found != nextGates_.end()) {
      gate = std::move(found->second);
      nextGates_.erase(found);
    }
    auto result =
        co_await answerSubscribe(std::move(request), std::move(consumer));
    if (gate) {
      if (result.hasValue()) {
        gate->handle =
            std::dynamic_pointer_cast<MockSubscriptionHandle>(result.value());
      }
      gate->started.setValue();
      co_await gate->release;
    }
    co_return result;
  }

  bool startChurn() {
    auto result = subscribe(Role::Video);
    if (result.hasError()) {
      ADD_FAILURE() << result.error().reasonPhrase;
      return false;
    }
    virtualSubscription_ = std::move(result.value());
    for (size_t i = 0; i < kChurnLanes.size(); ++i) {
      auto found = lanes_.find(kChurnLanes[i]);
      if (found == lanes_.end()) {
        ADD_FAILURE() << "missing " << kChurnLanes[i];
        return false;
      }
      subscriptions_[i] =
          std::dynamic_pointer_cast<ManagedSubscription>(found->second);
      if (!subscriptions_[i] ||
          run(folly::coro::timeout(subscriptions_[i]->subscribe(), 5s))
              .hasError()) {
        ADD_FAILURE() << "not ready: " << kChurnLanes[i];
        return false;
      }
      ready_[i] = true;
    }
    started_ = true;
    EXPECT_CALL(*client_, publishDone(_)).Times(0);
    EXPECT_CALL(*policy_, initialLane(_)).Times(0);
    emitExpected(0, 6, "v0");
    return sent_.size() == 1 && sent_ == expected_;
  }

  size_t laneIndex(std::string_view lane) const {
    for (size_t i = 0; i < kChurnLanes.size(); ++i) {
      if (kChurnLanes[i] == lane) {
        return i;
      }
    }
    ADD_FAILURE() << "unknown lane: " << lane;
    return 0;
  }

  std::optional<SwitchPlan> chooseReplacement(
      const SwitchingSet& set,
      std::string_view live,
      uint64_t group,
      CurrentLaneState state) {
    if (!started_) {
      return std::nullopt;
    }
    EXPECT_EQ(live, kChurnLanes[live_]);
    EXPECT_GE(group, lastGroup_);
    EXPECT_EQ(
        state,
        ready_[live_] ? CurrentLaneState::Available
                      : CurrentLaneState::Unavailable);
    std::vector<size_t> candidates;
    for (size_t i = 0; i < kChurnLanes.size(); ++i) {
      const bool eligible =
          ready_[i] && (state == CurrentLaneState::Available || i != live_);
      EXPECT_EQ(set.find(kChurnLanes[i]) != nullptr, eligible);
      if (eligible && i != live_) {
        candidates.push_back(i);
      }
    }
    if (state == CurrentLaneState::Available) {
      return std::nullopt;
    }
    if (candidates.empty()) {
      ADD_FAILURE() << "policy called without a replacement";
      return std::nullopt;
    }
    const auto target = candidates[random_() % candidates.size()];
    return planTo(kChurnLanes[target], 10s);
  }

  void recordOutcome(const SwitchOutcome& outcome) {
    outcomes_.push_back(outcome.kind);
    detailedOutcomes_.push_back(outcome);
    if (!started_) {
      return;
    }
    EXPECT_EQ(outcome.fromLane, kChurnLanes[live_]);
    const auto target = laneIndex(outcome.targetLane);
    if (outcome.kind == Kind::Prepared) {
      EXPECT_FALSE(pending_);
      pending_ = target;
    } else if (outcome.kind == Kind::Cancelled) {
      EXPECT_EQ(pending_, target);
      pending_.reset();
      lastGroup_ = std::max(lastGroup_, outcome.group);
    } else if (outcome.kind == Kind::Committed) {
      EXPECT_EQ(pending_, target);
      EXPECT_TRUE(ready_[target]);
      EXPECT_GT(outcome.group, lastGroup_);
      live_ = target;
      pending_.reset();
      lastGroup_ = outcome.group;
    } else {
      ADD_FAILURE() << "unexpected retry outcome";
    }
  }

  void pauseAndFail(size_t lane) {
    ASSERT_TRUE(ready_[lane]);
    ASSERT_FALSE(paused_[lane]);
    auto gate = std::make_shared<SubscribeGate>();
    ASSERT_TRUE(nextGates_.emplace(kChurnLanes[lane], gate).second);
    paused_[lane] = gate;
    ready_[lane] = false;
    ASSERT_TRUE(
        subscriptions_[lane]
            ->publishDone(
                PublishDone{
                    RequestID(1),
                    PublishDoneStatusCode::GOING_AWAY,
                    0,
                    "churn"})
            .hasValue());
    folly::coro::blockingWait(
        folly::coro::timeout(
            gate->started.getFuture(),
            detail::kMaxSubscriptionRetryWindow + 5s),
        &evb_);
    ASSERT_NE(gate->handle, nullptr);
    EXPECT_FALSE(subscriptions_[lane]->ready());
  }

  void resumeLane(size_t lane) {
    ASSERT_TRUE(paused_[lane]);
    auto gate = std::exchange(paused_[lane], nullptr);
    ready_[lane] = true;
    gate->release.post();
    ASSERT_TRUE(run(folly::coro::timeout(subscriptions_[lane]->subscribe(), 5s))
                    .hasValue());
  }

  void emitExpected(size_t lane, uint64_t group, std::string init) {
    ASSERT_TRUE(ready_[lane]);
    publish(kChurnLanes[lane], group);
    expected_.emplace_back(group, kChurnLanes[lane], std::move(init));
    lastGroup_ = std::max(lastGroup_, group);
    EXPECT_EQ(sent_, expected_);
  }

  void emitDropped(size_t lane, uint64_t group) {
    ASSERT_TRUE(ready_[lane]);
    publish(kChurnLanes[lane], group);
    EXPECT_EQ(sent_, expected_);
  }

  std::array<std::shared_ptr<ManagedSubscription>, 3> subscriptions_;
  std::array<std::shared_ptr<SubscribeGate>, 3> paused_;
  std::array<bool, 3> ready_{};
  folly::F14FastMap<std::string, std::shared_ptr<SubscribeGate>> nextGates_;
  std::vector<std::shared_ptr<SubscribeGate>> cleanupGates_;
  std::shared_ptr<Publisher::SubscriptionHandle> virtualSubscription_;
  std::mt19937 random_{kSeed};
  size_t live_{0};
  uint64_t lastGroup_{5};
  std::optional<size_t> pending_;
  std::vector<Sent> expected_;
  std::vector<SwitchOutcome> detailedOutcomes_;
  bool started_{false};
  bool staleAttemptUnsubscribed_{false};
};

TEST_F(LaneManagerTest, VirtualVideoTrackUsesTheOriginNamespace) {
  const TrackNamespace origin(std::vector<std::string>{"file", "demo"});
  const FullTrackName video{kBroadcast, "video"};
  LaneManagerAbrOptions abr;
  abr.immutableCatalog = true;
  MoQLaneRouter::RoutingOptions routing;
  routing.virtualVideoTrack = video;
  routing.policyFactory =
      [this, video](
          const FullTrackName& track, RequestID requestID, Role role) {
        EXPECT_EQ(track, video);
        EXPECT_EQ(requestID, RequestID(7));
        EXPECT_EQ(role, Role::Video);
        return policy_;
      };
  routing.originNamespace = [origin](const TrackNamespace& ns) {
    return ns == kBroadcast ? origin : ns;
  };
  routing.initializationMode = [origin](const TrackNamespace& ns) {
    EXPECT_EQ(ns, origin);
    return InitializationMode::PassThrough;
  };
  MoQLaneRouter router(
      proxy_,
      [this](Role role) {
        EXPECT_EQ(role, Role::Video);
        return policy_;
      },
      kMaxWait,
      std::move(abr),
      std::move(routing));
  auto catalog = SubscribeRequest::make(FullTrackName{kBroadcast, "catalog"});
  catalog.requestID = 0;
  ASSERT_TRUE(run(router.subscribe(catalog, client_)).hasValue());
  auto request = SubscribeRequest::make(video);
  request.requestID = 7;
  auto handle = run(router.subscribe(request, client_));
  ASSERT_TRUE(handle.hasValue());
  ASSERT_EQ(upstreamSubscriptions_.size(), 3);
  for (const auto& track : upstreamSubscriptions_) {
    EXPECT_EQ(track.trackNamespace, origin);
    EXPECT_NE(track.trackName, "video");
  }
  ASSERT_EQ(upstreamFetches_.size(), 1);
  EXPECT_EQ(upstreamFetches_[0], (FullTrackName{origin, "catalog"}));
  Fetch fetch(RequestID(9), RequestID(7), 0, FetchType::RELATIVE_JOINING);
  fetch.fullTrackName = video;
  auto client = std::make_shared<NiceMock<MockFetchConsumer>>();
  ASSERT_TRUE(run(router.fetch(fetch, client)).hasValue());
  ASSERT_TRUE(laneFetch_);
  EXPECT_EQ(laneFetch_->fullTrackName, (FullTrackName{origin, "video0"}));
  EXPECT_CALL(*client, object(_, _, _, _, _, _, _))
      .WillOnce([](uint64_t,
                   uint64_t,
                   uint64_t,
                   Payload payload,
                   const Extensions&,
                   bool,
                   bool) {
        EXPECT_EQ(payload->to<std::string>(), "ftypmoovmoof");
        return folly::unit;
      });
  EXPECT_TRUE(laneFetchConsumer_
                  ->object(5, 0, 0, folly::IOBuf::copyBuffer("ftypmoovmoof"))
                  .hasValue());
  auto stream = lanes_.at("video0")->beginSubgroup(6, 0, kDefaultPriority, {});
  ASSERT_TRUE(stream.hasValue());
  EXPECT_TRUE(
      stream.value()
          ->object(
              0, folly::IOBuf::copyBuffer("ftypmoovmoof"), noExtensions(), true)
          .hasValue());
  EXPECT_EQ(sent_, (std::vector<Sent>{{6, "ftypmoovmoof"}}));
}

TEST_F(LaneManagerTest, UnconfiguredVideoTrackGoesToTheProxy) {
  MoQLaneRouter router(
      proxy_,
      [](Role) -> std::shared_ptr<SwitchingPolicy> {
        ADD_FAILURE() << "unconfigured video must not select lanes";
        return nullptr;
      },
      kMaxWait);
  const FullTrackName video{kBroadcast, "video"};
  auto request = SubscribeRequest::make(video);
  request.requestID = 7;
  ASSERT_TRUE(run(router.subscribe(request, client_)).hasValue());
  EXPECT_EQ(upstreamSubscriptions_, (std::vector<FullTrackName>{video}));
  EXPECT_TRUE(upstreamFetches_.empty());
}

TEST_F(LaneManagerTest, HooksSeeTheStartAndEachOutcome) {
  servedCatalog_ = kBitrateCatalog;
  std::vector<Kind> hookOutcomes;
  std::vector<Kind> observations;
  size_t starts = 0;
  size_t observedStarts = 0;
  size_t closes = 0;
  LaneManagerAbrOptions abr;
  auto stats = std::make_shared<NiceMock<MockLaneManagerStats>>();
  abr.stats = stats;
  EXPECT_CALL(*stats, onVirtualSubscribe()).Times(2);
  EXPECT_CALL(*stats, onVirtualStarted()).Times(1);
  EXPECT_CALL(*stats, onVirtualClosed()).Times(1);
  EXPECT_CALL(*stats, onStartupFailed()).Times(1);
  EXPECT_CALL(*stats, onHardSwitchCommitted(_, _, _)).Times(0);
  std::vector<Kind> measured;
  EXPECT_CALL(*stats, onSwitchPrepared()).WillRepeatedly([&] {
    measured.push_back(Kind::Prepared);
  });
  EXPECT_CALL(*stats, onSwitchCommitted()).WillOnce([&] {
    measured.push_back(Kind::Committed);
  });
  EXPECT_CALL(*stats, onSwitchCancelled(SwitchCancelReason::ExplicitCancel))
      .WillOnce([&] { measured.push_back(Kind::Cancelled); });
  abr.onStarted = [&](const FullTrackName&, const SwitchingSet&) { ++starts; };
  abr.onStartupObserved = [&](const StartupObservation& observation) {
    ++observedStarts;
    EXPECT_EQ(starts, 1);
    EXPECT_EQ(observation.requestID, RequestID(1));
    EXPECT_EQ(observation.track, (FullTrackName{kBroadcast, "r--abr"}));
    EXPECT_EQ(observation.lane.trackName, "video0");
    EXPECT_EQ(observation.lane.bitrateBps, 300000);
    EXPECT_FALSE(observation.hardSwitching);
    EXPECT_TRUE(sent_.empty());
  };
  abr.onClosed = [&](const FullTrackName&) { ++closes; };
  abr.onOutcome = [&](const FullTrackName&, const SwitchOutcome& outcome) {
    hookOutcomes.push_back(outcome.kind);
  };
  abr.onSwitchObserved = [&](const SwitchObservation& observation) {
    EXPECT_EQ(observation.requestID, RequestID(1));
    EXPECT_EQ(observation.track, (FullTrackName{kBroadcast, "r--abr"}));
    EXPECT_FALSE(observation.hardSwitching);
    EXPECT_EQ(
        observation.effectiveMaxWait,
        observation.outcome.kind == Kind::Prepared ? std::optional(50ms)
                                                   : std::nullopt);
    EXPECT_FALSE(observation.hardSwitchSkippedGroups);
    EXPECT_FALSE(observation.hardSwitchLaggingGroups);
    EXPECT_FALSE(observation.hardSwitchWait);
    if (observation.outcome.kind == Kind::Prepared) {
      EXPECT_EQ(
          observation.fromLaneBitrateBps,
          observation.outcome.fromLane == "video0" ? 300000 : 600000);
      EXPECT_EQ(
          observation.targetLaneBitrateBps,
          observation.outcome.targetLane == "video0" ? 300000 : 600000);
    } else {
      EXPECT_FALSE(observation.fromLaneBitrateBps);
      EXPECT_FALSE(observation.targetLaneBitrateBps);
    }
    if (observation.outcome.kind == Kind::Cancelled) {
      EXPECT_EQ(
          observation.outcome.cancelReason, SwitchCancelReason::ExplicitCancel);
    }
    observations.push_back(observation.outcome.kind);
  };
  manager_ = std::make_shared<MoQLaneManager>(
      proxy_, kBroadcast, kMaxWait, std::move(abr));
  ON_CALL(*policy_, select(_, "video0", _, _, CurrentLaneState::Available))
      .WillByDefault(Return(planTo("video1", 50ms)));
  auto handle = subscribe(Role::Video);
  ASSERT_TRUE(handle.hasValue());
  EXPECT_TRUE(subscribe(Role::Video, 2).hasError());
  EXPECT_EQ(starts, 1);
  EXPECT_EQ(observedStarts, 1);

  auto old = lanes_.at("video0")->beginSubgroup(0, 0, 0, {});
  ASSERT_TRUE(old.hasValue());
  ASSERT_TRUE(
      old.value()->object(0, folly::IOBuf::copyBuffer("old")).hasValue());
  publish("video1", 180000);
  // The GOP already sent from "video0" keeps going after the switch.
  ASSERT_TRUE(
      old.value()->object(1, folly::IOBuf::copyBuffer("tail")).hasValue());
  EXPECT_EQ(
      sent_,
      (std::vector<Sent>{
          {0, "old", "v0"}, {180000, "video1", "v1"}, {0, "tail", ""}}));
  EXPECT_EQ(hookOutcomes, (std::vector<Kind>{Kind::Prepared, Kind::Committed}));

  ON_CALL(*policy_, select(_, "video1", _, _, CurrentLaneState::Available))
      .WillByDefault(Return(planTo("video0", 50ms)));
  publish("video1", 180001);
  handle.value()->unsubscribe();
  handle.value()->unsubscribe();
  EXPECT_EQ(closes, 1);
  EXPECT_EQ(
      measured,
      (std::vector<Kind>{
          Kind::Prepared, Kind::Committed, Kind::Prepared, Kind::Cancelled}));
  EXPECT_EQ(
      hookOutcomes,
      (std::vector<Kind>{Kind::Prepared, Kind::Committed, Kind::Prepared}));
  EXPECT_EQ(observations, measured);
  EXPECT_EQ(observedStarts, 1);
}

TEST_F(LaneManagerTest, ObservationsUseTheEffectiveWaitWithoutStats) {
  for (const auto maxWait :
       {std::optional<std::chrono::milliseconds>{}, std::optional(0ms)}) {
    LaneManagerAbrOptions abr;
    std::vector<Kind> observed;
    abr.onSwitchObserved = [&](const SwitchObservation& observation) {
      observed.push_back(observation.outcome.kind);
      EXPECT_FALSE(observation.fromLaneBitrateBps);
      EXPECT_FALSE(observation.targetLaneBitrateBps);
      EXPECT_EQ(
          observation.effectiveMaxWait,
          observation.outcome.kind == Kind::Prepared
              ? std::optional(maxWait.value_or(kMaxWait))
              : std::nullopt);
    };
    manager_ =
        std::make_shared<MoQLaneManager>(proxy_, kBroadcast, kMaxWait, abr);
    ON_CALL(*policy_, select(_, "video0", 6, _, CurrentLaneState::Available))
        .WillByDefault(Return(SwitchPlan{"video1", maxWait}));
    auto video = subscribe(Role::Video);
    ASSERT_TRUE(video.hasValue());
    publish("video0", 6);
    video.value()->unsubscribe();
    EXPECT_EQ(observed, (std::vector<Kind>{Kind::Prepared, Kind::Cancelled}));
  }
}

TEST_F(LaneManagerTest, PassThroughSendsNoCatalogInit) {
  servedCatalog_ = kBitrateCatalog;
  LaneManagerAbrOptions abr;
  abr.initializationMode = InitializationMode::PassThrough;
  manager_ = std::make_shared<MoQLaneManager>(
      proxy_, kBroadcast, kMaxWait, std::move(abr));
  ON_CALL(*policy_, select(_, "video0", _, _, CurrentLaneState::Available))
      .WillByDefault(Return(planTo("video1", 50ms)));
  auto handle = subscribe(Role::Video);
  ASSERT_TRUE(handle.hasValue());

  publish("video0", 0);
  publish("video1", 180000);
  EXPECT_EQ(
      sent_, (std::vector<Sent>{{0, "video0", ""}, {180000, "video1", ""}}));
}

TEST_F(LaneManagerTest, PolicyChangeSendsTheHeldGroupAndAsksAgain) {
  auto handle = subscribe(Role::Video);
  ASSERT_TRUE(handle.hasValue());
  ON_CALL(*policy_, select(_, "video0", 6, _, CurrentLaneState::Available))
      .WillByDefault(Return(planTo("video1", 10s)));
  publish("video0", 6);
  publish("video0", 7);
  ASSERT_EQ(sent_, (std::vector<Sent>{{6, "video0", "v0"}}));

  EXPECT_CALL(*policy_, select(_, "video0", 7, _, CurrentLaneState::Available))
      .WillOnce(Return(std::nullopt));
  manager_->onPolicyChanged(Role::Video);
  publish("video1", 7);
  EXPECT_EQ(
      sent_, (std::vector<Sent>{{6, "video0", "v0"}, {7, "video0", "v0"}}));
  EXPECT_EQ(outcomes_, (std::vector<Kind>{Kind::Prepared, Kind::Cancelled}));
}

TEST_F(LaneManagerTest, HeldBufferOverflowEndsOnlyTheAffectedSubscription) {
  LaneManagerAbrOptions abr;
  abr.holdLimits.bytes = 128;
  manager_ = std::make_shared<MoQLaneManager>(
      proxy_, kBroadcast, kMaxWait, std::move(abr));
  ON_CALL(*policy_, select(_, "video0", 6, _, CurrentLaneState::Available))
      .WillByDefault(Return(planTo("video1", 10s)));
  auto handle = subscribe(Role::Video);
  ASSERT_TRUE(handle.hasValue());
  publish("video0", 6);
  auto held = lanes_.at("video0")->beginSubgroup(7, 0, 0, {});
  ASSERT_TRUE(held.hasValue());
  EXPECT_CALL(*client_, publishDone(_)).WillOnce(Return(folly::unit));
  EXPECT_CALL(*handles_.at("video0"), unsubscribe(testing::_));
  EXPECT_CALL(*handles_.at("video1"), unsubscribe(testing::_));

  auto result =
      held.value()->object(0, folly::IOBuf::copyBuffer(std::string(256, 'x')));
  ASSERT_TRUE(result.hasError());
  EXPECT_EQ(result.error().code, MoQPublishError::TOO_FAR_BEHIND);
  evb_.loopOnce(EVLOOP_NONBLOCK);

  EXPECT_EQ(sent_, (std::vector<Sent>{{6, "video0", "v0"}}));
  EXPECT_TRUE(subscribe(Role::Video, 2).hasValue());
}

TEST_F(LaneManagerTest, HeldBufferLimitCoversAllHeldSubgroups) {
  LaneManagerAbrOptions abr;
  abr.holdLimits.bytes = 200;
  manager_ = std::make_shared<MoQLaneManager>(
      proxy_, kBroadcast, kMaxWait, std::move(abr));
  ON_CALL(*policy_, select(_, "video0", 6, _, CurrentLaneState::Available))
      .WillByDefault(Return(planTo("video1", 10s)));
  auto handle = subscribe(Role::Video);
  ASSERT_TRUE(handle.hasValue());
  publish("video0", 6);
  auto first = lanes_.at("video0")->beginSubgroup(7, 0, 0, {});
  auto second = lanes_.at("video0")->beginSubgroup(7, 1, 0, {});
  ASSERT_TRUE(first.hasValue());
  ASSERT_TRUE(second.hasValue());
  ASSERT_TRUE(first.value()
                  ->object(0, folly::IOBuf::copyBuffer(std::string(60, 'a')))
                  .hasValue());
  EXPECT_CALL(*client_, publishDone(_)).WillOnce(Return(folly::unit));

  EXPECT_TRUE(second.value()
                  ->object(0, folly::IOBuf::copyBuffer(std::string(60, 'b')))
                  .hasError());
  evb_.loopOnce(EVLOOP_NONBLOCK);
  EXPECT_EQ(sent_, (std::vector<Sent>{{6, "video0", "v0"}}));
}

TEST_F(LaneManagerTest, TooManyHeldSubgroupsEndTheSubscription) {
  LaneManagerAbrOptions abr;
  abr.holdLimits.subgroups = 1;
  manager_ = std::make_shared<MoQLaneManager>(
      proxy_, kBroadcast, kMaxWait, std::move(abr));
  ON_CALL(*policy_, select(_, "video0", 6, _, CurrentLaneState::Available))
      .WillByDefault(Return(planTo("video1", 10s)));
  auto handle = subscribe(Role::Video);
  ASSERT_TRUE(handle.hasValue());
  publish("video0", 6);
  ASSERT_TRUE(lanes_.at("video0")->beginSubgroup(7, 0, 0, {}).hasValue());
  EXPECT_CALL(*client_, publishDone(_)).WillOnce(Return(folly::unit));

  EXPECT_TRUE(lanes_.at("video0")->beginSubgroup(7, 1, 0, {}).hasError());
  evb_.loopOnce(EVLOOP_NONBLOCK);
}

TEST_F(LaneManagerTest, HeldReplayFailureIsReportedToTheClient) {
  ON_CALL(*policy_, select(_, "video0", 6, _, CurrentLaneState::Available))
      .WillByDefault(Return(planTo("video1", 1ms)));
  auto handle = subscribe(Role::Video);
  ASSERT_TRUE(handle.hasValue());
  publish("video0", 6);
  publish("video0", 7);
  auto rejected = std::make_shared<NiceMock<MockSubgroupConsumer>>();
  ON_CALL(*rejected, object(_, _, _, _))
      .WillByDefault(Return(
          folly::makeUnexpected(
              MoQPublishError{
                  MoQPublishError::WRITE_ERROR, "downstream closed"})));
  EXPECT_CALL(*client_, beginSubgroup(7, _, _, _)).WillOnce(Return(rejected));
  EXPECT_CALL(*client_, publishDone(_)).WillOnce(Return(folly::unit));

  evb_.loop();

  EXPECT_EQ(sent_, (std::vector<Sent>{{6, "video0", "v0"}}));
  EXPECT_TRUE(subscribe(Role::Video, 2).hasValue());
}

TEST_F(LaneManagerTest, LanesNeedSubgroupStreams) {
  auto handle = subscribe(Role::Video);
  ASSERT_TRUE(handle.hasValue());
  ObjectHeader header;
  EXPECT_TRUE(lanes_.at("video0")
                  ->objectStream(header, folly::IOBuf::copyBuffer("x"))
                  .hasError());
  EXPECT_TRUE(lanes_.at("video0")
                  ->datagram(header, folly::IOBuf::copyBuffer("x"))
                  .hasError());
  EXPECT_TRUE(sent_.empty());
}

TEST_F(LaneManagerTest, MissingPolicyReleasesRoleBeforeAnyUpstreamWork) {
  auto request = SubscribeRequest::make(FullTrackName{kBroadcast, "video"});
  auto rejected =
      run(manager_->subscribe(request, client_, Role::Video, nullptr));
  ASSERT_TRUE(rejected.hasError());
  EXPECT_TRUE(upstreamSubscriptions_.empty());
  EXPECT_TRUE(upstreamFetches_.empty());
  EXPECT_TRUE(subscribe(Role::Video, 2).hasValue());
}

TEST_F(LaneManagerTest, SubscribeOkComesFromTheLaneUnderTheClientAlias) {
  auto handle = subscribe(Role::Video);
  ASSERT_TRUE(handle.hasValue());

  const auto& ok = handle.value()->subscribeOk();
  EXPECT_EQ(ok.requestID, RequestID(1));
  EXPECT_EQ(ok.trackAlias, TrackAlias(1));
  EXPECT_EQ(ok.largest, (AbsoluteLocation{5, 3}));
  // Set first, so lane objects that beat the SUBSCRIBE_OK can be forwarded.
  EXPECT_EQ(aliasAtSubscribe_.at("video0"), TrackAlias(1));
}

const std::string kDescribedCatalog = R"({"tracks":[
{"name":"video0","role":"video","altGroup":0,"codec":"avc1.42e01e","bitrate":400000,"avgBitrate":300000,"width":640,"height":360,"initRef":"v0"},
{"name":"video1","role":"video","altGroup":0,"codec":"avc1.640028","bitrate":2500000,"avgBitrate":2000000,"width":1920,"height":1080,"initRef":"v1"},
{"name":"audio0","role":"audio","codec":"mp4a.40.2","bitrate":128000,"samplerate":48000,"initRef":"a0"}],
"initDataList":[{"id":"v0","type":"inline","data":"djA="},
{"id":"v1","type":"inline","data":"djE="},{"id":"a0","type":"inline","data":"YTA="}]})";

LaneManagerAbrOptions describingLanes() {
  LaneManagerAbrOptions abr;
  abr.describeLanes = true;
  return abr;
}

TEST_F(LaneManagerTest, SubscribeOkKeepsTheLanesPropertiesWithoutDescribing) {
  laneTrackProperties_.insertMutableExtension(
      Extension{kDeliveryTimeoutExtensionType, uint64_t(500)});
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());

  EXPECT_EQ(video.value()->subscribeOk().extensions, laneTrackProperties_);
}

TEST_F(LaneManagerTest, DescribedSubscribeOkNamesTheStartLaneAndItsSet) {
  servedCatalog_ = kDescribedCatalog;
  laneTrackProperties_.insertMutableExtension(
      Extension{kDeliveryTimeoutExtensionType, uint64_t(500)});
  manager_ = std::make_shared<MoQLaneManager>(
      proxy_, kBroadcast, kMaxWait, describingLanes());
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());

  const auto& properties = video.value()->subscribeOk().extensions;
  EXPECT_EQ(properties.getIntExtension(kDeliveryTimeoutExtensionType), 500);
  EXPECT_EQ(byteProperty(properties, kLaneNameExtensionType), "video0");
  const auto described = byteProperty(properties, kSwitchingSetExtensionType);
  ASSERT_TRUE(described);
  EXPECT_EQ(folly::parseJson(*described), folly::parseJson(R"([
{"name":"video0","codec":"avc1.42e01e","bitrate":400000,"avgBitrate":300000,"width":640,"height":360},
{"name":"video1","codec":"avc1.640028","bitrate":2500000,"avgBitrate":2000000,"width":1920,"height":1080}])"));
}

TEST_F(LaneManagerTest, DescribedAudioSetCarriesTheSampleRate) {
  servedCatalog_ = kDescribedCatalog;
  manager_ = std::make_shared<MoQLaneManager>(
      proxy_, kBroadcast, kMaxWait, describingLanes());
  auto audio = subscribe(Role::Audio);
  ASSERT_TRUE(audio.hasValue());

  const auto& properties = audio.value()->subscribeOk().extensions;
  EXPECT_EQ(byteProperty(properties, kLaneNameExtensionType), "audio0");
  const auto described = byteProperty(properties, kSwitchingSetExtensionType);
  ASSERT_TRUE(described);
  EXPECT_EQ(
      folly::parseJson(*described),
      folly::parseJson(
          R"([{"name":"audio0","codec":"mp4a.40.2","bitrate":128000,"samplerate":48000}])"));
}

TEST_F(LaneManagerTest, DescribedSetTooLongForAPropertyIsLeftOut) {
  const std::string codec(100, 'c');
  std::string tracks;
  for (int lane = 0; lane < 10; ++lane) {
    const auto name = "video" + std::to_string(lane);
    tracks += std::string(lane ? "," : "") + R"({"name":")" + name +
        R"(","role":"video","altGroup":0,"codec":")" + codec +
        R"(","bitrate":)" + std::to_string((lane + 1) * 100000) +
        R"(,"initRef":"v0"})";
  }
  servedCatalog_ = R"({"tracks":[)" + tracks +
      R"(],"initDataList":[{"id":"v0","type":"inline","data":"djA="}]})";
  laneTrackProperties_.insertMutableExtension(
      Extension{kSwitchingSetExtensionType, folly::IOBuf::copyBuffer("[]")});
  manager_ = std::make_shared<MoQLaneManager>(
      proxy_, kBroadcast, kMaxWait, describingLanes());
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());

  const auto& properties = video.value()->subscribeOk().extensions;
  EXPECT_EQ(byteProperty(properties, kLaneNameExtensionType), "video0");
  EXPECT_EQ(byteProperty(properties, kSwitchingSetExtensionType), std::nullopt);
}

TEST_F(LaneManagerTest, DescribedSubscribeOkReplacesUpstreamLaneProperties) {
  servedCatalog_ = kDescribedCatalog;
  laneTrackProperties_.insertMutableExtension(laneName("stale"));
  laneTrackProperties_.insertMutableExtension(
      Extension{kSwitchingSetExtensionType, folly::IOBuf::copyBuffer("[]")});
  laneTrackProperties_.insertMutableExtension(
      Extension{kDeliveryTimeoutExtensionType, uint64_t(500)});
  manager_ = std::make_shared<MoQLaneManager>(
      proxy_, kBroadcast, kMaxWait, describingLanes());
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());

  const auto& properties = video.value()->subscribeOk().extensions;
  EXPECT_EQ(properties.getIntExtension(kDeliveryTimeoutExtensionType), 500);
  EXPECT_EQ(countMutable(properties, kLaneNameExtensionType), 1);
  EXPECT_EQ(byteProperty(properties, kLaneNameExtensionType), "video0");
  EXPECT_EQ(countMutable(properties, kSwitchingSetExtensionType), 1);
  EXPECT_NE(byteProperty(properties, kSwitchingSetExtensionType), "[]");
}

TEST_F(LaneManagerTest, DescribedSubscribeOkKeepsAnImmutableUpstreamLaneName) {
  servedCatalog_ = kDescribedCatalog;
  laneTrackProperties_.insertImmutableExtension(laneName("upstream"));
  manager_ = std::make_shared<MoQLaneManager>(
      proxy_, kBroadcast, kMaxWait, describingLanes());
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());

  const auto& properties = video.value()->subscribeOk().extensions;
  EXPECT_EQ(
      properties.getImmutableExtensions(),
      laneTrackProperties_.getImmutableExtensions());
  EXPECT_EQ(countMutable(properties, kLaneNameExtensionType), 0);
  EXPECT_EQ(countMutable(properties, kSwitchingSetExtensionType), 1);
}

TEST_F(LaneManagerTest, DescribedSubscribeOkStaysWithinAControlMessage) {
  servedCatalog_ = kDescribedCatalog;
  for (uint64_t type = 0x41; type < 0x41 + 2 * 64; type += 2) {
    laneTrackProperties_.insertMutableExtension(
        Extension{type, folly::IOBuf::copyBuffer(std::string(1020, 'p'))});
  }
  manager_ = std::make_shared<MoQLaneManager>(
      proxy_, kBroadcast, kMaxWait, describingLanes());
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());

  const auto& ok = video.value()->subscribeOk();
  EXPECT_EQ(ok.extensions, laneTrackProperties_);
  const MoQFrameWriter writer(kVersionDraft18);
  folly::IOBufQueue frame{folly::IOBufQueue::cacheChainLength()};
  EXPECT_TRUE(writer.writeSubscribeOk(frame, ok).hasValue());
  auto decorated = ok;
  decorated.extensions.insertMutableExtension(
      Extension{
          kSwitchingSetExtensionType,
          folly::IOBuf::copyBuffer(std::string(400, 'j'))});
  EXPECT_FALSE(writer.writeSubscribeOk(frame, decorated).hasValue());
}

TEST_F(LaneManagerTest, DescribedLanesReplaceUpstreamLaneNamesOnObjects) {
  manager_ = std::make_shared<MoQLaneManager>(
      proxy_, kBroadcast, kMaxWait, describingLanes());
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  Extensions staleFirst;
  staleFirst.insertMutableExtension(Extension{2, uint64_t(9)});
  staleFirst.insertMutableExtension(laneName("stale"));
  Extensions staleLater;
  staleLater.insertMutableExtension(laneName("stale"));
  Extensions immutableFirst;
  immutableFirst.insertImmutableExtension(laneName("upstream"));

  auto live = lanes_.at("video0")->beginSubgroup(6, 0, kDefaultPriority, {});
  ASSERT_TRUE(live.hasValue());
  EXPECT_TRUE(live.value()
                  ->object(0, folly::IOBuf::copyBuffer("a"), staleFirst, false)
                  .hasValue());
  EXPECT_TRUE(live.value()
                  ->object(1, folly::IOBuf::copyBuffer("b"), staleLater, true)
                  .hasValue());
  auto next = lanes_.at("video0")->beginSubgroup(7, 0, kDefaultPriority, {});
  ASSERT_TRUE(next.hasValue());
  EXPECT_TRUE(
      next.value()
          ->object(0, folly::IOBuf::copyBuffer("c"), immutableFirst, true)
          .hasValue());

  Extensions upstreamAndVideo0;
  upstreamAndVideo0.insertMutableExtension(Extension{2, uint64_t(9)});
  upstreamAndVideo0.insertMutableExtension(laneName("video0"));
  EXPECT_EQ(
      sentExtensions_,
      (std::vector<SentExtensions>{
          {6, true, upstreamAndVideo0},
          {6, true, noExtensions()},
          {7, true, immutableFirst}}));
}

TEST_F(LaneManagerTest, DescribedJoiningFetchDropsUpstreamLaneNames) {
  manager_ = std::make_shared<MoQLaneManager>(
      proxy_, kBroadcast, kMaxWait, describingLanes());
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  Fetch fetch(RequestID(3), RequestID(1), 1, FetchType::RELATIVE_JOINING);
  fetch.fullTrackName = FullTrackName{kBroadcast, "r--abr"};
  auto client = std::make_shared<NiceMock<MockFetchConsumer>>();
  ASSERT_TRUE(
      folly::coro::blockingWait(manager_->fetch(fetch, client, Role::Video))
          .hasValue());
  Extensions upstream;
  upstream.insertMutableExtension(Extension{2, uint64_t(9)});
  upstream.insertMutableExtension(laneName("stale"));
  Extensions kept;
  kept.insertMutableExtension(Extension{2, uint64_t(9)});

  std::vector<Extensions> sent;
  EXPECT_CALL(*client, beginObject(5, 0, 0, _, _, _))
      .WillOnce([&](uint64_t,
                    uint64_t,
                    uint64_t,
                    uint64_t,
                    Payload,
                    const Extensions& extensions) {
        sent.push_back(extensions);
        return folly::unit;
      });
  EXPECT_CALL(*client, object(_, _, _, _, _, _, _))
      .WillOnce([&](uint64_t,
                    uint64_t,
                    uint64_t,
                    Payload,
                    const Extensions& extensions,
                    bool,
                    bool) {
        sent.push_back(extensions);
        return folly::unit;
      });
  EXPECT_TRUE(
      laneFetchConsumer_
          ->beginObject(5, 0, 0, 1, folly::IOBuf::copyBuffer("a"), upstream)
          .hasValue());
  EXPECT_TRUE(
      laneFetchConsumer_
          ->object(
              5, 0, 1, folly::IOBuf::copyBuffer("b"), upstream, false, false)
          .hasValue());

  EXPECT_EQ(sent, (std::vector<Extensions>{kept, kept}));
}

TEST_F(LaneManagerTest, DescribedLanesAreNamedOnTheFirstObjectOfEachSubgroup) {
  servedCatalog_ = kDescribedCatalog;
  manager_ = std::make_shared<MoQLaneManager>(
      proxy_, kBroadcast, kMaxWait, describingLanes());
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  ON_CALL(*policy_, select(_, "video0", 6, _, CurrentLaneState::Available))
      .WillByDefault(Return(planTo("video1", 10s)));
  Extensions upstream;
  upstream.insertMutableExtension(Extension{2, uint64_t(9)});

  BeginSubgroupOptions withoutExtensions;
  withoutExtensions.includeExtensions = false;
  auto live = lanes_.at("video0")->beginSubgroup(
      6, 0, kDefaultPriority, withoutExtensions);
  ASSERT_TRUE(live.hasValue());
  EXPECT_TRUE(
      live.value()->object(0, folly::IOBuf::copyBuffer("a")).hasValue());
  EXPECT_TRUE(
      live.value()
          ->object(1, folly::IOBuf::copyBuffer("b"), noExtensions(), true)
          .hasValue());
  publish("video0", 7); // held for video1's group 7
  auto target = lanes_.at("video1")->beginSubgroup(7, 0, kDefaultPriority, {});
  ASSERT_TRUE(target.hasValue());
  EXPECT_TRUE(target.value()
                  ->object(0, folly::IOBuf::copyBuffer("c"), upstream, false)
                  .hasValue());
  EXPECT_TRUE(
      target.value()
          ->object(1, folly::IOBuf::copyBuffer("d"), noExtensions(), true)
          .hasValue());
  publish("video1", 8);

  EXPECT_EQ(outcomes_, (std::vector<Kind>{Kind::Prepared, Kind::Committed}));
  EXPECT_EQ(
      sent_,
      (std::vector<Sent>{
          {6, "a", "v0"},
          {6, "b"},
          {7, "c", "v1"},
          {7, "d"},
          {8, "video1", "v1"}}));
  Extensions video0;
  video0.insertMutableExtension(laneName("video0"));
  Extensions video1;
  video1.insertMutableExtension(laneName("video1"));
  Extensions upstreamAndVideo1 = upstream;
  upstreamAndVideo1.insertMutableExtension(laneName("video1"));
  EXPECT_EQ(
      sentExtensions_,
      (std::vector<SentExtensions>{
          {6, true, video0},
          {6, true, noExtensions()},
          {7, true, upstreamAndVideo1},
          {7, true, noExtensions()},
          {8, true, video1}}));
}

TEST_F(LaneManagerTest, LanesAreNotNamedWithoutDescribing) {
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  BeginSubgroupOptions withoutExtensions;
  withoutExtensions.includeExtensions = false;
  auto live = lanes_.at("video0")->beginSubgroup(
      6, 0, kDefaultPriority, withoutExtensions);
  ASSERT_TRUE(live.hasValue());
  EXPECT_TRUE(
      live.value()
          ->object(0, folly::IOBuf::copyBuffer("a"), noExtensions(), true)
          .hasValue());

  EXPECT_EQ(
      sentExtensions_,
      (std::vector<SentExtensions>{{6, false, noExtensions()}}));
}

TEST_F(LaneManagerTest, DescribedLanesCarryTheEncodingTheCatalogNamesThem) {
  // Production ABR lanes are named after their encoding (`<app>-v`), the name
  // DASH and OIL give the same encoding; the relay passes it on as is.
  servedCatalog_ = R"({"tracks":[
{"name":"live-ld-v","role":"video","altGroup":0,"codec":"avc1.4d401e","bitrate":400000,"width":640,"height":360,"initRef":"v0"},
{"name":"live-hd-v","role":"video","altGroup":0,"codec":"avc1.4d401f","bitrate":1400000,"width":1280,"height":720,"initRef":"v1"}],
"initDataList":[{"id":"v0","type":"inline","data":"djA="},{"id":"v1","type":"inline","data":"djE="}]})";
  manager_ = std::make_shared<MoQLaneManager>(
      proxy_, kBroadcast, kMaxWait, describingLanes());
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());

  const auto& properties = video.value()->subscribeOk().extensions;
  EXPECT_EQ(byteProperty(properties, kLaneNameExtensionType), "live-ld-v");
  const auto described = byteProperty(properties, kSwitchingSetExtensionType);
  ASSERT_TRUE(described);
  EXPECT_EQ(folly::parseJson(*described), folly::parseJson(R"([
{"name":"live-ld-v","codec":"avc1.4d401e","bitrate":400000,"width":640,"height":360},
{"name":"live-hd-v","codec":"avc1.4d401f","bitrate":1400000,"width":1280,"height":720}])"));

  auto live = lanes_.at("live-ld-v")->beginSubgroup(6, 0, kDefaultPriority, {});
  ASSERT_TRUE(live.hasValue());
  EXPECT_TRUE(
      live.value()
          ->object(0, folly::IOBuf::copyBuffer("a"), noExtensions(), true)
          .hasValue());
  Extensions named;
  named.insertMutableExtension(laneName("live-ld-v"));
  EXPECT_EQ(sentExtensions_, (std::vector<SentExtensions>{{6, true, named}}));
}

TEST_F(LaneManagerTest, ForwardsInitOnTheFirstObjectOfEverySubgroup) {
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  for (uint64_t group : {6, 7}) {
    Extensions expectedExtensions;
    if (group == 7) {
      expectedExtensions.insertMutableExtension(Extension{2, uint64_t(9)});
    }
    auto clientSubgroup = std::make_shared<NiceMock<MockSubgroupConsumer>>();
    EXPECT_CALL(
        *client_,
        beginSubgroup(
            group,
            0,
            _,
            testing::Field(
                &BeginSubgroupOptions::includeExtensions, group == 7)))
        .WillOnce(Return(clientSubgroup));
    std::vector<std::string> payloads;
    EXPECT_CALL(*clientSubgroup, object(_, _, _, _))
        .Times(group == 6 ? 2 : 1)
        .WillRepeatedly(
            [&](uint64_t, Payload payload, const Extensions& extensions, bool) {
              payloads.push_back(payload->to<std::string>());
              EXPECT_EQ(extensions, expectedExtensions);
              return folly::unit;
            });
    if (group == 7) {
      EXPECT_CALL(*clientSubgroup, beginObject(0, 4, _, _))
          .WillOnce([&](uint64_t,
                        uint64_t,
                        Payload payload,
                        const Extensions& extensions) {
            payloads.push_back(payload->to<std::string>());
            EXPECT_EQ(extensions, expectedExtensions);
            return folly::unit;
          });
      EXPECT_CALL(*clientSubgroup, objectPayload(_, false))
          .WillOnce([](Payload payload, bool) {
            EXPECT_EQ(payload->to<std::string>(), "ab");
            return ObjectPublishStatus::DONE;
          });
    }

    BeginSubgroupOptions options;
    options.includeExtensions = group == 7;
    auto subgroup =
        lanes_.at("video0")->beginSubgroup(group, 0, kDefaultPriority, options);
    ASSERT_TRUE(subgroup.hasValue());
    if (group == 6) {
      EXPECT_TRUE(subgroup.value()
                      ->object(0, folly::IOBuf::copyBuffer("a"))
                      .hasValue());
    } else {
      EXPECT_TRUE(subgroup.value()
                      ->beginObject(0, 2, nullptr, expectedExtensions)
                      .hasValue());
      EXPECT_TRUE(subgroup.value()
                      ->objectPayload(folly::IOBuf::copyBuffer("ab"), false)
                      .hasValue());
    }
    EXPECT_TRUE(
        subgroup.value()
            ->object(1, folly::IOBuf::copyBuffer("c"), expectedExtensions, true)
            .hasValue());

    EXPECT_EQ(
        payloads, (std::vector<std::string>{group == 6 ? "v0a" : "v0", "c"}));
  }
}

TEST_F(LaneManagerTest, EmptyObjectsReceiveInitButStatusesRemainUnchanged) {
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  auto empty = lanes_.at("video0")->beginSubgroup(6, 0, kDefaultPriority, {});
  ASSERT_TRUE(empty.hasValue());
  EXPECT_TRUE(empty.value()->object(0, nullptr).hasValue());
  EXPECT_TRUE(
      empty.value()
          ->object(1, folly::IOBuf::copyBuffer("tail"), noExtensions(), true)
          .hasValue());
  EXPECT_EQ(sent_, (std::vector<Sent>{{6, "", "v0"}, {6, "tail"}}));

  auto status = std::make_shared<testing::StrictMock<MockSubgroupConsumer>>();
  EXPECT_CALL(*client_, beginSubgroup(7, 0, _, _)).WillOnce(Return(status));
  EXPECT_CALL(*status, endOfGroup(0)).WillOnce(Return(folly::unit));
  auto stream = lanes_.at("video0")->beginSubgroup(7, 0, kDefaultPriority, {});
  ASSERT_TRUE(stream.hasValue());
  EXPECT_TRUE(stream.value()->endOfGroup(0).hasValue());
}

TEST_F(LaneManagerTest, ReorderedFirstObjectsKeepTheirOwnLanesInit) {
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  ON_CALL(*policy_, select(_, "video0", 6, _, CurrentLaneState::Available))
      .WillByDefault(Return(planTo("video1", 10s)));
  auto oldGroup =
      lanes_.at("video0")->beginSubgroup(6, 0, kDefaultPriority, {});
  ASSERT_TRUE(oldGroup.hasValue());
  auto targetGroup = lanes_.at("video1")->beginSubgroup(
      7, 0, kDefaultPriority, {.beginsWithFirstObject = true});
  ASSERT_TRUE(targetGroup.hasValue());
  EXPECT_TRUE(sent_.empty());

  publish("video1", 8);
  EXPECT_TRUE(
      targetGroup.value()
          ->object(0, folly::IOBuf::copyBuffer("video1"), noExtensions(), true)
          .hasValue());
  EXPECT_TRUE(
      oldGroup.value()
          ->object(0, folly::IOBuf::copyBuffer("video0"), noExtensions(), true)
          .hasValue());

  EXPECT_EQ(
      sent_,
      (std::vector<Sent>{
          {8, "video1", "v1"}, {7, "video1", "v1"}, {6, "video0", "v0"}}));
  EXPECT_EQ(outcomes_, (std::vector<Kind>{Kind::Prepared, Kind::Committed}));
}

TEST_F(LaneManagerTest, JoiningFetchGoesToTheInitialLaneWithItsInit) {
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  Fetch fetch(RequestID(3), RequestID(1), 1, FetchType::RELATIVE_JOINING);
  fetch.fullTrackName = FullTrackName{kBroadcast, "r--abr"};
  auto client = std::make_shared<NiceMock<MockFetchConsumer>>();
  ASSERT_TRUE(
      folly::coro::blockingWait(manager_->fetch(fetch, client, Role::Video))
          .hasValue());

  EXPECT_EQ(laneFetch_->fullTrackName.trackName, "video0");
  EXPECT_EQ(
      std::get<JoiningFetch>(laneFetch_->args).joiningRequestID, RequestID(1));
  std::vector<std::string> payloads;
  EXPECT_CALL(*client, endOfGroup(4, 0, 0, false))
      .WillOnce(Return(folly::unit));
  EXPECT_CALL(*client, beginObject(5, 0, 0, 4, _, _))
      .WillOnce([&](uint64_t,
                    uint64_t,
                    uint64_t,
                    uint64_t,
                    Payload payload,
                    const Extensions& extensions) {
        payloads.push_back(payload->to<std::string>());
        EXPECT_TRUE(extensions.empty());
        return folly::unit;
      });
  EXPECT_CALL(*client, objectPayload(_, false))
      .WillOnce([&](Payload payload, bool) {
        payloads.push_back(payload->to<std::string>());
        return ObjectPublishStatus::DONE;
      });
  EXPECT_CALL(*client, object(_, _, _, _, _, _, _))
      .WillOnce([&](uint64_t,
                    uint64_t,
                    uint64_t,
                    Payload payload,
                    const Extensions& extensions,
                    bool,
                    bool) {
        payloads.push_back(payload->to<std::string>());
        EXPECT_TRUE(extensions.empty());
        return folly::unit;
      });
  EXPECT_TRUE(laneFetchConsumer_->endOfGroup(4, 0, 0, false).hasValue());
  EXPECT_TRUE(
      laneFetchConsumer_->beginObject(5, 0, 0, 2, folly::IOBuf::copyBuffer("a"))
          .hasValue());
  EXPECT_TRUE(
      laneFetchConsumer_->objectPayload(folly::IOBuf::copyBuffer("b"), false)
          .hasValue());
  EXPECT_TRUE(laneFetchConsumer_->object(5, 0, 1, folly::IOBuf::copyBuffer("c"))
                  .hasValue());
  EXPECT_EQ(payloads, (std::vector<std::string>{"v0a", "b", "c"}));
  EXPECT_EQ(subscribeAttempts_.at("video0"), 1);
}

TEST_F(LaneManagerTest, JoiningFetchPreservesClientRequestParameters) {
  auto video = subscribe(Role::Video, 42);
  ASSERT_TRUE(video.hasValue());
  Fetch fetch(
      RequestID(3),
      std::nullopt,
      2,
      FetchType::RELATIVE_JOINING,
      7,
      GroupOrder::NewestFirst,
      {Parameter{
          static_cast<uint64_t>(TrackRequestParamKey::AUTHORIZATION_TOKEN),
          AuthToken{0, "fetch-token", true}}});
  fetch.fullTrackName = FullTrackName{kBroadcast, "r--abr"};
  fetch.includeProperties = false;

  ASSERT_TRUE(run(manager_->fetch(
                      std::move(fetch),
                      std::make_shared<NiceMock<MockFetchConsumer>>(),
                      Role::Video))
                  .hasValue());

  ASSERT_TRUE(laneFetch_);
  EXPECT_EQ(laneFetch_->requestID, RequestID(3));
  EXPECT_EQ(laneFetch_->fullTrackName, (FullTrackName{kBroadcast, "video0"}));
  const auto& joining = std::get<JoiningFetch>(laneFetch_->args);
  EXPECT_EQ(joining.joiningRequestID, RequestID(42));
  EXPECT_EQ(joining.joiningStart, 2);
  EXPECT_EQ(joining.fetchType, FetchType::RELATIVE_JOINING);
  EXPECT_EQ(laneFetch_->priority, 7);
  EXPECT_EQ(laneFetch_->groupOrder, GroupOrder::NewestFirst);
  EXPECT_FALSE(laneFetch_->includeProperties);
  ASSERT_EQ(laneFetch_->params.size(), 1);
  EXPECT_EQ(laneFetch_->params.at(0).asAuthToken.tokenValue, "fetch-token");
}

class LaneManagerLaneExceptionTest : public LaneManagerTest {
 protected:
  void SetUp() override {
    LaneManagerTest::SetUp();
    ON_CALL(*proxy_, subscribe(_, _))
        .WillByDefault(
            testing::Invoke(
                this, &LaneManagerLaneExceptionTest::answerWithException));
  }

  folly::coro::movable_task<Publisher::SubscribeResult> answerWithException(
      SubscribeRequest request,
      std::shared_ptr<TrackConsumer> consumer) {
    if (request.fullTrackName.trackName != "catalog") {
      co_await folly::coro::co_reschedule_on_current_executor;
      if (failAll_ || request.fullTrackName.trackName == "video0") {
        co_yield folly::coro::co_error(
            std::runtime_error("lane subscribe failed"));
      }
      co_await folly::coro::co_reschedule_on_current_executor;
    }
    co_return co_await answerSubscribe(std::move(request), std::move(consumer));
  }

  folly::coro::movable_task<folly::Try<Publisher::SubscribeResult>>
  startVideo() {
    auto request = SubscribeRequest::make(FullTrackName{kBroadcast, "r--abr"});
    request.requestID = 1;
    co_return co_await folly::coro::co_awaitTry(
        folly::coro::timeout(
            manager_->subscribe(
                std::move(request), client_, Role::Video, policy_),
            5s));
  }

  bool failAll_{false};
};

TEST_F(LaneManagerLaneExceptionTest, LaneExceptionKeepsWaitingForAHealthyLane) {
  auto result = run(startVideo());
  ASSERT_TRUE(result.hasValue());
  ASSERT_TRUE(result->hasValue());

  publish("video1", 6);

  EXPECT_EQ(sent_, (std::vector<Sent>{{6, "video1", "v1"}}));
}

TEST_F(LaneManagerLaneExceptionTest, AllLaneExceptionsReturnSubscribeError) {
  failAll_ = true;

  auto result = run(startVideo());

  ASSERT_TRUE(result.hasValue());
  ASSERT_TRUE(result->hasError());
  EXPECT_EQ(result->error().requestID, RequestID(1));
  EXPECT_EQ(result->error().errorCode, RequestErrorCode::INTERNAL_ERROR);
  EXPECT_THAT(
      result->error().reasonPhrase,
      testing::HasSubstr("lane subscribe failed"));
}

TEST_F(LaneManagerTest, TransientInitialFailureRetriesBeforeSubscribeOk) {
  subscribeFailures_["audio0"] = 1;

  EXPECT_TRUE(subscribe(Role::Audio).hasValue());

  EXPECT_EQ(subscribeAttempts_.at("audio0"), 2);
}

TEST_F(LaneManagerTest, InitialTransientFailureWaitsForTheSelectedLane) {
  subscribeFailures_["video0"] = 1;
  EXPECT_CALL(*policy_, initialLane(_)).WillOnce(Return("video0"));

  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  EXPECT_EQ(subscribeAttempts_.at("video0"), 2);
  publish("video1", 6);
  EXPECT_TRUE(sent_.empty());
  publish("video0", 6);

  EXPECT_EQ(sent_, (std::vector<Sent>{{6, "video0", "v0"}}));
}

TEST_F(LaneManagerTest, AdoptsAHealthyLaneBeforeTheFirstLiveGroup) {
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  EXPECT_CALL(*client_, publishDone(_)).Times(0);

  lanes_.at("video0")->publishDone(
      PublishDone{RequestID(1), PublishDoneStatusCode::GOING_AWAY, 0, ""});
  publish("video1", 6);

  EXPECT_EQ(sent_.back().payload, "v1video1");
}

TEST_F(LaneManagerTest, SkipsADroppedGroupWhenAdoptingTheFirstLiveLane) {
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  EXPECT_CALL(*client_, publishDone(_)).Times(0);
  publish("video1", 11);
  ASSERT_TRUE(sent_.empty());

  ASSERT_TRUE(
      lanes_.at("video0")
          ->publishDone(
              PublishDone{
                  RequestID(1), PublishDoneStatusCode::GOING_AWAY, 0, ""})
          .hasValue());
  publish("video1", 11, 1);
  EXPECT_TRUE(sent_.empty());
  publish("video1", 12);
  publish("video1", 12, 1);

  EXPECT_EQ(
      sent_, (std::vector<Sent>{{12, "video1", "v1"}, {12, "video1", "v1"}}));
}

class LaneManagerEarlyDataTest : public LaneManagerTest {
 protected:
  void TearDown() override {
    acceptPreferred_.post();
    acceptEarly_.post();
    evb_.loop();
    LaneManagerTest::TearDown();
  }

  void SetUp() override {
    LaneManagerTest::SetUp();
    ON_CALL(*policy_, initialLane(_)).WillByDefault(Return("video0"));
    ON_CALL(*proxy_, subscribe(_, _))
        .WillByDefault([this](
                           SubscribeRequest request,
                           std::shared_ptr<TrackConsumer> consumer) {
          return answerWithEarlyData(std::move(request), std::move(consumer));
        });
  }

  folly::coro::movable_task<Publisher::SubscribeResult> answerWithEarlyData(
      SubscribeRequest request,
      std::shared_ptr<TrackConsumer> consumer) {
    const auto name = request.fullTrackName.trackName;
    if (name == "video0") {
      co_await acceptPreferred_;
    }
    auto result =
        co_await answerSubscribe(std::move(request), std::move(consumer));
    if (name == "video1") {
      if (keepEarlySubgroup_ && result.hasValue()) {
        auto opened = lanes_.at("video1")->beginSubgroup(6, 0, 0, {});
        EXPECT_TRUE(opened.hasValue());
        if (opened.hasValue()) {
          earlySubgroup_ = std::move(opened.value());
          earlySubgroup_->object(0, folly::IOBuf::copyBuffer("head"));
        }
      } else if (sendEarlyData_) {
        publish("video1", 6);
      }
      earlyData_.post();
      co_await acceptEarly_;
    }
    co_return result;
  }

  folly::coro::movable_task<void> releaseReplies(bool acceptEarly) {
    co_await earlyData_;
    if (removeEarlyLane_) {
      auto update = lanes_.at("catalog")->beginSubgroup(6, 0, 0, {});
      EXPECT_TRUE(update.hasValue());
      EXPECT_TRUE(update.value()
                      ->object(0, folly::IOBuf::copyBuffer(kOnlyVideo0Catalog))
                      .hasValue());
    }
    if (acceptEarly) {
      acceptEarly_.post();
    }
    acceptPreferred_.post();
  }

  Publisher::SubscribeResult subscribeAfterEarlyData(bool acceptEarly) {
    auto request = SubscribeRequest::make(FullTrackName{kBroadcast, "r--abr"});
    request.requestID = 1;
    auto results =
        run(folly::coro::timeout(
            folly::coro::collectAll(
                manager_->subscribe(request, client_, Role::Video, policy_),
                releaseReplies(acceptEarly)),
            5s));
    return std::move(std::get<0>(results));
  }

  folly::coro::Baton acceptPreferred_;
  folly::coro::Baton acceptEarly_;
  folly::coro::Baton earlyData_;
  std::shared_ptr<SubgroupConsumer> earlySubgroup_;
  bool keepEarlySubgroup_{false};
  bool sendEarlyData_{true};
  bool removeEarlyLane_{false};
};

TEST_F(LaneManagerEarlyDataTest, EarlyBackupDoesNotReplaceTheInitialLane) {
  EXPECT_CALL(*policy_, initialLane(_)).WillOnce(Return("video0"));
  auto video = subscribeAfterEarlyData(true);
  ASSERT_TRUE(video.hasValue());
  ASSERT_TRUE(sent_.empty());

  Fetch fetch(RequestID(3), RequestID(1), 0, FetchType::RELATIVE_JOINING);
  fetch.fullTrackName = FullTrackName{kBroadcast, "r--abr"};
  ASSERT_TRUE(run(manager_->fetch(
                      std::move(fetch),
                      std::make_shared<NiceMock<MockFetchConsumer>>(),
                      Role::Video))
                  .hasValue());
  ASSERT_TRUE(laneFetch_);
  EXPECT_EQ(laneFetch_->fullTrackName.trackName, "video0");
  publish("video0", 6);
  publish("video1", 7);

  EXPECT_EQ(sent_, (std::vector<Sent>{{6, "video0", "v0"}}));
  EXPECT_TRUE(outcomes_.empty());
}

TEST_F(LaneManagerEarlyDataTest, EarlyFailureSurvivesReplacementRetry) {
  std::vector<std::string> initialChoices;
  ON_CALL(*policy_, initialLane(_))
      .WillByDefault([&](const SwitchingSet& lanes) {
        const std::string chosen = lanes.find("video1") ? "video1" : "video0";
        initialChoices.push_back(chosen);
        return chosen;
      });
  EXPECT_CALL(*policy_, select(_, "video1", 6, _, _))
      .Times(testing::AtLeast(1))
      .WillRepeatedly(
          [](const SwitchingSet& lanes,
             std::string_view live,
             uint64_t,
             Clock::time_point,
             CurrentLaneState state) -> std::optional<SwitchPlan> {
            EXPECT_EQ(state, CurrentLaneState::Unavailable);
            if (state == CurrentLaneState::Available && !lanes.find(live)) {
              return std::nullopt;
            }
            return lanes.find("video0") ? std::optional(planTo("video0", 10s))
                                        : std::nullopt;
          });
  auto endEarly = [this]() -> folly::coro::movable_task<void> {
    co_await earlyData_;
    EXPECT_TRUE(
        lanes_.at("video1")
            ->publishDone(
                PublishDone{
                    RequestID(1), PublishDoneStatusCode::UNAUTHORIZED, 0, ""})
            .hasValue());
    acceptEarly_.post();
    acceptPreferred_.post();
  };
  auto request = SubscribeRequest::make(FullTrackName{kBroadcast, "r--abr"});
  request.requestID = 1;
  auto results =
      run(folly::coro::timeout(
          folly::coro::collectAll(
              manager_->subscribe(request, client_, Role::Video, policy_),
              endEarly()),
          5s));
  auto video = std::move(std::get<0>(results));
  ASSERT_TRUE(video.hasValue());
  ASSERT_FALSE(initialChoices.empty());
  EXPECT_EQ(initialChoices.front(), "video1");
  EXPECT_EQ(initialChoices.back(), "video0");
  ASSERT_EQ(sent_, (std::vector<Sent>{{6, "video1", "v1"}}));
  ASSERT_EQ(outcomes_, (std::vector<Kind>{Kind::Prepared}));
  auto target =
      std::dynamic_pointer_cast<ManagedSubscription>(lanes_.at("video0"));
  ASSERT_TRUE(target);
  ASSERT_TRUE(
      target
          ->publishDone(
              PublishDone{
                  RequestID(1), PublishDoneStatusCode::GOING_AWAY, 0, ""})
          .hasValue());
  ASSERT_TRUE(run(folly::coro::timeout(target->subscribe(), 5s)).hasValue());

  EXPECT_CALL(*policy_, select(_, "video0", _, _, CurrentLaneState::Available))
      .Times(2)
      .WillRepeatedly(Return(std::nullopt));
  publish("video0", 7);
  publish("video0", 8);

  EXPECT_EQ(
      sent_,
      (std::vector<Sent>{
          {6, "video1", "v1"}, {7, "video0", "v0"}, {8, "video0", "v0"}}));
  EXPECT_EQ(
      outcomes_,
      (std::vector<Kind>{
          Kind::Prepared, Kind::Cancelled, Kind::Prepared, Kind::Committed}));
}

TEST_F(LaneManagerEarlyDataTest, EarlyRecoveryRestoresTheLiveLaneState) {
  ON_CALL(*policy_, initialLane(_)).WillByDefault(Return("video1"));
  EXPECT_CALL(*policy_, select(_, _, _, _, _)).Times(0);
  auto recoverEarly = [this]() -> folly::coro::movable_task<void> {
    co_await earlyData_;
    auto source =
        std::dynamic_pointer_cast<ManagedSubscription>(lanes_.at("video1"));
    EXPECT_TRUE(source);
    EXPECT_TRUE(
        source
            ->publishDone(
                PublishDone{
                    RequestID(1), PublishDoneStatusCode::GOING_AWAY, 0, ""})
            .hasValue());
    acceptEarly_.post();
    EXPECT_TRUE((co_await source->subscribe()).hasValue());
    acceptPreferred_.post();
  };
  auto request = SubscribeRequest::make(FullTrackName{kBroadcast, "r--abr"});
  request.requestID = 1;
  auto results =
      run(folly::coro::timeout(
          folly::coro::collectAll(
              manager_->subscribe(request, client_, Role::Video, policy_),
              recoverEarly()),
          5s));
  auto video = std::move(std::get<0>(results));
  ASSERT_TRUE(video.hasValue());
  ASSERT_TRUE(testing::Mock::VerifyAndClearExpectations(policy_.get()));
  EXPECT_CALL(*policy_, select(_, "video1", 7, _, CurrentLaneState::Available))
      .WillOnce(Return(std::nullopt));

  publish("video1", 7);

  EXPECT_EQ(sent_.back(), (Sent{7, "video1", "v1"}));
  EXPECT_TRUE(outcomes_.empty());
}

TEST_F(LaneManagerEarlyDataTest, PendingBackupDataIsDroppedDuringStartup) {
  EXPECT_CALL(*policy_, initialLane(_)).WillOnce(Return("video0"));
  auto video = subscribeAfterEarlyData(false);
  ASSERT_TRUE(video.hasValue());
  ASSERT_TRUE(sent_.empty());
  EXPECT_TRUE(outcomes_.empty());

  publish("video0", 6);
  publish("video0", 7);
  publish("video1", 7);

  EXPECT_EQ(
      sent_, (std::vector<Sent>{{6, "video0", "v0"}, {7, "video0", "v0"}}));
  EXPECT_TRUE(outcomes_.empty());
  acceptEarly_.post();
  evb_.loop();
}

TEST_F(LaneManagerEarlyDataTest, ReadyBackupDoesNotCompleteStartup) {
  sendEarlyData_ = false;
  EXPECT_CALL(*policy_, initialLane(_)).WillOnce(Return("video0"));
  bool completed = false;
  auto start = [&]() -> folly::coro::movable_task<Publisher::SubscribeResult> {
    // Named locals: gcc 11 mishandles temporaries in a co_await expression.
    auto request = SubscribeRequest::make(FullTrackName{kBroadcast, "r--abr"});
    auto subscribe =
        manager_->subscribe(std::move(request), client_, Role::Video, policy_);
    auto result = co_await std::move(subscribe);
    completed = true;
    co_return result;
  };
  auto release = [&]() -> folly::coro::movable_task<void> {
    co_await earlyData_;
    acceptEarly_.post();
    auto backup =
        std::dynamic_pointer_cast<ManagedSubscription>(lanes_.at("video1"));
    EXPECT_TRUE((co_await backup->subscribe()).hasValue());
    co_await folly::coro::co_reschedule_on_current_executor;
    EXPECT_FALSE(completed);
    EXPECT_TRUE(sent_.empty());
    acceptPreferred_.post();
  };
  auto results = run(
      folly::coro::timeout(folly::coro::collectAll(start(), release()), 5s));
  ASSERT_TRUE(std::get<0>(results).hasValue());
  publish("video0", 7);
  EXPECT_EQ(sent_, (std::vector<Sent>{{7, "video0", "v0"}}));
}

TEST_F(LaneManagerEarlyDataTest, ReadyBackupDoesNotBypassStartupTimeout) {
  LaneManagerAbrOptions abr;
  abr.initialLaneWait = 10ms;
  manager_ =
      std::make_shared<MoQLaneManager>(proxy_, kBroadcast, kMaxWait, abr);
  acceptEarly_.post();

  auto result = subscribe(Role::Video);

  ASSERT_TRUE(result.hasError());
  EXPECT_EQ(result.error().errorCode, RequestErrorCode::TIMEOUT);
  EXPECT_TRUE(sent_.empty());
  auto backup =
      std::dynamic_pointer_cast<ManagedSubscription>(lanes_.at("video1"));
  ASSERT_TRUE(backup);
  EXPECT_EQ(backup->state(), ManagedSubscription::State::Stopped);
}

TEST_F(LaneManagerTest, KnownLiveFailureSelectsACompatibleReplacement) {
  servedCatalog_ = R"({"tracks":[
{"name":"video0","role":"video","altGroup":0,"codec":"avc1.4d401f","bitrate":300000,"initRef":"v0"},
{"name":"video1","role":"video","altGroup":0,"codec":"avc1.640028","bitrate":600000,"initRef":"v1"},
{"name":"video2","role":"video","altGroup":0,"codec":"hvc1.1.6.L93.B0","bitrate":900000,"initRef":"v2"}],
"initDataList":[{"id":"v0","type":"inline","data":"djA="},
{"id":"v1","type":"inline","data":"djE="},{"id":"v2","type":"inline","data":"djI="}]})";
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  auto recovering =
      std::dynamic_pointer_cast<ManagedSubscription>(lanes_.at("video0"));
  ASSERT_TRUE(recovering);
  ASSERT_TRUE(lanes_.contains("video2"));
  auto incompatible =
      std::dynamic_pointer_cast<ManagedSubscription>(lanes_.at("video2"));
  ASSERT_TRUE(incompatible);
  ASSERT_TRUE(
      run(folly::coro::timeout(incompatible->subscribe(), 5s)).hasValue());
  auto oldGroup =
      lanes_.at("video0")->beginSubgroup(6, 0, kDefaultPriority, {});
  ASSERT_TRUE(oldGroup.hasValue());
  ASSERT_TRUE(oldGroup.value()
                  ->object(0, folly::IOBuf::copyBuffer("video0"))
                  .hasValue());
  EXPECT_CALL(*client_, publishDone(_)).Times(0);
  EXPECT_CALL(*policy_, initialLane(_)).Times(0);
  EXPECT_CALL(
      *policy_, select(_, "video0", 6, _, CurrentLaneState::Unavailable))
      .WillOnce([](const SwitchingSet& set, auto, auto, auto, auto) {
        EXPECT_EQ(set.lanes.size(), 1);
        EXPECT_EQ(set.find("video0"), nullptr);
        EXPECT_NE(set.find("video1"), nullptr);
        EXPECT_EQ(set.find("video2"), nullptr);
        return planTo("video1", 10s);
      });

  lanes_.at("video0")->publishDone(
      PublishDone{RequestID(1), PublishDoneStatusCode::GOING_AWAY, 0, ""});
  EXPECT_TRUE(testing::Mock::VerifyAndClearExpectations(policy_.get()));
  publish("video1", 5);
  publish("video1", 6);
  publish("video1", 7);

  EXPECT_EQ(
      sent_, (std::vector<Sent>{{6, "video0", "v0"}, {7, "video1", "v1"}}));
  EXPECT_EQ(outcomes_, (std::vector<Kind>{Kind::Prepared, Kind::Committed}));
  ASSERT_TRUE(
      run(folly::coro::timeout(recovering->subscribe(), 5s)).hasValue());
  publish("video0", 8);
  publish("video1", 8);
  EXPECT_EQ(
      sent_,
      (std::vector<Sent>{
          {6, "video0", "v0"}, {7, "video1", "v1"}, {8, "video1", "v1"}}));
}

TEST_F(LaneManagerTest, ARecoveredCandidateRetriggersUnavailableSelection) {
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  auto recovering0 =
      std::dynamic_pointer_cast<ManagedSubscription>(lanes_.at("video0"));
  auto recovering1 =
      std::dynamic_pointer_cast<ManagedSubscription>(lanes_.at("video1"));
  ASSERT_TRUE(recovering0);
  ASSERT_TRUE(recovering1);
  publish("video0", 6);
  EXPECT_CALL(*client_, publishDone(_)).Times(0);
  heldLane_ = "video0";
  lanes_.at("video1")->publishDone(
      PublishDone{RequestID(1), PublishDoneStatusCode::GOING_AWAY, 0, ""});
  EXPECT_CALL(*policy_, select(_, _, _, _, _)).Times(0);
  EXPECT_CALL(*policy_, initialLane(_)).Times(0);
  lanes_.at("video0")->publishDone(
      PublishDone{RequestID(1), PublishDoneStatusCode::GOING_AWAY, 0, ""});
  EXPECT_TRUE(testing::Mock::VerifyAndClearExpectations(policy_.get()));
  EXPECT_EQ(sent_, (std::vector<Sent>{{6, "video0", "v0"}}));

  EXPECT_CALL(*policy_, initialLane(_)).Times(0);
  EXPECT_CALL(
      *policy_, select(_, "video0", 6, _, CurrentLaneState::Unavailable))
      .WillOnce([](const SwitchingSet& set, auto, auto, auto, auto) {
        EXPECT_EQ(set.lanes.size(), 1);
        EXPECT_EQ(set.find("video0"), nullptr);
        EXPECT_NE(set.find("video1"), nullptr);
        return planTo("video1", 10s);
      });
  ASSERT_TRUE(
      run(folly::coro::timeout(recovering1->subscribe(), 5s)).hasValue());
  EXPECT_TRUE(testing::Mock::VerifyAndClearExpectations(policy_.get()));
  publish("video1", 5);
  publish("video1", 6);
  publish("video1", 7);

  EXPECT_EQ(
      sent_, (std::vector<Sent>{{6, "video0", "v0"}, {7, "video1", "v1"}}));
  EXPECT_EQ(outcomes_, (std::vector<Kind>{Kind::Prepared, Kind::Committed}));
  heldLane_.clear();
  heldReply_.post();
  ASSERT_TRUE(
      run(folly::coro::timeout(recovering0->subscribe(), 5s)).hasValue());
}

TEST_F(LaneManagerTest, CatalogRemovalRequestsARetiredLaneReplacement) {
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  auto source = lanes_.at("video0")->beginSubgroup(6, 0, 0, {});
  ASSERT_TRUE(source.hasValue());
  ASSERT_TRUE(
      source.value()->object(0, folly::IOBuf::copyBuffer("video0")).hasValue());
  EXPECT_CALL(*client_, publishDone(_)).Times(0);
  EXPECT_CALL(*policy_, initialLane(_)).Times(0);
  EXPECT_CALL(*policy_, select(_, _, _, _, CurrentLaneState::Unavailable))
      .Times(0);
  EXPECT_CALL(*policy_, select(_, _, _, _, CurrentLaneState::Available))
      .WillRepeatedly(Return(std::nullopt));
  SwitchingSet replacements;
  EXPECT_CALL(*policy_, select(_, "video0", 6, _, CurrentLaneState::Retired))
      .WillOnce(
          testing::DoAll(
              testing::SaveArg<0>(&replacements),
              Return(planTo("video1", 10s))));
  EXPECT_CALL(*handles_.at("video0"), unsubscribe(testing::_)).Times(0);
  auto update = lanes_.at("catalog")->beginSubgroup(7, 0, kDefaultPriority, {});
  ASSERT_TRUE(update.hasValue());
  ASSERT_TRUE(
      update.value()
          ->object(
              0,
              folly::IOBuf::copyBuffer(
                  R"({"tracks":[{"name":"video1","role":"video","altGroup":0,"width":1920,"height":1080,"initRef":"v1"}],"initDataList":[{"id":"v1","data":"djE="}]})"))
          .hasValue());
  EXPECT_EQ(replacements.find("video0"), nullptr);
  EXPECT_NE(replacements.find("video1"), nullptr);
  publish("video0", 7);
  publish("video1", 7);

  EXPECT_EQ(
      sent_, (std::vector<Sent>{{6, "video0", "v0"}, {7, "video1", "v1"}}));
  EXPECT_EQ(outcomes_, (std::vector<Kind>{Kind::Prepared, Kind::Committed}));
  EXPECT_EQ(subscribeAttempts_.at("video0"), 1);
  ASSERT_TRUE(source.value()
                  ->object(1, folly::IOBuf::copyBuffer("tail"), {}, true)
                  .hasValue());
  EXPECT_EQ(sent_.back(), (Sent{6, "tail", ""}));
  EXPECT_TRUE(
      testing::Mock::VerifyAndClearExpectations(handles_.at("video0").get()));
  EXPECT_CALL(*handles_.at("video0"), unsubscribe(testing::_));
  evb_.loopOnce(EVLOOP_NONBLOCK);
  EXPECT_TRUE(
      testing::Mock::VerifyAndClearExpectations(handles_.at("video0").get()));
  EXPECT_TRUE(testing::Mock::VerifyAndClearExpectations(policy_.get()));
}

TEST_F(
    LaneManagerChurnTest,
    RetryingBackgroundLaneReaddsOnceAndIgnoresTheOldHolder) {
  ASSERT_TRUE(startChurn());
  auto stale = subscriptions_[1];
  pauseAndFail(1);
  auto staleGate = paused_[1];
  ASSERT_TRUE(staleGate);
  ASSERT_TRUE(staleGate->handle);
  EXPECT_CALL(*staleGate->handle, unsubscribe(testing::_))
      .WillOnce(
          Invoke(this, &LaneManagerChurnTest::recordStaleAttemptUnsubscribed));

  ASSERT_TRUE(publishCatalogUpdate(7, kVideo0And2Catalog));
  EXPECT_EQ(stale->state(), ManagedSubscription::State::Stopped);
  auto replacementGate = std::make_shared<SubscribeGate>();
  cleanupGates_.push_back(replacementGate);
  ASSERT_TRUE(nextGates_.emplace("video1", replacementGate).second);
  ASSERT_TRUE(publishCatalogUpdate(8, servedCatalog_));
  folly::coro::blockingWait(
      folly::coro::timeout(replacementGate->started.getFuture(), 5s), &evb_);
  auto replacement =
      std::dynamic_pointer_cast<ManagedSubscription>(lanes_.at("video1"));
  ASSERT_TRUE(replacement);
  EXPECT_NE(replacement, stale);
  subscriptions_[1] = replacement;
  EXPECT_EQ(subscribeAttempts_.at("video1"), 3);
  ready_[1] = true;
  cleanupGates_.clear();
  replacementGate->release.post();
  ASSERT_TRUE(
      run(folly::coro::timeout(replacement->subscribe(), 5s)).hasValue());

  EXPECT_TRUE(stale->beginSubgroup(8, 0, kDefaultPriority, {}).hasError());
  EXPECT_TRUE(
      stale
          ->publishDone(
              PublishDone{
                  RequestID(1), PublishDoneStatusCode::GOING_AWAY, 0, "stale"})
          .hasValue());
  staleGate = std::exchange(paused_[1], nullptr);
  staleGate->release.post();
  ASSERT_TRUE(
      run(folly::coro::timeout(
          waitUntil(
              std::bind_front(
                  &LaneManagerChurnTest::staleAttemptUnsubscribed, this)),
          5s)));

  EXPECT_TRUE(replacement->ready());
  EXPECT_EQ(subscribeAttempts_.at("video1"), 3);
}

TEST_F(LaneManagerChurnTest, RemovingAHeldTargetReplaysTheCurrentGroupOnce) {
  ASSERT_TRUE(startChurn());
  EXPECT_CALL(*policy_, select(_, "video0", 6, _, CurrentLaneState::Available))
      .WillOnce(Return(planTo("video1", 10s)))
      .RetiresOnSaturation();
  manager_->onPolicyChanged(Role::Video);
  ASSERT_EQ(pending_, 1);
  publish("video0", 7);
  EXPECT_EQ(sent_, expected_);
  EXPECT_CALL(*handles_.at("video1"), unsubscribe(testing::_)).Times(1);
  ready_[1] = false;

  ASSERT_TRUE(publishCatalogUpdate(7, kVideo0And2Catalog));
  expected_.emplace_back(7, "video0", "v0");
  EXPECT_EQ(sent_, expected_);
  EXPECT_FALSE(pending_);
  EXPECT_EQ(outcomes_, (std::vector<Kind>{Kind::Prepared, Kind::Cancelled}));
  ASSERT_TRUE(publishCatalogUpdate(8, kVideo0And2Catalog));
  EXPECT_EQ(sent_, expected_);
}

TEST_F(LaneManagerChurnTest, FailedPendingTargetReleasesHeldGroupAndReplans) {
  ASSERT_TRUE(startChurn());
  EXPECT_CALL(*policy_, select(_, "video0", 6, _, CurrentLaneState::Available))
      .WillOnce(Return(planTo("video1", 10s)))
      .RetiresOnSaturation();
  manager_->onPolicyChanged(Role::Video);
  ASSERT_EQ(pending_, 1);
  publish("video0", 7);
  EXPECT_EQ(sent_, expected_);
  EXPECT_CALL(*policy_, select(_, "video0", 7, _, CurrentLaneState::Available))
      .WillOnce([](const SwitchingSet& set, auto, auto, auto, auto) {
        EXPECT_NE(set.find("video0"), nullptr);
        EXPECT_EQ(set.find("video1"), nullptr);
        EXPECT_NE(set.find("video2"), nullptr);
        return planTo("video2", 10s);
      })
      .RetiresOnSaturation();

  pauseAndFail(1);
  expected_.emplace_back(7, "video0", "v0");
  EXPECT_EQ(sent_, expected_);
  ASSERT_EQ(pending_, 2);
  emitDropped(2, 7);
  emitExpected(2, 8, "v2");
  EXPECT_EQ(
      outcomes_,
      (std::vector<Kind>{
          Kind::Prepared, Kind::Cancelled, Kind::Prepared, Kind::Committed}));

  resumeLane(1);
  EXPECT_EQ(live_, 2);
  emitDropped(1, 9);
  emitExpected(2, 9, "v2");
}

TEST_F(LaneManagerChurnTest, SeededMultiLaneChurnPreservesGroupOwnership) {
  ASSERT_TRUE(startChurn());
  for (size_t round = 0; round < 12; ++round) {
    SCOPED_TRACE(testing::Message() << "seed=" << kSeed << " round=" << round);
    const auto oldLive = live_;
    pauseAndFail(oldLive);
    ASSERT_TRUE(pending_);
    if (round % 2 == 0) {
      const auto failedTarget = *pending_;
      pauseAndFail(failedTarget);
      ASSERT_TRUE(pending_);
      EXPECT_NE(*pending_, failedTarget);
    }
    if (round % 3 == 1) {
      while (true) {
        std::vector<size_t> available;
        for (size_t i = 0; i < ready_.size(); ++i) {
          if (ready_[i]) {
            available.push_back(i);
          }
        }
        if (available.empty()) {
          break;
        }
        pauseAndFail(available[random_() % available.size()]);
      }
      EXPECT_FALSE(pending_);
      EXPECT_EQ(sent_, expected_);
      resumeLane((oldLive + 1 + random_() % 2) % kChurnLanes.size());
      ASSERT_TRUE(pending_);
    }

    const auto target = *pending_;
    emitDropped(target, lastGroup_ - 1);
    emitDropped(target, lastGroup_);
    emitExpected(
        target, lastGroup_ + 1 + random_() % 3, "v" + std::to_string(target));
    ASSERT_EQ(live_, target);
    ASSERT_FALSE(pending_);
    const auto first = random_() % kChurnLanes.size();
    for (size_t offset = 0; offset < kChurnLanes.size(); ++offset) {
      const auto lane = (first + offset) % kChurnLanes.size();
      if (paused_[lane]) {
        resumeLane(lane);
      }
    }
    EXPECT_EQ(live_, target);
    const auto next = lastGroup_ + 1;
    emitDropped(oldLive, next);
    emitExpected(live_, next, "v" + std::to_string(live_));
  }

  const auto ended = (live_ + 1 + random_() % 2) % kChurnLanes.size();
  const auto endedAttempts = subscribeAttempts_.at(kChurnLanes[ended]);
  EXPECT_CALL(
      *proxy_,
      subscribe(
          testing::Field(
              &SubscribeRequest::fullTrackName,
              FullTrackName{kBroadcast, kChurnLanes[ended]}),
          _))
      .Times(0);
  ready_[ended] = false;
  ASSERT_TRUE(
      subscriptions_[ended]
          ->publishDone(
              PublishDone{
                  RequestID(1), PublishDoneStatusCode::TRACK_ENDED, 0, "ended"})
          .hasValue());
  EXPECT_TRUE(subscriptions_[ended]->trackEnded());
  EXPECT_EQ(
      subscriptions_[ended]->state(), ManagedSubscription::State::Stopped);

  pauseAndFail(live_);
  ASSERT_TRUE(pending_);
  pauseAndFail(*pending_);
  EXPECT_FALSE(pending_);
  const auto attempts = subscribeAttempts_;
  const auto outcomeCount = detailedOutcomes_.size();
  std::array<std::shared_ptr<folly::coro::SharedPromise<void>>, 3> released;
  for (size_t i = 0; i < paused_.size(); ++i) {
    if (!paused_[i]) {
      continue;
    }
    released[i] = std::make_shared<folly::coro::SharedPromise<void>>();
    EXPECT_CALL(*paused_[i]->handle, unsubscribe(testing::_))
        .WillOnce([done = released[i]] { done->setValue(); });
  }
  EXPECT_CALL(*policy_, select(_, _, _, _, _)).Times(0);
  EXPECT_CALL(*policy_, onSwitchOutcome(_)).Times(0);
  std::weak_ptr<MoQLaneManager> managerReleased = manager_;
  virtualSubscription_->unsubscribe();
  virtualSubscription_.reset();
  manager_.reset();
  EXPECT_TRUE(managerReleased.expired());
  for (const auto& gate : paused_) {
    if (gate) {
      gate->release.post();
    }
  }
  for (const auto& done : released) {
    if (done) {
      folly::coro::blockingWait(
          folly::coro::timeout(done->getFuture(), 5s), &evb_);
    }
  }

  for (const auto& subscription : subscriptions_) {
    EXPECT_EQ(subscription->state(), ManagedSubscription::State::Stopped);
  }
  EXPECT_EQ(subscribeAttempts_, attempts);
  EXPECT_EQ(subscribeAttempts_.at(kChurnLanes[ended]), endedAttempts);
  EXPECT_EQ(detailedOutcomes_.size(), outcomeCount);
  EXPECT_EQ(sent_, expected_);
  EXPECT_TRUE(
      subscriptions_[live_]
          ->beginSubgroup(lastGroup_ + 1, 0, kDefaultPriority, {})
          .hasError());
}

TEST_F(LaneManagerTest, TrackEndBeforeSubscribeOkUsesAHealthyLane) {
  endBeforeSubscribeOkLane_ = "video0";
  EXPECT_CALL(*client_, publishDone(_)).Times(0);
  EXPECT_CALL(*policy_, initialLane(_))
      .WillOnce(Return("video0"))
      .WillOnce([](const SwitchingSet& set) {
        EXPECT_EQ(set.find("video0"), nullptr);
        return std::string("video1");
      });

  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  publish("video1", 6);

  EXPECT_EQ(subscribeAttempts_.at("video0"), 1);
  EXPECT_EQ(sent_.back().payload, "v1video1");
}

enum class SubscriptionEvent {
  Attempt,
  RetryScheduled,
  RetryAttempt,
  Active,
  Inactive,
  Recovered,
  TrackEnded,
  TerminalError,
  Stopped,
};

class RecordingSubscriptionStats : public ManagedSubscriptionStatsCallback {
 public:
  void onSubscribeAttempt() noexcept override {
    events.push_back(SubscriptionEvent::Attempt);
  }
  void onRetryScheduled() noexcept override {
    events.push_back(SubscriptionEvent::RetryScheduled);
  }
  void onRetryAttempt() noexcept override {
    events.push_back(SubscriptionEvent::RetryAttempt);
  }
  void onSubscriptionBegin() noexcept override {
    events.push_back(SubscriptionEvent::Active);
  }
  void onSubscriptionEnd() noexcept override {
    events.push_back(SubscriptionEvent::Inactive);
  }
  void onSubscriptionRecovered() noexcept override {
    events.push_back(SubscriptionEvent::Recovered);
  }
  void onTrackEnded() noexcept override {
    events.push_back(SubscriptionEvent::TrackEnded);
  }
  void onTerminalError() noexcept override {
    events.push_back(SubscriptionEvent::TerminalError);
  }
  void onSubscriptionStopped() noexcept override {
    events.push_back(SubscriptionEvent::Stopped);
  }

  std::vector<SubscriptionEvent> events;
};

class ManagedSubscriptionRetirementTest : public LaneManagerTest {
 public:
  folly::Expected<folly::Unit, MoQPublishError> stopOnTrackEnd(
      const PublishDone& done) {
    EXPECT_EQ(done.statusCode, PublishDoneStatusCode::TRACK_ENDED);
    EXPECT_TRUE(managed_->trackEnded());
    managed_->unsubscribe();
    return folly::unit;
  }

 protected:
  void TearDown() override {
    if (managed_) {
      managed_->unsubscribe();
    }
    evb_.loop();
  }

  folly::coro::movable_task<ManagedSubscription::SubscribeResult>
  startManaged() {
    auto request = SubscribeRequest::make(FullTrackName{kBroadcast, "audio0"});
    request.requestID = 1;
    managed_ = std::make_shared<ManagedSubscription>(
        proxy_, std::move(request), client_, *executor_, stats_);
    co_return co_await managed_->subscribe();
  }

  ManagedSubscription::SubscribeResult subscribeManaged() {
    if (!managed_) {
      return run(folly::coro::timeout(startManaged(), 5s));
    }
    return run(folly::coro::timeout(managed_->subscribe(), 5s));
  }

  bool endManaged(PublishDoneStatusCode status) {
    return managed_->publishDone(PublishDone{RequestID(1), status, 0, "test"})
        .hasValue();
  }

  void failFirstWithDuplicate(
      std::optional<std::chrono::milliseconds> retryInterval) {
    subscribeFailures_["audio0"] = 1;
    duplicateRetryInterval_ = retryInterval;
    ON_CALL(*proxy_, subscribe(_, _))
        .WillByDefault(
            Invoke(this, &ManagedSubscriptionRetirementTest::answerDuplicate));
  }

  folly::coro::movable_task<Publisher::SubscribeResult> answerDuplicate(
      SubscribeRequest request,
      std::shared_ptr<TrackConsumer> consumer) {
    auto result =
        co_await answerSubscribe(std::move(request), std::move(consumer));
    if (result.hasError()) {
      result.error().errorCode = RequestErrorCode::DUPLICATE_SUBSCRIPTION;
      result.error().retryInterval = duplicateRetryInterval_;
    }
    co_return result;
  }

  std::shared_ptr<RecordingSubscriptionStats> stats_{
      std::make_shared<RecordingSubscriptionStats>()};
  std::shared_ptr<ManagedSubscription> managed_;
  std::optional<std::chrono::milliseconds> duplicateRetryInterval_;
};

TEST_F(ManagedSubscriptionRetirementTest, ActiveRetirementCanRestoreRetries) {
  EXPECT_CALL(*proxy_, subscribe(_, _)).Times(2);
  ASSERT_TRUE(subscribeManaged().hasValue());
  auto original = handles_.at("audio0");
  EXPECT_CALL(*original, unsubscribe(testing::_)).Times(0);
  EXPECT_CALL(
      *client_,
      publishDone(
          testing::Field(
              &PublishDone::statusCode, PublishDoneStatusCode::GOING_AWAY)))
      .WillOnce(Return(folly::unit));

  managed_->setRetryEnabled(false);
  ASSERT_TRUE(subscribeManaged().hasValue());
  publish("audio0", 6);
  EXPECT_EQ(subscribeAttempts_.at("audio0"), 1);
  managed_->setRetryEnabled(true);
  EXPECT_TRUE(managed_->ready());
  EXPECT_TRUE(testing::Mock::VerifyAndClearExpectations(original.get()));

  ASSERT_TRUE(endManaged(PublishDoneStatusCode::GOING_AWAY));
  ASSERT_TRUE(subscribeManaged().hasValue());
  publish("audio0", 7);

  EXPECT_EQ(subscribeAttempts_.at("audio0"), 2);
  EXPECT_FALSE(managed_->trackEnded());
  EXPECT_EQ(sent_, (std::vector<Sent>{{6, "audio0", ""}, {7, "audio0", ""}}));
  managed_->unsubscribe();
  managed_->unsubscribe();
  EXPECT_THAT(
      stats_->events,
      testing::ElementsAre(
          SubscriptionEvent::Attempt,
          SubscriptionEvent::Active,
          SubscriptionEvent::Inactive,
          SubscriptionEvent::RetryScheduled,
          SubscriptionEvent::Attempt,
          SubscriptionEvent::RetryAttempt,
          SubscriptionEvent::Active,
          SubscriptionEvent::Recovered,
          SubscriptionEvent::Inactive,
          SubscriptionEvent::Stopped));
}

TEST_F(ManagedSubscriptionRetirementTest, RetiredPhysicalEndStopsWithoutRetry) {
  EXPECT_CALL(*proxy_, subscribe(_, _)).Times(1);
  ASSERT_TRUE(subscribeManaged().hasValue());
  EXPECT_CALL(
      *client_,
      publishDone(
          testing::Field(
              &PublishDone::statusCode, PublishDoneStatusCode::GOING_AWAY)))
      .WillOnce(Return(folly::unit));

  managed_->setRetryEnabled(false);
  ASSERT_TRUE(endManaged(PublishDoneStatusCode::GOING_AWAY));
  EXPECT_EQ(managed_->state(), ManagedSubscription::State::Stopped);
  EXPECT_FALSE(managed_->trackEnded());
  managed_->setRetryEnabled(true);

  auto stopped = subscribeManaged();
  ASSERT_TRUE(stopped.hasError());
  EXPECT_EQ(stopped.error().errorCode, RequestErrorCode::CANCELLED);
  EXPECT_EQ(subscribeAttempts_.at("audio0"), 1);
  EXPECT_THAT(
      stats_->events,
      testing::ElementsAre(
          SubscriptionEvent::Attempt,
          SubscriptionEvent::Active,
          SubscriptionEvent::Inactive,
          SubscriptionEvent::Stopped));
}

TEST_F(
    ManagedSubscriptionRetirementTest,
    TrackEndedRemainsFinalAfterReentrantStop) {
  EXPECT_CALL(*proxy_, subscribe(_, _)).Times(1);
  ASSERT_TRUE(subscribeManaged().hasValue());
  EXPECT_CALL(
      *client_,
      publishDone(
          testing::Field(
              &PublishDone::statusCode, PublishDoneStatusCode::TRACK_ENDED)))
      .WillOnce(
          Invoke(this, &ManagedSubscriptionRetirementTest::stopOnTrackEnd));

  ASSERT_TRUE(endManaged(PublishDoneStatusCode::TRACK_ENDED));
  EXPECT_TRUE(managed_->trackEnded());
  EXPECT_EQ(managed_->state(), ManagedSubscription::State::Stopped);
  managed_->setRetryEnabled(true);

  auto stopped = subscribeManaged();
  ASSERT_TRUE(stopped.hasError());
  EXPECT_EQ(stopped.error().errorCode, RequestErrorCode::CANCELLED);
  EXPECT_TRUE(managed_->trackEnded());
  EXPECT_EQ(subscribeAttempts_.at("audio0"), 1);
  EXPECT_THAT(
      stats_->events,
      testing::ElementsAre(
          SubscriptionEvent::Attempt,
          SubscriptionEvent::Active,
          SubscriptionEvent::Inactive,
          SubscriptionEvent::TrackEnded));
}

TEST_F(
    ManagedSubscriptionRetirementTest,
    DuplicateSubscriptionRetriesUntilSuccess) {
  failFirstWithDuplicate(std::nullopt);
  EXPECT_CALL(*proxy_, subscribe(_, _)).Times(2);
  EXPECT_CALL(*client_, publishDone(_)).Times(0);

  auto subscribed = subscribeManaged();

  ASSERT_TRUE(subscribed.hasValue());
  EXPECT_TRUE(managed_->ready());
  EXPECT_FALSE(managed_->trackEnded());
  EXPECT_EQ(subscribeAttempts_.at("audio0"), 2);
  EXPECT_THAT(
      stats_->events,
      testing::ElementsAre(
          SubscriptionEvent::Attempt,
          SubscriptionEvent::RetryScheduled,
          SubscriptionEvent::Attempt,
          SubscriptionEvent::RetryAttempt,
          SubscriptionEvent::Active,
          SubscriptionEvent::Recovered));
}

TEST_F(
    ManagedSubscriptionRetirementTest,
    ExplicitZeroDuplicateRetryIntervalIsTerminal) {
  failFirstWithDuplicate(0ms);
  EXPECT_CALL(*proxy_, subscribe(_, _)).Times(1);
  EXPECT_CALL(
      *client_,
      publishDone(
          testing::Field(
              &PublishDone::statusCode, PublishDoneStatusCode::INTERNAL_ERROR)))
      .WillOnce(Return(folly::unit));

  auto subscribed = subscribeManaged();

  ASSERT_TRUE(subscribed.hasError());
  EXPECT_EQ(
      subscribed.error().errorCode, RequestErrorCode::DUPLICATE_SUBSCRIPTION);
  EXPECT_TRUE(managed_->ended());
  EXPECT_FALSE(managed_->trackEnded());
  managed_->setRetryEnabled(true);
  auto ended = subscribeManaged();
  ASSERT_TRUE(ended.hasError());
  EXPECT_EQ(ended.error().errorCode, RequestErrorCode::DUPLICATE_SUBSCRIPTION);
  EXPECT_EQ(subscribeAttempts_.at("audio0"), 1);
  managed_->unsubscribe();
  EXPECT_THAT(
      stats_->events,
      testing::ElementsAre(
          SubscriptionEvent::Attempt, SubscriptionEvent::TerminalError));
}

TEST_F(ManagedSubscriptionRetirementTest, ExplicitZeroInternalErrorIsTerminal) {
  EXPECT_CALL(*proxy_, subscribe(_, _))
      .WillOnce(
          [](SubscribeRequest request,
             auto) -> folly::coro::movable_task<Publisher::SubscribeResult> {
            co_return folly::makeUnexpected(
                SubscribeError{
                    request.requestID,
                    RequestErrorCode::INTERNAL_ERROR,
                    "final",
                    0ms});
          });
  EXPECT_CALL(*client_, publishDone(_)).WillOnce(Return(folly::unit));

  auto subscribed = subscribeManaged();

  ASSERT_TRUE(subscribed.hasError());
  EXPECT_EQ(subscribed.error().errorCode, RequestErrorCode::INTERNAL_ERROR);
  EXPECT_TRUE(managed_->ended());
  EXPECT_TRUE(subscribeManaged().hasError());
}

TEST_F(
    LaneManagerTest,
    ActiveTransientFailureRetriesWithoutEndingVirtualTrack) {
  auto audio = subscribe(Role::Audio);
  ASSERT_TRUE(audio.hasValue());
  auto recovering =
      std::dynamic_pointer_cast<ManagedSubscription>(lanes_.at("audio0"));
  ASSERT_TRUE(recovering);
  publish("audio0", 6);
  EXPECT_CALL(*client_, publishDone(_)).Times(0);
  EXPECT_CALL(*policy_, select(_, _, _, _, _)).Times(0);

  lanes_.at("audio0")->publishDone(
      PublishDone{RequestID(1), PublishDoneStatusCode::GOING_AWAY, 0, ""});
  EXPECT_TRUE(testing::Mock::VerifyAndClearExpectations(policy_.get()));
  EXPECT_TRUE(subscribe(Role::Audio, 2).hasError());
  ASSERT_TRUE(
      run(folly::coro::timeout(recovering->subscribe(), 5s)).hasValue());

  EXPECT_EQ(subscribeAttempts_.at("audio0"), 2);
  EXPECT_EQ(
      subscribeSessions_.at("audio0"),
      (std::vector<SessionId>{session_->sessionId(), session_->sessionId()}));
  publish("audio0", 7);
  EXPECT_EQ(sent_.back().payload, "a0audio0");
}

TEST_F(LaneManagerTest, ImmediateActiveFailuresKeepTheVirtualTrackRecoverable) {
  auto audio = subscribe(Role::Audio);
  ASSERT_TRUE(audio.hasValue());
  auto recovering =
      std::dynamic_pointer_cast<ManagedSubscription>(lanes_.at("audio0"));
  ASSERT_TRUE(recovering);
  const auto readyCount = std::make_shared<size_t>(0);
  recovering->setReadyCallback(
      std::bind_front(
          &LaneManagerTest::endFirstTwoRecoveries,
          std::weak_ptr(recovering),
          readyCount));
  EXPECT_CALL(*client_, publishDone(_)).Times(0);

  ASSERT_TRUE(
      recovering
          ->publishDone(
              PublishDone{
                  RequestID(1), PublishDoneStatusCode::GOING_AWAY, 0, "retry"})
          .hasValue());
  ASSERT_TRUE(
      run(folly::coro::timeout(recovering->subscribe(), 5s)).hasValue());

  EXPECT_EQ(*readyCount, 3);
  EXPECT_EQ(subscribeAttempts_.at("audio0"), 4);
  publish("audio0", 6);
  EXPECT_EQ(sent_, (std::vector<Sent>{{6, "audio0", "a0"}}));
}

TEST_F(LaneManagerTest, BackgroundTransientFailureRetries) {
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  auto recovering =
      std::dynamic_pointer_cast<ManagedSubscription>(lanes_.at("video1"));
  ASSERT_TRUE(recovering);
  publish("video0", 6);
  EXPECT_CALL(*client_, publishDone(_)).Times(0);
  EXPECT_CALL(*policy_, select(_, _, _, _, CurrentLaneState::Available))
      .WillOnce([](const SwitchingSet& set, auto, auto, auto, auto) {
        EXPECT_EQ(set.find("video1"), nullptr);
        return std::nullopt;
      });
  lanes_.at("video1")->publishDone(
      PublishDone{RequestID(1), PublishDoneStatusCode::GOING_AWAY, 0, ""});
  EXPECT_TRUE(testing::Mock::VerifyAndClearExpectations(policy_.get()));
  publish("video0", 7);
  ASSERT_TRUE(
      run(folly::coro::timeout(recovering->subscribe(), 5s)).hasValue());

  EXPECT_EQ(subscribeAttempts_.at("video1"), 2);
}

TEST_F(LaneManagerTest, UnsubscribeCancelsLaneRetry) {
  auto audio = subscribe(Role::Audio);
  ASSERT_TRUE(audio.hasValue());
  lanes_.at("audio0")->publishDone(
      PublishDone{RequestID(1), PublishDoneStatusCode::GOING_AWAY, 0, ""});

  audio.value()->unsubscribe();
  evb_.loop();

  EXPECT_EQ(subscribeAttempts_.at("audio0"), 1);
}

TEST_F(LaneManagerTest, UnsubscribeCancelsAHugeServerRetryInterval) {
  auto audio = subscribe(Role::Audio);
  ASSERT_TRUE(audio.hasValue());
  auto managed =
      std::dynamic_pointer_cast<ManagedSubscription>(lanes_.at("audio0"));
  ASSERT_TRUE(managed);
  folly::coro::SharedPromise<void> retryStarted;
  EXPECT_CALL(
      *proxy_,
      subscribe(
          testing::Field(
              &SubscribeRequest::fullTrackName,
              FullTrackName{kBroadcast, "audio0"}),
          _))
      .WillOnce([this, &retryStarted](
                    const SubscribeRequest& request,
                    std::shared_ptr<TrackConsumer>) {
        EXPECT_EQ(
            MoQSession::getRequestContext().sessionId, session_->sessionId());
        SubscribeError error{
            request.requestID, RequestErrorCode::EXCESSIVE_LOAD, "retry"};
        error.retryInterval = std::chrono::milliseconds::max();
        retryStarted.setValue();
        return folly::coro::makeTask<Publisher::SubscribeResult>(
            folly::makeUnexpected(std::move(error)));
      });
  EXPECT_CALL(*client_, publishDone(_)).Times(0);
  managed->publishDone(
      PublishDone{RequestID(1), PublishDoneStatusCode::GOING_AWAY, 0, ""});
  folly::coro::blockingWait(
      folly::coro::timeout(retryStarted.getFuture(), 5s), &evb_);
  ASSERT_TRUE(
      run(folly::coro::timeout(
          waitUntil([&] {
            return managed->state() == ManagedSubscription::State::RetryWaiting;
          }),
          5s)));

  audio.value()->unsubscribe();
  auto stopped = run(folly::coro::timeout(managed->subscribe(), 5s));
  ASSERT_TRUE(stopped.hasError());
  EXPECT_EQ(stopped.error().errorCode, RequestErrorCode::CANCELLED);
  std::weak_ptr<ManagedSubscription> released = managed;
  lanes_.erase("audio0");
  managed.reset();
  EXPECT_TRUE(
      run(folly::coro::timeout(
          waitUntil([released] { return released.expired(); }), 5s)));
}

TEST_F(LaneManagerTest, PendingPublishDoneReleasesTheLateHandleBeforeRetry) {
  SubscribeOk ok;
  ok.requestID = RequestID(1);
  auto late = std::make_shared<testing::StrictMock<MockSubscriptionHandle>>(ok);
  const auto audio = testing::Field(
      &SubscribeRequest::fullTrackName, FullTrackName{kBroadcast, "audio0"});
  EXPECT_CALL(
      *proxy_,
      subscribe(
          testing::Field(
              &SubscribeRequest::fullTrackName,
              FullTrackName{kBroadcast, "catalog"}),
          _))
      .WillOnce(testing::DoDefault());
  EXPECT_CALL(*client_, publishDone(_)).Times(0);
  {
    testing::InSequence sequence;
    EXPECT_CALL(*proxy_, subscribe(audio, _))
        .WillOnce(
            [weakLate = std::weak_ptr<Publisher::SubscriptionHandle>(late)](
                const SubscribeRequest& request,
                std::shared_ptr<TrackConsumer> consumer) {
              EXPECT_TRUE(consumer
                              ->publishDone(
                                  PublishDone{
                                      request.requestID,
                                      PublishDoneStatusCode::SUBSCRIPTION_ENDED,
                                      0,
                                      "retry"})
                              .hasValue());
              return folly::coro::makeTask<Publisher::SubscribeResult>(
                  weakLate.lock());
            });
    EXPECT_CALL(*late, unsubscribe(testing::_));
    EXPECT_CALL(*proxy_, subscribe(audio, _)).WillOnce(testing::DoDefault());
  }
  auto request = SubscribeRequest::make(FullTrackName{kBroadcast, "r--abr"});
  request.requestID = 1;
  auto subscribed =
      run(folly::coro::timeout(
          manager_->subscribe(request, client_, Role::Audio, policy_), 5s));
  ASSERT_TRUE(subscribed.hasValue());

  publish("audio0", 6);
  EXPECT_EQ(sent_, (std::vector<Sent>{{6, "audio0", "a0"}}));
}

TEST_F(LaneManagerTest, PermanentRecoveryFailureEndsTheActiveSubscription) {
  auto audio = subscribe(Role::Audio);
  ASSERT_TRUE(audio.hasValue());
  auto recovering =
      std::dynamic_pointer_cast<ManagedSubscription>(lanes_.at("audio0"));
  ASSERT_TRUE(recovering);
  failLane_ = "audio0";
  EXPECT_CALL(*client_, publishDone(_)).WillOnce(Return(folly::unit));

  lanes_.at("audio0")->publishDone(
      PublishDone{RequestID(1), PublishDoneStatusCode::GOING_AWAY, 0, ""});
  EXPECT_TRUE(
      run(folly::coro::timeout(recovering->subscribe(), 5s)).hasError());

  failLane_.clear();
  EXPECT_TRUE(subscribe(Role::Audio, 2).hasValue());
}

TEST_F(LaneManagerTest, JoiningFetchFailureDoesNotEndTheSubscription) {
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  failLaneFetch_ = true;
  Fetch fetch(RequestID(3), RequestID(1), 0, FetchType::RELATIVE_JOINING);
  fetch.fullTrackName = FullTrackName{kBroadcast, "r--abr"};

  EXPECT_TRUE(run(manager_->fetch(
                      fetch,
                      std::make_shared<NiceMock<MockFetchConsumer>>(),
                      Role::Video))
                  .hasError());

  EXPECT_TRUE(subscribe(Role::Video, 2).hasError());
  publish("video0", 6);
  EXPECT_EQ(sent_.back().payload, "v0video0");
}

TEST_F(LaneManagerTest, RejectsAbsoluteJoiningFetch) {
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  Fetch fetch(RequestID(3), RequestID(1), 0, FetchType::ABSOLUTE_JOINING);
  fetch.fullTrackName = FullTrackName{kBroadcast, "r--abr"};

  auto result = run(manager_->fetch(
      fetch, std::make_shared<NiceMock<MockFetchConsumer>>(), Role::Video));

  ASSERT_TRUE(result.hasError());
  EXPECT_EQ(result.error().errorCode, FetchErrorCode::NOT_SUPPORTED);
  EXPECT_FALSE(laneFetch_.has_value());
}

TEST_F(LaneManagerTest, PicksAnotherLaneWhenTheLaneSubscribeFails) {
  failLane_ = "video0";
  EXPECT_CALL(*policy_, initialLane(_))
      .WillOnce(Return("video0"))
      .WillOnce([](const SwitchingSet& set) {
        EXPECT_EQ(set.find("video0"), nullptr);
        return std::string("video1");
      });

  EXPECT_TRUE(subscribe(Role::Video).hasValue());
  EXPECT_TRUE(lanes_.contains("video1"));
}

TEST_F(LaneManagerTest, InitialLaneTimeoutReleasesTheRoleAndStopsRetries) {
  LaneManagerAbrOptions abr;
  auto stats = std::make_shared<NiceMock<MockLaneManagerStats>>();
  abr.stats = stats;
  EXPECT_CALL(*stats, onVirtualSubscribe()).Times(2);
  EXPECT_CALL(*stats, onStartupFailed()).Times(1);
  EXPECT_CALL(*stats, onStartupTimeout()).Times(1);
  EXPECT_CALL(*stats, onVirtualStarted()).Times(1);
  EXPECT_CALL(*stats, onVirtualClosed()).Times(1);
  abr.initialLaneWait = 10ms;
  manager_ =
      std::make_shared<MoQLaneManager>(proxy_, kBroadcast, kMaxWait, abr);
  std::weak_ptr<TrackConsumer> timedOut;
  EXPECT_CALL(
      *proxy_,
      subscribe(
          testing::Field(
              &SubscribeRequest::fullTrackName,
              FullTrackName{kBroadcast, "catalog"}),
          _))
      .WillOnce(testing::DoDefault());
  EXPECT_CALL(
      *proxy_,
      subscribe(
          testing::Field(
              &SubscribeRequest::fullTrackName,
              FullTrackName{kBroadcast, "audio0"}),
          _))
      .WillOnce([&timedOut](
                    const SubscribeRequest& request,
                    const std::shared_ptr<TrackConsumer>& consumer) {
        timedOut = consumer;
        SubscribeError error{
            request.requestID, RequestErrorCode::DOES_NOT_EXIST, "offline"};
        error.retryInterval = 1h;
        return folly::coro::makeTask<Publisher::SubscribeResult>(
            folly::makeUnexpected(std::move(error)));
      })
      .WillOnce(testing::DoDefault());
  auto request = SubscribeRequest::make(FullTrackName{kBroadcast, "r--abr"});
  request.requestID = 47;

  auto expired =
      run(folly::coro::timeout(
          manager_->subscribe(request, client_, Role::Audio, policy_), 5s));

  ASSERT_TRUE(expired.hasError());
  EXPECT_EQ(expired.error().requestID, RequestID(47));
  EXPECT_EQ(expired.error().errorCode, RequestErrorCode::TIMEOUT);
  EXPECT_TRUE(
      run(folly::coro::timeout(
          waitUntil([timedOut] { return timedOut.expired(); }), 5s)));
  auto retried = subscribe(Role::Audio, 48);
  ASSERT_TRUE(retried.hasValue());
  publish("audio0", 6);
  EXPECT_EQ(sent_, (std::vector<Sent>{{6, "audio0", "a0"}}));
}

TEST_F(LaneManagerTest, InitialLaneTimeoutDoesNotLimitEstablishedRecovery) {
  LaneManagerAbrOptions abr;
  abr.initialLaneWait = 250ms;
  manager_ =
      std::make_shared<MoQLaneManager>(proxy_, kBroadcast, kMaxWait, abr);
  EXPECT_CALL(
      *proxy_,
      subscribe(
          testing::Field(
              &SubscribeRequest::fullTrackName,
              FullTrackName{kBroadcast, "catalog"}),
          _))
      .WillOnce(testing::DoDefault());
  EXPECT_CALL(
      *proxy_,
      subscribe(
          testing::Field(
              &SubscribeRequest::fullTrackName,
              FullTrackName{kBroadcast, "audio0"}),
          _))
      .WillOnce(testing::DoDefault())
      .WillOnce([](const SubscribeRequest& request, auto) {
        SubscribeError error{
            request.requestID, RequestErrorCode::EXCESSIVE_LOAD, "retry"};
        error.retryInterval = 1s;
        return folly::coro::makeTask<Publisher::SubscribeResult>(
            folly::makeUnexpected(std::move(error)));
      })
      .WillOnce(testing::DoDefault());
  auto audio = subscribe(Role::Audio);
  ASSERT_TRUE(audio.hasValue());
  auto managed =
      std::dynamic_pointer_cast<ManagedSubscription>(lanes_.at("audio0"));
  ASSERT_TRUE(managed);
  EXPECT_CALL(*client_, publishDone(_)).Times(0);

  managed->publishDone(
      PublishDone{RequestID(1), PublishDoneStatusCode::GOING_AWAY, 0, ""});
  auto recovered = run(folly::coro::timeout(managed->subscribe(), 5s));

  ASSERT_TRUE(recovered.hasValue());
  publish("audio0", 6);
  EXPECT_EQ(sent_, (std::vector<Sent>{{6, "audio0", "a0"}}));
}

TEST_F(LaneManagerTest, ACancelledSubscribeFreesTheRole) {
  EXPECT_CALL(*proxy_, subscribe(_, _))
      .WillOnce(testing::DoDefault()) // the catalog
      .WillOnce([](const auto&, const auto&) {
        return folly::coro::makeErrorTask<Publisher::SubscribeResult>(
            folly::OperationCancelled());
      })
      .WillRepeatedly(testing::DoDefault());

  EXPECT_THROW(subscribe(Role::Video), folly::OperationCancelled);
  EXPECT_TRUE(subscribe(Role::Video, 2).hasValue());
}

TEST_F(
    LaneManagerTest,
    TerminalCatalogSubscribePreservesErrorForLaterRequests) {
  EXPECT_CALL(*proxy_, subscribe(_, _)).WillOnce([](const auto&, const auto&) {
    return folly::coro::makeTask<Publisher::SubscribeResult>(
        folly::makeUnexpected(
            SubscribeError{
                RequestID(1),
                RequestErrorCode::UNAUTHORIZED,
                "catalog access denied",
                0ms}));
  });
  EXPECT_CALL(*proxy_, fetch(_, _)).Times(0);

  auto result = subscribe(Role::Video);
  ASSERT_TRUE(result.hasError());
  EXPECT_EQ(result.error().requestID, RequestID(1));
  EXPECT_EQ(result.error().errorCode, RequestErrorCode::UNAUTHORIZED);
  EXPECT_EQ(result.error().reasonPhrase, "catalog access denied");
  EXPECT_EQ(result.error().retryInterval, 0ms);

  auto laterSubscription = subscribe(Role::Audio, 2);
  ASSERT_TRUE(laterSubscription.hasError());
  EXPECT_EQ(laterSubscription.error().requestID, RequestID(2));
  EXPECT_EQ(
      laterSubscription.error().errorCode, RequestErrorCode::UNAUTHORIZED);
  EXPECT_EQ(laterSubscription.error().reasonPhrase, "catalog access denied");
  EXPECT_EQ(laterSubscription.error().retryInterval, 0ms);

  Fetch fetch(RequestID(3), RequestID(1), 0, FetchType::RELATIVE_JOINING);
  fetch.fullTrackName = FullTrackName{kBroadcast, "r--abr"};
  auto laterFetch = run(manager_->fetch(
      std::move(fetch),
      std::make_shared<NiceMock<MockFetchConsumer>>(),
      Role::Video));
  ASSERT_TRUE(laterFetch.hasError());
  EXPECT_EQ(laterFetch.error().requestID, RequestID(3));
  EXPECT_EQ(laterFetch.error().errorCode, RequestErrorCode::UNAUTHORIZED);
  EXPECT_EQ(laterFetch.error().reasonPhrase, "catalog access denied");
  EXPECT_EQ(laterFetch.error().retryInterval, 0ms);
}

TEST_F(LaneManagerTest, RejectsASecondSubscribeForTheSameRole) {
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());

  auto second = subscribe(Role::Video, 2);
  ASSERT_TRUE(second.hasError());
  EXPECT_EQ(
      second.error().errorCode, SubscribeErrorCode::DUPLICATE_SUBSCRIPTION);
}

TEST_F(LaneManagerTest, UnsubscribeReleasesLanesAndTheLastReleasesTheCatalog) {
  EXPECT_CALL(*proxy_, subscribe(_, _)).Times(4);
  auto video = subscribe(Role::Video, 1).value();
  auto audio = subscribe(Role::Audio, 2).value();

  EXPECT_CALL(*handles_.at("video0"), unsubscribe(testing::_));
  EXPECT_CALL(*handles_.at("video1"), unsubscribe(testing::_));
  video->unsubscribe();
  EXPECT_CALL(*handles_.at("audio0"), unsubscribe(testing::_));
  audio->unsubscribe();

  EXPECT_CALL(*handles_.at("catalog"), unsubscribe(testing::_));
  manager_.reset();
}

TEST_F(LaneManagerTest, LanePublishDoneEndsTheVirtualTrack) {
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());

  EXPECT_CALL(*client_, publishDone(_)).WillOnce(Return(folly::unit));
  lanes_.at("video0")->publishDone(
      PublishDone{RequestID(1), PublishDoneStatusCode::TRACK_ENDED, 0, ""});
  evb_.loopOnce(EVLOOP_NONBLOCK);
  EXPECT_EQ(subscribeAttempts_.at("video0"), 1);

  EXPECT_TRUE(subscribe(Role::Video, 2).hasValue());
}

const std::string kReentrantOutcomeCatalog = R"({"tracks":[
{"name":"video0","role":"video","altGroup":0,"codec":"avc1","bitrate":300000,"initRef":"v0"},
{"name":"video2","role":"video","altGroup":0,"codec":"avc1","bitrate":900000,"initRef":"v2"},
{"name":"audio0","role":"audio","bitrate":160000,"initRef":"a0"}],
"initDataList":[{"id":"v0","type":"inline","data":"djA="},
{"id":"v2","type":"inline","data":"djI="},{"id":"a0","type":"inline","data":"YTA="}]})";

class LaneManagerReentrantOutcomeTest : public LaneManagerCatalogAdditionsTest {
 protected:
  using Commit = std::pair<std::string, uint64_t>;

  void SetUp() override {
    LaneManagerCatalogAdditionsTest::SetUp();
    servedCatalog_ = kAddedLaneCatalog;
    ON_CALL(*policy_, select(_, _, _, _, _))
        .WillByDefault(
            Invoke(this, &LaneManagerReentrantOutcomeTest::selectForOutcome));
    ON_CALL(*policy_, onSwitchOutcome(_))
        .WillByDefault(
            Invoke(this, &LaneManagerReentrantOutcomeTest::recordOutcome));
  }

  std::optional<SwitchPlan> selectForOutcome(
      const SwitchingSet& set,
      std::string_view live,
      uint64_t group,
      Clock::time_point /*now*/,
      CurrentLaneState state) {
    if (live == "video0" && (group == 6 || group == 7) &&
        state == CurrentLaneState::Available) {
      return planTo("video1", 10s);
    }
    if (state == CurrentLaneState::Retired) {
      EXPECT_EQ(live, "video1");
      EXPECT_EQ(set.find("video1"), nullptr);
      EXPECT_NE(set.find("video2"), nullptr);
      retiredGroups_.push_back(group);
      return planTo("video2", 10s);
    }
    return std::nullopt;
  }

  void recordOutcome(const SwitchOutcome& outcome) {
    outcomes_.push_back(outcome.kind);
    if (outcome.kind == Kind::Committed) {
      commits_.emplace_back(outcome.targetLane, outcome.group);
    }
    if (outcome.kind == Kind::Cancelled && outcome.fromLane == "video0") {
      EXPECT_EQ(outcome.targetLane, "video1");
      EXPECT_EQ(outcome.group, 7);
      EXPECT_FALSE(replanned_);
      replanned_ = true;
      manager_->onPolicyChanged(Role::Video);
      publish("video1", 8);
    }
    if (outcome.kind == Kind::Committed && outcome.targetLane == "video1") {
      EXPECT_EQ(outcome.fromLane, "video0");
      EXPECT_EQ(outcome.group, 8);
      EXPECT_FALSE(removedTarget_);
      removedTarget_ = true;
      EXPECT_TRUE(publishCatalogUpdate(10, kReentrantOutcomeCatalog));
      publish("video1", 9);
    }
  }

  std::vector<Commit> commits_;
  std::vector<uint64_t> retiredGroups_;
  bool replanned_{false};
  bool removedTarget_{false};
};

TEST_F(
    LaneManagerReentrantOutcomeTest,
    CancelledSwitchCanReplanWithRetiredSourceAndNestedHold) {
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  ASSERT_TRUE(awaitReadyLane("video1"));
  ASSERT_TRUE(awaitReadyLane("video2"));
  publish("video0", 6);
  publish("video0", 7);
  ASSERT_EQ(sent_, (std::vector<Sent>{{6, "video0", "v0"}}));

  manager_->onPolicyChanged(Role::Video);

  ASSERT_TRUE(replanned_);
  ASSERT_TRUE(removedTarget_);
  EXPECT_EQ(
      sent_,
      (std::vector<Sent>{
          {6, "video0", "v0"}, {7, "video0", "v0"}, {8, "video1", "v1"}}));
  manager_->onPolicyChanged(Role::Video);
  EXPECT_CALL(*handles_.at("video1"), unsubscribe(testing::_)).Times(1);
  publish("video2", 10);

  EXPECT_EQ(retiredGroups_, (std::vector<uint64_t>{8, 9}));
  EXPECT_EQ(commits_, (std::vector<Commit>{{"video1", 8}, {"video2", 10}}));
  EXPECT_EQ(
      outcomes_,
      (std::vector<Kind>{
          Kind::Prepared,
          Kind::Cancelled,
          Kind::Prepared,
          Kind::Committed,
          Kind::Prepared,
          Kind::Cancelled,
          Kind::Prepared,
          Kind::Committed}));
  EXPECT_EQ(
      sent_,
      (std::vector<Sent>{
          {6, "video0", "v0"},
          {7, "video0", "v0"},
          {8, "video1", "v1"},
          {9, "video1", "v1"},
          {10, "video2", "v2"}}));
}

TEST_F(LaneManagerTest, SwitchesAtTheNextGroupWithTheTargetsInit) {
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  ON_CALL(*policy_, select(_, "video0", 6, _, CurrentLaneState::Available))
      .WillByDefault(Return(planTo("video1", 10s)));

  publish("video0", 6);
  publish("video0", 7); // held for video1's group 7
  publish("video1", 7);
  publish("video0", 8);
  publish("video1", 8);

  EXPECT_EQ(
      sent_,
      (std::vector<Sent>{
          {6, "video0", "v0"}, {7, "video1", "v1"}, {8, "video1", "v1"}}));
  EXPECT_EQ(outcomes_, (std::vector<Kind>{Kind::Prepared, Kind::Committed}));
}

TEST_F(LaneManagerTest, DoesNotSwitchIntoAGroupWithADroppedSubgroup) {
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  ON_CALL(*policy_, select(_, "video0", 10, _, CurrentLaneState::Available))
      .WillByDefault(Return(planTo("video1", 10s)));
  ON_CALL(*policy_, select(_, "video0", 12, _, CurrentLaneState::Available))
      .WillByDefault(Return(planTo("video1", 10s)));
  publish("video1", 11);
  publish("video1", 12);
  publish("video0", 10);
  publish("video0", 11);
  ASSERT_EQ(sent_, (std::vector<Sent>{{10, "video0", "v0"}}));

  publish("video1", 11, 1);

  EXPECT_EQ(
      sent_, (std::vector<Sent>{{10, "video0", "v0"}, {11, "video0", "v0"}}));
  EXPECT_EQ(outcomes_, (std::vector<Kind>{Kind::Prepared, Kind::Cancelled}));
  publish("video0", 12);
  publish("video1", 13);
  publish("video1", 13, 1);
  publish("video0", 13);
  EXPECT_EQ(
      sent_,
      (std::vector<Sent>{
          {10, "video0", "v0"},
          {11, "video0", "v0"},
          {12, "video0", "v0"},
          {13, "video1", "v1"},
          {13, "video1", "v1"}}));
  EXPECT_EQ(
      outcomes_,
      (std::vector<Kind>{
          Kind::Prepared, Kind::Cancelled, Kind::Prepared, Kind::Committed}));
}

TEST_F(LaneManagerTest, RejectsAPartialTargetBeforeHoldingTheCurrentLane) {
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  ON_CALL(*policy_, select(_, "video0", 10, _, CurrentLaneState::Available))
      .WillByDefault(Return(planTo("video1", 10s)));
  publish("video1", 11, 1);
  publish("video0", 10);

  publish("video1", 11);

  EXPECT_EQ(outcomes_, (std::vector<Kind>{Kind::Prepared, Kind::Cancelled}));
  publish("video0", 11);
  EXPECT_EQ(
      sent_, (std::vector<Sent>{{10, "video0", "v0"}, {11, "video0", "v0"}}));
}

TEST_F(LaneManagerTest, DoesNotSwitchBehindTheTargetsDroppedGroup) {
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  ON_CALL(*policy_, select(_, "video0", 10, _, CurrentLaneState::Available))
      .WillByDefault(Return(planTo("video1", 10s)));
  publish("video1", 12);
  publish("video0", 10);

  publish("video1", 11);

  EXPECT_EQ(outcomes_, (std::vector<Kind>{Kind::Prepared, Kind::Cancelled}));
  publish("video0", 11);
  EXPECT_EQ(
      sent_, (std::vector<Sent>{{10, "video0", "v0"}, {11, "video0", "v0"}}));
}

TEST_F(LaneManagerTest, OlderTargetSubgroupsDoNotCancelAPendingSwitch) {
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  ON_CALL(*policy_, select(_, "video0", 10, _, CurrentLaneState::Available))
      .WillByDefault(Return(planTo("video1", 10s)));
  publish("video1", 11);
  publish("video1", 10);
  publish("video0", 10);
  publish("video0", 12);

  publish("video1", 10, 1);
  publish("video1", 11, 1);

  EXPECT_EQ(outcomes_, (std::vector<Kind>{Kind::Prepared}));
  EXPECT_EQ(sent_, (std::vector<Sent>{{10, "video0", "v0"}}));
  publish("video1", 12);
  EXPECT_EQ(outcomes_, (std::vector<Kind>{Kind::Prepared, Kind::Committed}));
  EXPECT_EQ(
      sent_, (std::vector<Sent>{{10, "video0", "v0"}, {12, "video1", "v1"}}));
}

TEST_F(LaneManagerTest, RetryingALaneDoesNotForgetItsDroppedSubgroups) {
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  auto candidate =
      std::dynamic_pointer_cast<ManagedSubscription>(lanes_.at("video1"));
  ASSERT_TRUE(candidate);
  publish("video1", 11);
  ASSERT_TRUE(
      candidate
          ->publishDone(
              PublishDone{
                  RequestID(1), PublishDoneStatusCode::GOING_AWAY, 0, ""})
          .hasValue());
  ASSERT_TRUE(run(folly::coro::timeout(candidate->subscribe(), 5s)).hasValue());
  ON_CALL(*policy_, select(_, "video0", 10, _, CurrentLaneState::Available))
      .WillByDefault(Return(planTo("video1", 10s)));
  publish("video0", 10);

  publish("video1", 11, 1);

  EXPECT_EQ(outcomes_, (std::vector<Kind>{Kind::Prepared, Kind::Cancelled}));
  publish("video0", 11);
  EXPECT_EQ(
      sent_, (std::vector<Sent>{{10, "video0", "v0"}, {11, "video0", "v0"}}));
}

TEST_F(LaneManagerTest, SendsTheHeldGroupWhenTheTargetMissesTheWait) {
  LaneManagerAbrOptions abr;
  std::vector<Kind> observed;
  abr.onSwitchObserved = [&](const SwitchObservation& observation) {
    observed.push_back(observation.outcome.kind);
    if (observation.outcome.kind == Kind::Prepared) {
      EXPECT_EQ(observation.effectiveMaxWait, 1ms);
      EXPECT_EQ(observation.outcome.group, 6);
    } else {
      EXPECT_FALSE(observation.effectiveMaxWait);
      EXPECT_EQ(observation.outcome.group, 7);
      EXPECT_EQ(observation.outcome.cancelReason, SwitchCancelReason::Deadline);
    }
  };
  manager_ =
      std::make_shared<MoQLaneManager>(proxy_, kBroadcast, kMaxWait, abr);
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  ON_CALL(*policy_, select(_, "video0", 6, _, CurrentLaneState::Available))
      .WillByDefault(Return(planTo("video1", 1ms)));

  publish("video0", 6);
  publish("video0", 7);
  evb_.loop(); // until the wait runs out
  publish("video1", 7);
  publish("video0", 8);

  EXPECT_EQ(
      sent_,
      (std::vector<Sent>{
          {6, "video0", "v0"}, {7, "video0", "v0"}, {8, "video0", "v0"}}));
  EXPECT_EQ(outcomes_, (std::vector<Kind>{Kind::Prepared, Kind::Cancelled}));
  EXPECT_EQ(observed, outcomes_);
}

TEST_F(LaneManagerTest, UnsubscribeDuringHeldGroupOpenDropsBufferedObjects) {
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  ON_CALL(*policy_, select(_, "video0", 6, _, CurrentLaneState::Available))
      .WillByDefault(Return(planTo("video1", 1ms)));
  publish("video0", 6);
  publish("video0", 7);
  auto subgroup = std::make_shared<testing::StrictMock<MockSubgroupConsumer>>();
  EXPECT_CALL(*subgroup, object(_, _, _, _)).Times(0);
  EXPECT_CALL(*subgroup, reset(ResetStreamErrorCode::CANCELLED)).Times(1);
  EXPECT_CALL(*client_, beginSubgroup(7, 0, _, _))
      .WillOnce(
          [&video, subgroup](uint64_t, uint64_t, Priority, BeginSubgroupOptions)
              -> folly::
                  Expected<std::shared_ptr<SubgroupConsumer>, MoQPublishError> {
                    video.value()->unsubscribe();
                    return subgroup;
                  });

  evb_.loop();

  EXPECT_EQ(sent_, (std::vector<Sent>{{6, "video0", "v0"}}));
  EXPECT_EQ(subscribeAttempts_.at("video0"), 1);
  EXPECT_EQ(subscribeAttempts_.at("video1"), 1);
}

TEST_F(LaneManagerTest, UnsubscribeDuringHeldReplayDropsRemainingObjects) {
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  ON_CALL(*policy_, select(_, "video0", 6, _, CurrentLaneState::Available))
      .WillByDefault(Return(planTo("video1", 1ms)));
  publish("video0", 6);
  auto held = lanes_.at("video0")->beginSubgroup(7, 0, kDefaultPriority, {});
  ASSERT_TRUE(held.hasValue());
  held.value()->object(0, folly::IOBuf::copyBuffer("first"));
  held.value()->object(1, folly::IOBuf::copyBuffer("second"));
  auto subgroup = std::make_shared<testing::StrictMock<MockSubgroupConsumer>>();
  EXPECT_CALL(*client_, beginSubgroup(7, 0, _, _)).WillOnce(Return(subgroup));
  EXPECT_CALL(*subgroup, object(0, _, _, _)).WillOnce([&video] {
    video.value()->unsubscribe();
    return folly::unit;
  });
  EXPECT_CALL(*subgroup, object(1, _, _, _)).Times(0);
  EXPECT_CALL(*subgroup, reset(ResetStreamErrorCode::CANCELLED)).Times(1);

  evb_.loop();

  EXPECT_EQ(subscribeAttempts_.at("video0"), 1);
  EXPECT_EQ(subscribeAttempts_.at("video1"), 1);
}

TEST_F(LaneManagerTest, UnsubscribeCancelsHoldWhileJoiningFetchIsPending) {
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  auto fetchStarted = std::make_shared<folly::coro::SharedPromise<void>>();
  auto releaseFetch = std::make_shared<folly::coro::SharedPromise<void>>();
  folly::coro::SharedPromise<void> lateOutcome;
  EXPECT_CALL(*proxy_, fetch(_, _))
      .WillOnce([this, fetchStarted, releaseFetch](
                    Fetch fetch, std::shared_ptr<FetchConsumer> consumer) {
        return holdFetch(
            std::move(fetch), std::move(consumer), fetchStarted, releaseFetch);
      });
  ON_CALL(*policy_, select(_, "video0", 6, _, CurrentLaneState::Available))
      .WillByDefault(Return(planTo("video1", 1ms)));
  ON_CALL(*policy_, onSwitchOutcome(_))
      .WillByDefault([this, &lateOutcome](const SwitchOutcome& outcome) {
        outcomes_.push_back(outcome.kind);
        if (outcome.kind == Kind::Cancelled && !lateOutcome.isFulfilled()) {
          lateOutcome.setValue();
        }
      });
  Fetch fetch(RequestID(3), RequestID(1), 0, FetchType::RELATIVE_JOINING);
  fetch.fullTrackName = FullTrackName{kBroadcast, "r--abr"};

  auto results =
      run(folly::coro::timeout(
          folly::coro::collectAll(
              manager_->fetch(
                  fetch,
                  std::make_shared<NiceMock<MockFetchConsumer>>(),
                  Role::Video),
              unsubscribeWithPendingFetch(
                  video.value(), *fetchStarted, *releaseFetch, lateOutcome)),
          5s));

  EXPECT_TRUE(std::get<0>(results).hasValue());
  EXPECT_EQ(sent_, (std::vector<Sent>{{6, "video0", "v0"}}));
  EXPECT_EQ(outcomes_, (std::vector<Kind>{Kind::Prepared}));
  EXPECT_EQ(subscribeAttempts_.at("video0"), 1);
  EXPECT_EQ(subscribeAttempts_.at("video1"), 1);
}

TEST_F(LaneManagerTest, BackgroundLaneEndOnlyRemovesTheLane) {
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  EXPECT_CALL(*client_, publishDone(_)).Times(0);
  lanes_.at("video1")->publishDone(
      PublishDone{RequestID(1), PublishDoneStatusCode::TRACK_ENDED, 0, ""});
  evb_.loopOnce(EVLOOP_NONBLOCK);
  EXPECT_EQ(subscribeAttempts_.at("video1"), 1);

  auto update = lanes_.at("catalog")->beginSubgroup(7, 0, kDefaultPriority, {});
  ASSERT_TRUE(update.hasValue());
  update.value()->object(0, folly::IOBuf::copyBuffer(kCatalog));
  for (size_t i = 0; i < 4; ++i) {
    evb_.loopOnce(EVLOOP_NONBLOCK);
  }
  EXPECT_EQ(subscribeAttempts_.at("video1"), 1);

  EXPECT_CALL(*policy_, select(_, _, _, _, CurrentLaneState::Available))
      .WillOnce([](const SwitchingSet& set, auto, auto, auto, auto) {
        EXPECT_EQ(set.find("video1"), nullptr);
        return std::nullopt;
      });
  publish("video0", 6);
  EXPECT_EQ(subscribeAttempts_.at("video1"), 1);
}

TEST_F(LaneManagerTest, HardSwitchStatsMeasureThePreparedLagAndCommittedGap) {
  for (const auto targetGroup :
       {std::optional<uint64_t>{},
        std::optional<uint64_t>{38},
        std::optional<uint64_t>{41},
        std::optional<uint64_t>{44}}) {
    SCOPED_TRACE(targetGroup.value_or(0));
    LaneManagerAbrOptions abr;
    abr.hardSwitching = true;
    abr.onStartupObserved = [](const StartupObservation& observation) {
      EXPECT_TRUE(observation.hardSwitching);
    };
    const auto committedGroup = targetGroup == 44 ? 45 : 42;
    const auto lag = targetGroup
        ? std::optional<uint64_t>{targetGroup == 38 ? 3u : 0u}
        : std::nullopt;
    std::vector<Kind> observed;
    abr.onSwitchObserved = [&](const SwitchObservation& observation) {
      observed.push_back(observation.outcome.kind);
      EXPECT_TRUE(observation.hardSwitching);
      EXPECT_FALSE(observation.effectiveMaxWait);
      if (observation.outcome.kind == Kind::Committed) {
        EXPECT_EQ(observation.hardSwitchSkippedGroups, committedGroup - 42);
        EXPECT_EQ(observation.hardSwitchLaggingGroups, lag);
        ASSERT_TRUE(observation.hardSwitchWait);
        EXPECT_GE(*observation.hardSwitchWait, 1ms);
      } else {
        EXPECT_FALSE(observation.hardSwitchSkippedGroups);
        EXPECT_FALSE(observation.hardSwitchLaggingGroups);
        EXPECT_FALSE(observation.hardSwitchWait);
      }
    };
    auto stats = std::make_shared<NiceMock<MockLaneManagerStats>>();
    abr.stats = stats;
    manager_ =
        std::make_shared<MoQLaneManager>(proxy_, kBroadcast, kMaxWait, abr);
    auto video = subscribe(Role::Video);
    ASSERT_TRUE(video.hasValue());
    if (targetGroup) {
      publish("video1", *targetGroup);
    }
    ON_CALL(*policy_, select(_, "video0", 41, _, CurrentLaneState::Available))
        .WillByDefault(Return(planTo("video1", 0ms)));
    EXPECT_CALL(
        *stats,
        onHardSwitchCommitted(committedGroup - 42, lag, testing::Ge(1ms)))
        .Times(1);
    publish("video0", 41);
    // Advancing the source while pending must not move the measured cutoff.
    publish("video0", 42);
    if (targetGroup == 38) {
      for (uint64_t group = 39; group <= 41; ++group) {
        publish("video1", group);
      }
    }
    evb_.runAfterDelay([&] { publish("video1", committedGroup); }, 10);
    evb_.loop();
    publish("video1", committedGroup + 1);
    video.value()->unsubscribe();
    EXPECT_EQ(observed, (std::vector<Kind>{Kind::Prepared, Kind::Committed}));
  }
}

TEST_F(LaneManagerTest, HardSwitchPreservesAcceptedStreamsAcrossCommitAndEnd) {
  for (const bool trackEnded : {false, true}) {
    SCOPED_TRACE(trackEnded);
    LaneManagerAbrOptions abr;
    abr.hardSwitching = true;
    auto stats = std::make_shared<NiceMock<MockLaneManagerStats>>();
    abr.stats = stats;
    if (trackEnded) {
      EXPECT_CALL(*stats, onHardSwitchCommitted(_, _, _)).Times(0);
    } else {
      EXPECT_CALL(
          *stats, onHardSwitchCommitted(3, testing::Eq(std::nullopt), _))
          .Times(1);
    }
    manager_ =
        std::make_shared<MoQLaneManager>(proxy_, kBroadcast, kMaxWait, abr);
    sent_.clear();
    outcomes_.clear();
    auto video = subscribe(Role::Video);
    ASSERT_TRUE(video.hasValue());
    ON_CALL(*policy_, select(_, "video0", 41, _, CurrentLaneState::Available))
        .WillByDefault(Return(planTo("video1", 0ms)));

    auto downstream =
        std::make_shared<testing::StrictMock<MockSubgroupConsumer>>();
    EXPECT_CALL(*client_, beginSubgroup(_, _, _, _))
        .Times(testing::AnyNumber())
        .WillRepeatedly(testing::DoDefault());
    EXPECT_CALL(*client_, beginSubgroup(41, 0, _, _))
        .WillOnce(Return(downstream));
    EXPECT_CALL(*downstream, beginObject(0, 8, _, _))
        .WillOnce([](uint64_t, uint64_t, Payload payload, const Extensions&) {
          EXPECT_EQ(payload->to<std::string>(), "v0abcd");
          return folly::unit;
        });
    EXPECT_CALL(*downstream, objectPayload(_, true))
        .WillOnce([](Payload payload, bool) {
          EXPECT_EQ(payload->to<std::string>(), "ef");
          return ObjectPublishStatus::DONE;
        });
    auto stream = lanes_.at("video0")->beginSubgroup(
        41, 0, kDefaultPriority, {.beginsWithFirstObject = true});
    ASSERT_TRUE(stream.hasValue());
    ASSERT_TRUE(stream.value()
                    ->beginObject(0, 6, folly::IOBuf::copyBuffer("abcd"))
                    .hasValue());
    publish("video0", 42);
    publish("video0", 43);

    if (trackEnded) {
      EXPECT_CALL(*handles_.at("video0"), unsubscribe(_)).Times(0);
      EXPECT_CALL(*client_, publishDone(_))
          .WillOnce([](const PublishDone& done) {
            EXPECT_EQ(done.statusCode, PublishDoneStatusCode::TRACK_ENDED);
            return folly::unit;
          });
      ASSERT_TRUE(
          lanes_.at("video0")
              ->publishDone(
                  {RequestID(1), PublishDoneStatusCode::TRACK_ENDED, 0, ""})
              .hasValue());
    } else {
      auto incomplete = lanes_.at("video1")->beginSubgroup(
          44, 0, kDefaultPriority, {.beginsWithFirstObject = false});
      ASSERT_TRUE(incomplete.hasValue());
      incomplete.value()->object(
          1, folly::IOBuf::copyBuffer("missed"), noExtensions(), true);
    }
    publish("video1", 45);
    publish("video0", 44);
    EXPECT_EQ(
        sent_,
        (trackEnded ? std::vector<Sent>{}
                    : std::vector<Sent>{{45, "video1", "v1"}}));
    EXPECT_EQ(
        outcomes_,
        (std::vector<Kind>{
            Kind::Prepared, trackEnded ? Kind::Cancelled : Kind::Committed}));
    EXPECT_TRUE(
        testing::Mock::VerifyAndClearExpectations(handles_.at("video0").get()));
    if (trackEnded) {
      EXPECT_CALL(*handles_.at("video0"), unsubscribe(_)).Times(1);
    }
    ASSERT_TRUE(stream.value()
                    ->objectPayload(folly::IOBuf::copyBuffer("ef"), true)
                    .hasValue());
    if (trackEnded) {
      evb_.loop();
    }
    video.value()->unsubscribe();
    EXPECT_TRUE(testing::Mock::VerifyAndClearExpectations(client_.get()));
  }
}

TEST_F(LaneManagerTest, TrackEndSendsTheHeldGroupFirst) {
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  ON_CALL(*policy_, select(_, "video0", 6, _, CurrentLaneState::Available))
      .WillByDefault(Return(planTo("video1", 10s)));
  publish("video0", 6);
  publish("video0", 7);

  EXPECT_EQ(sent_, (std::vector<Sent>{{6, "video0", "v0"}}));
  EXPECT_CALL(*client_, publishDone(_)).WillOnce([this](const PublishDone&) {
    EXPECT_EQ(
        sent_, (std::vector<Sent>{{6, "video0", "v0"}, {7, "video0", "v0"}}));
    return folly::unit;
  });
  lanes_.at("video0")->publishDone(
      PublishDone{RequestID(1), PublishDoneStatusCode::TRACK_ENDED, 0, ""});

  EXPECT_EQ(
      sent_, (std::vector<Sent>{{6, "video0", "v0"}, {7, "video0", "v0"}}));
  EXPECT_EQ(outcomes_, (std::vector<Kind>{Kind::Prepared, Kind::Cancelled}));
}

TEST_F(LaneManagerTest, TrackEndDrainsTheHeldObjectBeforeUnsubscribing) {
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  ON_CALL(*policy_, select(_, "video0", 6, _, CurrentLaneState::Available))
      .WillByDefault(Return(planTo("video1", 10s)));
  publish("video0", 6);
  auto held = lanes_.at("video0")->beginSubgroup(7, 0, kDefaultPriority, {});
  ASSERT_TRUE(held.hasValue());
  ASSERT_TRUE(held.value()
                  ->beginObject(0, 6, folly::IOBuf::copyBuffer("abcd"))
                  .hasValue());

  auto subgroup = std::make_shared<testing::StrictMock<MockSubgroupConsumer>>();
  {
    testing::InSequence sequence;
    EXPECT_CALL(*client_, beginSubgroup(7, 0, _, _)).WillOnce(Return(subgroup));
    EXPECT_CALL(*subgroup, beginObject(0, 8, _, _))
        .WillOnce([](uint64_t,
                     uint64_t,
                     Payload payload,
                     const Extensions& extensions) {
          EXPECT_EQ(payload->to<std::string>(), "v0abcd");
          EXPECT_TRUE(extensions.empty());
          return folly::unit;
        });
    EXPECT_CALL(*client_, publishDone(_)).WillOnce([](const PublishDone& done) {
      EXPECT_EQ(done.statusCode, PublishDoneStatusCode::TRACK_ENDED);
      return folly::unit;
    });
    EXPECT_CALL(*subgroup, objectPayload(_, true))
        .WillOnce([](Payload payload, bool) {
          EXPECT_EQ(payload->to<std::string>(), "ef");
          return ObjectPublishStatus::DONE;
        });
  }
  EXPECT_CALL(*subgroup, reset(_)).Times(0);
  EXPECT_CALL(*handles_.at("video0"), unsubscribe(testing::_)).Times(0);

  ASSERT_TRUE(
      lanes_.at("video0")
          ->publishDone(
              PublishDone{
                  RequestID(1), PublishDoneStatusCode::TRACK_ENDED, 0, ""})
          .hasValue());
  evb_.loopOnce(EVLOOP_NONBLOCK);
  EXPECT_TRUE(
      testing::Mock::VerifyAndClearExpectations(handles_.at("video0").get()));
  EXPECT_CALL(*handles_.at("video0"), unsubscribe(testing::_)).Times(1);

  ASSERT_TRUE(held.value()
                  ->objectPayload(folly::IOBuf::copyBuffer("ef"), true)
                  .hasValue());
  evb_.loop();
  EXPECT_EQ(outcomes_, (std::vector<Kind>{Kind::Prepared, Kind::Cancelled}));
}

TEST_F(LaneManagerTest, DrainTimeoutIsReportedOnce) {
  auto stats = std::make_shared<NiceMock<MockLaneManagerStats>>();
  LaneManagerAbrOptions abr;
  abr.stats = stats;
  abr.drainTimeout = 10ms;
  manager_ =
      std::make_shared<MoQLaneManager>(proxy_, kBroadcast, kMaxWait, abr);
  EXPECT_CALL(*stats, onDrainStarted()).Times(1);
  EXPECT_CALL(*stats, onDrainCompleted()).Times(0);
  EXPECT_CALL(*stats, onDrainTimeout()).Times(1);
  EXPECT_CALL(*stats, onVirtualClosed()).Times(1);
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  auto stream = lanes_.at("video0")->beginSubgroup(6, 0, 0, {});
  ASSERT_TRUE(stream.hasValue());
  bool closed = false;
  EXPECT_CALL(*handles_.at("video0"), unsubscribe(_))
      .WillOnce([&](ResetStreamErrorCode) { closed = true; });
  EXPECT_CALL(*client_, publishDone(_)).WillOnce(Return(folly::unit));
  EXPECT_TRUE(lanes_.at("video0")
                  ->publishDone(
                      {RequestID(1), PublishDoneStatusCode::TRACK_ENDED, 0, ""})
                  .hasValue());
  EXPECT_TRUE(run(folly::coro::timeout(waitUntil([&] { return closed; }), 1s)));
  video.value()->unsubscribe();
}

TEST_F(LaneManagerTest, TrackEndWaitsForEveryForwardedSubgroup) {
  auto stats = std::make_shared<NiceMock<MockLaneManagerStats>>();
  LaneManagerAbrOptions abr;
  abr.stats = stats;
  manager_ =
      std::make_shared<MoQLaneManager>(proxy_, kBroadcast, kMaxWait, abr);
  EXPECT_CALL(*stats, onDrainStarted()).Times(1);
  EXPECT_CALL(*stats, onDrainCompleted()).Times(1);
  EXPECT_CALL(*stats, onDrainTimeout()).Times(0);
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  auto first = std::make_shared<testing::StrictMock<MockSubgroupConsumer>>();
  auto second = std::make_shared<testing::StrictMock<MockSubgroupConsumer>>();
  EXPECT_CALL(*client_, beginSubgroup(6, 0, _, _)).WillOnce(Return(first));
  EXPECT_CALL(*client_, beginSubgroup(6, 1, _, _)).WillOnce(Return(second));
  EXPECT_CALL(*first, endOfSubgroup()).WillOnce(Return(folly::unit));
  EXPECT_CALL(*second, endOfSubgroup()).WillOnce(Return(folly::unit));
  EXPECT_CALL(*first, reset(_)).Times(0);
  EXPECT_CALL(*second, reset(_)).Times(0);
  auto firstStream =
      lanes_.at("video0")->beginSubgroup(6, 0, kDefaultPriority, {});
  auto secondStream =
      lanes_.at("video0")->beginSubgroup(6, 1, kDefaultPriority, {});
  ASSERT_TRUE(firstStream.hasValue());
  ASSERT_TRUE(secondStream.hasValue());
  EXPECT_CALL(*client_, publishDone(_)).WillOnce(Return(folly::unit));
  EXPECT_CALL(*handles_.at("video0"), unsubscribe(testing::_)).Times(0);

  ASSERT_TRUE(
      lanes_.at("video0")
          ->publishDone(
              PublishDone{
                  RequestID(1), PublishDoneStatusCode::TRACK_ENDED, 0, ""})
          .hasValue());
  EXPECT_CALL(*client_, beginSubgroup(7, _, _, _)).Times(0);
  auto background =
      lanes_.at("video1")->beginSubgroup(7, 0, kDefaultPriority, {});
  ASSERT_TRUE(background.hasValue());
  EXPECT_TRUE(
      background.value()
          ->object(0, folly::IOBuf::copyBuffer("ignored"), noExtensions(), true)
          .hasValue());
  ASSERT_TRUE(secondStream.value()->endOfSubgroup().hasValue());
  evb_.loopOnce(EVLOOP_NONBLOCK);
  EXPECT_TRUE(
      testing::Mock::VerifyAndClearExpectations(handles_.at("video0").get()));
  EXPECT_CALL(*handles_.at("video0"), unsubscribe(testing::_)).Times(1);

  ASSERT_TRUE(firstStream.value()->endOfSubgroup().hasValue());
  evb_.loop();
}

TEST_F(LaneManagerCatalogTerminalTest, CatalogEndPreservesTheDrainingLane) {
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  auto subgroup = std::make_shared<testing::StrictMock<MockSubgroupConsumer>>();
  EXPECT_CALL(*client_, beginSubgroup(6, 0, _, _)).WillOnce(Return(subgroup));
  EXPECT_CALL(*subgroup, beginObject(0, 8, _, _)).WillOnce(Return(folly::unit));
  EXPECT_CALL(*subgroup, objectPayload(_, true))
      .WillOnce([](Payload payload, bool) {
        EXPECT_EQ(payload->to<std::string>(), "ef");
        return ObjectPublishStatus::DONE;
      });
  EXPECT_CALL(*subgroup, reset(_)).Times(0);
  auto stream = lanes_.at("video0")->beginSubgroup(6, 0, kDefaultPriority, {});
  ASSERT_TRUE(stream.hasValue());
  ASSERT_TRUE(stream.value()
                  ->beginObject(0, 6, folly::IOBuf::copyBuffer("abcd"))
                  .hasValue());
  EXPECT_CALL(*client_, publishDone(_)).WillOnce(Return(folly::unit));
  EXPECT_CALL(*handles_.at("video0"), unsubscribe(testing::_)).Times(0);

  ASSERT_TRUE(
      lanes_.at("video0")
          ->publishDone(
              PublishDone{
                  RequestID(1), PublishDoneStatusCode::TRACK_ENDED, 0, ""})
          .hasValue());
  ASSERT_TRUE(
      publishCatalogDone(PublishDoneStatusCode::TRACK_ENDED).hasValue());
  evb_.loopOnce(EVLOOP_NONBLOCK);
  EXPECT_TRUE(
      testing::Mock::VerifyAndClearExpectations(handles_.at("video0").get()));
  EXPECT_CALL(*handles_.at("video0"), unsubscribe(testing::_)).Times(1);

  ASSERT_TRUE(stream.value()
                  ->objectPayload(folly::IOBuf::copyBuffer("ef"), true)
                  .hasValue());
  evb_.loop();
}

class LaneManagerCatalogDrainTest : public LaneManagerCatalogTerminalTest,
                                    public testing::WithParamInterface<bool> {};

TEST_P(LaneManagerCatalogDrainTest, CatalogEndDrainsBeforeUnsubscribing) {
  const bool held = GetParam();
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  if (held) {
    ON_CALL(*policy_, select(_, "video0", 6, _, CurrentLaneState::Available))
        .WillByDefault(Return(planTo("video1", 10s)));
    publish("video0", 6);
  }
  const uint64_t group = held ? 7 : 6;
  auto subgroup = std::make_shared<testing::StrictMock<MockSubgroupConsumer>>();
  ON_CALL(*client_, publishDone(_)).WillByDefault(Return(folly::unit));
  {
    testing::InSequence sequence;
    EXPECT_CALL(*client_, beginSubgroup(group, 0, _, _))
        .WillOnce(Return(subgroup));
    EXPECT_CALL(*subgroup, beginObject(0, 8, _, _))
        .WillOnce([](uint64_t,
                     uint64_t,
                     Payload payload,
                     const Extensions& extensions) {
          EXPECT_EQ(payload->to<std::string>(), "v0abcd");
          EXPECT_TRUE(extensions.empty());
          return folly::unit;
        });
    EXPECT_CALL(*client_, publishDone(_)).WillOnce([](const PublishDone& done) {
      EXPECT_EQ(done.requestID, RequestID(1));
      EXPECT_EQ(done.statusCode, PublishDoneStatusCode::TRACK_ENDED);
      return folly::unit;
    });
    EXPECT_CALL(*subgroup, objectPayload(_, true))
        .WillOnce([](Payload payload, bool) {
          EXPECT_EQ(payload->to<std::string>(), "ef");
          return ObjectPublishStatus::DONE;
        });
  }
  auto stream =
      lanes_.at("video0")->beginSubgroup(group, 0, kDefaultPriority, {});
  ASSERT_TRUE(stream.hasValue());
  ASSERT_TRUE(stream.value()
                  ->beginObject(0, 6, folly::IOBuf::copyBuffer("abcd"))
                  .hasValue());
  EXPECT_CALL(*handles_.at("video0"), unsubscribe(testing::_)).Times(0);
  EXPECT_CALL(*policy_, select(_, _, _, _, _)).Times(0);

  ASSERT_TRUE(
      publishCatalogDone(PublishDoneStatusCode::TRACK_ENDED).hasValue());
  ASSERT_TRUE(
      publishCatalogDone(PublishDoneStatusCode::TRACK_ENDED).hasValue());
  ASSERT_TRUE(
      lanes_.at("video0")
          ->publishDone(
              PublishDone{
                  RequestID(1), PublishDoneStatusCode::TRACK_ENDED, 0, ""})
          .hasValue());
  manager_->onPolicyChanged(Role::Video);
  publish("video1", group + 1);
  evb_.loopOnce(EVLOOP_NONBLOCK);
  EXPECT_TRUE(
      testing::Mock::VerifyAndClearExpectations(handles_.at("video0").get()));
  EXPECT_CALL(*handles_.at("video0"), unsubscribe(testing::_)).Times(1);

  ASSERT_TRUE(stream.value()
                  ->objectPayload(folly::IOBuf::copyBuffer("ef"), true)
                  .hasValue());
  evb_.loop();
  EXPECT_EQ(
      outcomes_,
      held ? (std::vector<Kind>{Kind::Prepared, Kind::Cancelled})
           : std::vector<Kind>{});
  EXPECT_TRUE(
      testing::Mock::VerifyAndClearExpectations(handles_.at("video0").get()));
}

INSTANTIATE_TEST_SUITE_P(
    OpenStream,
    LaneManagerCatalogDrainTest,
    testing::Values(false, true),
    [](const testing::TestParamInfo<bool>& info) {
      return info.param ? "Held" : "Forwarding";
    });

TEST_F(LaneManagerCatalogTerminalTest, PermanentCatalogErrorAbortsOpenStream) {
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  auto subgroup = std::make_shared<testing::StrictMock<MockSubgroupConsumer>>();
  EXPECT_CALL(*client_, beginSubgroup(6, 0, _, _)).WillOnce(Return(subgroup));
  auto stream = lanes_.at("video0")->beginSubgroup(6, 0, kDefaultPriority, {});
  ASSERT_TRUE(stream.hasValue());
  EXPECT_CALL(*subgroup, reset(ResetStreamErrorCode::CANCELLED)).Times(1);
  EXPECT_CALL(*handles_.at("video0"), unsubscribe(testing::_)).WillOnce([&] {
    stream.value()->reset(ResetStreamErrorCode::CANCELLED);
  });
  EXPECT_CALL(*client_, publishDone(_)).WillOnce([](const PublishDone& done) {
    EXPECT_EQ(done.statusCode, PublishDoneStatusCode::UNAUTHORIZED);
    return folly::unit;
  });

  ASSERT_TRUE(
      publishCatalogDone(PublishDoneStatusCode::UNAUTHORIZED).hasValue());
  evb_.loop();
}

TEST_F(LaneManagerTest, ExplicitUnsubscribeAbortsTheDrainingHeldStream) {
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  ON_CALL(*policy_, select(_, "video0", 6, _, CurrentLaneState::Available))
      .WillByDefault(Return(planTo("video1", 10s)));
  publish("video0", 6);
  auto held = lanes_.at("video0")->beginSubgroup(7, 0, kDefaultPriority, {});
  ASSERT_TRUE(held.hasValue());
  ASSERT_TRUE(held.value()
                  ->beginObject(0, 6, folly::IOBuf::copyBuffer("abcd"))
                  .hasValue());
  auto subgroup = std::make_shared<testing::StrictMock<MockSubgroupConsumer>>();
  EXPECT_CALL(*client_, beginSubgroup(7, 0, _, _)).WillOnce(Return(subgroup));
  EXPECT_CALL(*subgroup, beginObject(0, 8, _, _)).WillOnce(Return(folly::unit));
  EXPECT_CALL(*client_, publishDone(_)).WillOnce(Return(folly::unit));
  EXPECT_CALL(*handles_.at("video0"), unsubscribe(testing::_)).Times(0);

  ASSERT_TRUE(
      lanes_.at("video0")
          ->publishDone(
              PublishDone{
                  RequestID(1), PublishDoneStatusCode::TRACK_ENDED, 0, ""})
          .hasValue());
  evb_.loopOnce(EVLOOP_NONBLOCK);
  EXPECT_TRUE(
      testing::Mock::VerifyAndClearExpectations(handles_.at("video0").get()));
  EXPECT_CALL(*subgroup, reset(ResetStreamErrorCode::CANCELLED)).Times(1);
  EXPECT_CALL(*handles_.at("video0"), unsubscribe(testing::_))
      .WillOnce([weak = std::weak_ptr<SubgroupConsumer>(held.value())] {
        if (auto stream = weak.lock()) {
          stream->reset(ResetStreamErrorCode::CANCELLED);
        }
      });

  video.value()->unsubscribe();
  evb_.loop();
}

TEST_F(LaneManagerTest, TrackEndCancelsASwitchBeforeAnyGroupIsHeld) {
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  ON_CALL(*policy_, select(_, "video0", 6, _, CurrentLaneState::Available))
      .WillByDefault(Return(planTo("video1", 10s)));
  publish("video0", 6);
  ASSERT_EQ(outcomes_, (std::vector<Kind>{Kind::Prepared}));
  EXPECT_CALL(*policy_, select(_, _, _, _, _)).Times(0);
  EXPECT_CALL(*client_, publishDone(_)).WillOnce(Return(folly::unit));

  ASSERT_TRUE(
      lanes_.at("video0")
          ->publishDone(
              PublishDone{
                  RequestID(1), PublishDoneStatusCode::TRACK_ENDED, 0, ""})
          .hasValue());
  manager_->onPolicyChanged(Role::Video);
  evb_.loop();

  EXPECT_EQ(outcomes_, (std::vector<Kind>{Kind::Prepared, Kind::Cancelled}));
}

TEST_F(LaneManagerTest, SessionDestructionAbortsTheDrainingStream) {
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  auto subgroup = std::make_shared<testing::StrictMock<MockSubgroupConsumer>>();
  EXPECT_CALL(*client_, beginSubgroup(6, 0, _, _)).WillOnce(Return(subgroup));
  EXPECT_CALL(*subgroup, beginObject(0, 8, _, _)).WillOnce(Return(folly::unit));
  auto stream = lanes_.at("video0")->beginSubgroup(6, 0, kDefaultPriority, {});
  ASSERT_TRUE(stream.hasValue());
  ASSERT_TRUE(stream.value()
                  ->beginObject(0, 6, folly::IOBuf::copyBuffer("abcd"))
                  .hasValue());
  EXPECT_CALL(*client_, publishDone(_)).WillOnce(Return(folly::unit));
  EXPECT_CALL(*handles_.at("video0"), unsubscribe(testing::_)).Times(0);

  ASSERT_TRUE(
      lanes_.at("video0")
          ->publishDone(
              PublishDone{
                  RequestID(1), PublishDoneStatusCode::TRACK_ENDED, 0, ""})
          .hasValue());
  evb_.loopOnce(EVLOOP_NONBLOCK);
  EXPECT_TRUE(
      testing::Mock::VerifyAndClearExpectations(handles_.at("video0").get()));
  EXPECT_CALL(*subgroup, reset(ResetStreamErrorCode::CANCELLED)).Times(1);
  EXPECT_CALL(*handles_.at("video0"), unsubscribe(testing::_))
      .WillOnce([weak = std::weak_ptr<SubgroupConsumer>(stream.value())] {
        if (auto current = weak.lock()) {
          current->reset(ResetStreamErrorCode::CANCELLED);
        }
      });

  const auto sessionCancelled = session_->getCancelToken();
  session_.reset();
  evb_.loop();
  EXPECT_TRUE(sessionCancelled.isCancellationRequested());
  auto weakManager = std::weak_ptr(manager_);
  video.value().reset();
  manager_.reset();
  evb_.loop();
  EXPECT_TRUE(weakManager.expired());
}

TEST_F(LaneManagerTest, AnEndedTargetCancelsThePendingSwitch) {
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  ON_CALL(*policy_, select(_, "video0", 6, _, CurrentLaneState::Available))
      .WillByDefault(Return(planTo("video1", 10s)));
  publish("video0", 6);
  publish("video0", 7);

  lanes_.at("video1")->publishDone(
      PublishDone{RequestID(1), PublishDoneStatusCode::TRACK_ENDED, 0, ""});
  EXPECT_EQ(
      sent_, (std::vector<Sent>{{6, "video0", "v0"}, {7, "video0", "v0"}}));
  EXPECT_EQ(outcomes_, (std::vector<Kind>{Kind::Prepared, Kind::Cancelled}));
}

TEST_F(LaneManagerTest, LastLaneEndCompletesThePendingSwitchFailure) {
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  publish("video0", 6);
  ON_CALL(*policy_, select(_, "video0", 6, _, CurrentLaneState::Unavailable))
      .WillByDefault(Return(planTo("video1", 10s)));

  size_t completions = 0;
  EXPECT_CALL(*client_, publishDone(_)).WillOnce([&](const PublishDone& done) {
    ++completions;
    EXPECT_EQ(done.requestID, RequestID(1));
    EXPECT_EQ(done.statusCode, PublishDoneStatusCode::TRACK_ENDED);
    return folly::unit;
  });
  lanes_.at("video0")->publishDone(
      PublishDone{RequestID(1), PublishDoneStatusCode::UNAUTHORIZED, 0, ""});
  EXPECT_EQ(completions, 0);
  ASSERT_EQ(outcomes_, (std::vector<Kind>{Kind::Prepared}));

  lanes_.at("video1")->publishDone(
      PublishDone{RequestID(1), PublishDoneStatusCode::TRACK_ENDED, 0, ""});
  EXPECT_EQ(completions, 1);
  EXPECT_EQ(outcomes_, (std::vector<Kind>{Kind::Prepared, Kind::Cancelled}));
  EXPECT_EQ(subscribeAttempts_.at("video0"), 1);
  EXPECT_EQ(subscribeAttempts_.at("video1"), 1);
  evb_.loop();
  EXPECT_TRUE(subscribe(Role::Video, 2).hasValue());
}

TEST_F(LaneManagerTest, EndedSwitchTargetLeavesTheLiveLaneRecovering) {
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  auto recovering =
      std::dynamic_pointer_cast<ManagedSubscription>(lanes_.at("video0"));
  ASSERT_TRUE(recovering);
  publish("video0", 6);
  ON_CALL(*policy_, select(_, "video0", 6, _, CurrentLaneState::Unavailable))
      .WillByDefault(Return(planTo("video1", 10s)));
  EXPECT_CALL(*client_, publishDone(_)).Times(0);

  lanes_.at("video0")->publishDone(
      PublishDone{RequestID(1), PublishDoneStatusCode::GOING_AWAY, 0, ""});
  ASSERT_EQ(outcomes_, (std::vector<Kind>{Kind::Prepared}));
  lanes_.at("video1")->publishDone(
      PublishDone{RequestID(1), PublishDoneStatusCode::TRACK_ENDED, 0, ""});
  EXPECT_EQ(outcomes_, (std::vector<Kind>{Kind::Prepared, Kind::Cancelled}));

  ASSERT_TRUE(
      run(folly::coro::timeout(recovering->subscribe(), 5s)).hasValue());
  publish("video0", 7);
  EXPECT_EQ(subscribeAttempts_.at("video0"), 2);
  EXPECT_EQ(subscribeAttempts_.at("video1"), 1);
  EXPECT_EQ(
      sent_, (std::vector<Sent>{{6, "video0", "v0"}, {7, "video0", "v0"}}));
}

TEST_F(LaneManagerTest, TerminalLiveLaneWaitsForTheRecoveringBackup) {
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  auto recovering =
      std::dynamic_pointer_cast<ManagedSubscription>(lanes_.at("video1"));
  ASSERT_TRUE(recovering);
  publish("video0", 6);
  ON_CALL(*policy_, select(_, "video0", 6, _, CurrentLaneState::Unavailable))
      .WillByDefault(Return(planTo("video1", 10s)));
  EXPECT_CALL(*client_, publishDone(_)).Times(0);

  lanes_.at("video1")->publishDone(
      PublishDone{RequestID(1), PublishDoneStatusCode::GOING_AWAY, 0, ""});
  lanes_.at("video0")->publishDone(
      PublishDone{RequestID(1), PublishDoneStatusCode::UNAUTHORIZED, 0, ""});
  ASSERT_TRUE(
      run(folly::coro::timeout(recovering->subscribe(), 5s)).hasValue());

  ASSERT_EQ(outcomes_, (std::vector<Kind>{Kind::Prepared}));
  publish("video1", 7);
  publish("video1", 8);
  EXPECT_EQ(subscribeAttempts_.at("video0"), 1);
  EXPECT_EQ(subscribeAttempts_.at("video1"), 2);
  EXPECT_EQ(
      sent_,
      (std::vector<Sent>{
          {6, "video0", "v0"}, {7, "video1", "v1"}, {8, "video1", "v1"}}));
  EXPECT_EQ(outcomes_, (std::vector<Kind>{Kind::Prepared, Kind::Committed}));
}

TEST_F(LaneManagerTest, SwitchCancellationCanUnsubscribeBeforeCompletion) {
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  publish("video0", 6);
  ON_CALL(*policy_, select(_, "video0", 6, _, CurrentLaneState::Unavailable))
      .WillByDefault(Return(planTo("video1", 10s)));
  ON_CALL(*policy_, onSwitchOutcome(_))
      .WillByDefault([&](const SwitchOutcome& outcome) {
        outcomes_.push_back(outcome.kind);
        if (outcome.kind == Kind::Cancelled) {
          video.value()->unsubscribe();
        }
      });
  EXPECT_CALL(*client_, publishDone(_)).Times(0);

  lanes_.at("video0")->publishDone(
      PublishDone{RequestID(1), PublishDoneStatusCode::UNAUTHORIZED, 0, ""});
  ASSERT_EQ(outcomes_, (std::vector<Kind>{Kind::Prepared}));
  lanes_.at("video1")->publishDone(
      PublishDone{RequestID(1), PublishDoneStatusCode::TRACK_ENDED, 0, ""});

  EXPECT_EQ(outcomes_, (std::vector<Kind>{Kind::Prepared, Kind::Cancelled}));
  EXPECT_TRUE(subscribe(Role::Video, 2).hasValue());
}

TEST_F(LaneManagerTest, JoiningFetchWaitsForTheInitialLane) {
  heldLane_ = "video0";
  failLane_ = "video1";
  auto request = SubscribeRequest::make(FullTrackName{kBroadcast, "r--abr"});
  request.requestID = 1;
  Fetch fetch(RequestID(3), RequestID(1), 0, FetchType::RELATIVE_JOINING);
  fetch.fullTrackName = FullTrackName{kBroadcast, "r--abr"};
  auto release = [this]() -> folly::coro::movable_task<void> {
    EXPECT_FALSE(laneFetch_);
    heldReply_.post();
    co_return;
  };
  auto [subscribed, fetched, released] =
      run(folly::coro::collectAll(
          manager_->subscribe(request, client_, Role::Video, policy_),
          manager_->fetch(
              fetch,
              std::make_shared<NiceMock<MockFetchConsumer>>(),
              Role::Video),
          release()));
  ASSERT_TRUE(subscribed.hasValue());
  ASSERT_TRUE(fetched.hasValue());
  EXPECT_EQ(laneFetch_->fullTrackName.trackName, "video0");
}

TEST_F(LaneManagerTest, JoiningFetchFailsWhenItsSubscribeFails) {
  heldLane_ = "catalog";
  failLane_ = "catalog";
  auto request = SubscribeRequest::make(FullTrackName{kBroadcast, "r--abr"});
  request.requestID = 1;
  Fetch fetch(RequestID(3), RequestID(1), 0, FetchType::RELATIVE_JOINING);
  fetch.fullTrackName = FullTrackName{kBroadcast, "r--abr"};
  auto release = [this]() -> folly::coro::movable_task<void> {
    heldReply_.post();
    co_return;
  };
  auto [subscribed, fetched, released] =
      run(folly::coro::collectAll(
          manager_->subscribe(request, client_, Role::Video, policy_),
          manager_->fetch(
              fetch,
              std::make_shared<NiceMock<MockFetchConsumer>>(),
              Role::Video),
          release()));
  ASSERT_TRUE(subscribed.hasError());
  EXPECT_EQ(subscribed.error().requestID, RequestID(1));
  EXPECT_EQ(subscribed.error().errorCode, SubscribeErrorCode::NOT_SUPPORTED);
  ASSERT_TRUE(fetched.hasError());
  EXPECT_EQ(fetched.error().requestID, RequestID(3));
  EXPECT_EQ(fetched.error().errorCode, FetchErrorCode::NOT_SUPPORTED);
  EXPECT_FALSE(laneFetch_);
}

TEST_F(LaneManagerTest, ALateOlderGroupIsNotPlannedFrom) {
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  EXPECT_CALL(*policy_, select(_, _, 8, _, CurrentLaneState::Available));
  EXPECT_CALL(*policy_, select(_, _, 7, _, _)).Times(0);

  publish("video0", 8);
  publish("video0", 7);
}

TEST_F(LaneManagerTest, DroppingTheHandleEndsTheVirtualTrack) {
  ASSERT_TRUE(subscribe(Role::Video).hasValue()); // dropped right away

  EXPECT_TRUE(subscribe(Role::Video, 2).hasValue());
}

TEST_F(LaneManagerTest, RouterPassesOtherTracksToTheProxy) {
  MoQLaneRouter router(proxy_, [this](Role) { return policy_; }, kMaxWait);
  auto request = SubscribeRequest::make(FullTrackName{kBroadcast, "video1"});

  EXPECT_TRUE(run(router.subscribe(request, client_)).hasValue());
  EXPECT_TRUE(lanes_.contains("video1"));
  EXPECT_FALSE(handles_.contains("catalog"));
}

TEST_F(LaneManagerTest, RouterKeepsOneManagerPerBroadcast) {
  std::vector<Role> roles;
  MoQLaneRouter router(
      proxy_,
      [&](Role role) {
        roles.push_back(role);
        return policy_;
      },
      kMaxWait);
  auto subscribe = [&](const std::string& name, uint64_t requestID) {
    auto request = SubscribeRequest::make(FullTrackName{kBroadcast, name});
    request.requestID = requestID;
    return run(router.subscribe(request, client_)).value();
  };

  // The catalog once, then every lane.
  EXPECT_CALL(*proxy_, subscribe(_, _)).Times(4);
  auto video = subscribe("r--abr-video", 1);
  auto audio = subscribe("r--abr-audio", 2);
  EXPECT_EQ(roles, (std::vector<Role>{Role::Video, Role::Audio}));

  // The last UNSUBSCRIBE frees the manager; the next one reopens the catalog.
  video->unsubscribe();
  audio->unsubscribe();
  EXPECT_CALL(*proxy_, subscribe(_, _)).Times(3);
  subscribe("r--abr-video", 3);
}

TEST_F(
    LaneManagerTest,
    PartialTargetReleasesHoldAndNextCompleteGroupCanSwitch) {
  ON_CALL(*policy_, select(_, "video0", 41, _, CurrentLaneState::Available))
      .WillByDefault(Return(planTo("video1", 10s)));
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  publish("video0", 41);
  publish("video0", 42);
  auto partial = lanes_.at("video1")->beginSubgroup(
      42, 0, 0, {.beginsWithFirstObject = false});
  ASSERT_TRUE(partial.hasValue());
  partial.value()->object(5, folly::IOBuf::copyBuffer("partial"), {}, true);
  EXPECT_EQ(outcomes_, (std::vector<Kind>{Kind::Prepared, Kind::Cancelled}));
  EXPECT_EQ(
      sent_, (std::vector<Sent>{{41, "video0", "v0"}, {42, "video0", "v0"}}));

  ON_CALL(*policy_, select(_, "video0", 42, _, CurrentLaneState::Available))
      .WillByDefault(Return(planTo("video1", 10s)));
  manager_->onPolicyChanged(Role::Video);
  auto complete = lanes_.at("video1")->beginSubgroup(
      43, 0, 0, {.beginsWithFirstObject = true});
  ASSERT_TRUE(complete.hasValue());
  complete.value()->object(4, folly::IOBuf::copyBuffer("complete"), {}, true);
  EXPECT_EQ(sent_.back(), (Sent{43, "complete", "v1"}));
  EXPECT_EQ(outcomes_.back(), Kind::Committed);
}

TEST_F(LaneManagerTest, ReorderedSourceForwardsBothGroupsWhenCancellingHold) {
  ON_CALL(*policy_, select(_, "video0", 41, _, CurrentLaneState::Available))
      .WillByDefault(Return(planTo("video1", 10s)));
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  publish("video0", 41);
  publish("video0", 43);
  ASSERT_EQ(sent_.size(), 1);
  publish("video0", 42);
  publish("video1", 43);
  EXPECT_EQ(
      sent_,
      (std::vector<Sent>{
          {41, "video0", "v0"}, {43, "video0", "v0"}, {42, "video0", "v0"}}));
  EXPECT_EQ(outcomes_, (std::vector<Kind>{Kind::Prepared, Kind::Cancelled}));
}

TEST_F(
    LaneManagerEarlyDataTest,
    SelectedEarlyLaneRetriesWithoutSwitchingToReadyBackup) {
  EXPECT_CALL(*policy_, initialLane(_)).WillOnce(Return("video1"));
  ON_CALL(*proxy_, subscribe(_, _))
      .WillByDefault(
          [this](
              SubscribeRequest request, std::shared_ptr<TrackConsumer> consumer)
              -> folly::coro::movable_task<Publisher::SubscribeResult> {
            const bool source = request.fullTrackName.trackName == "video1";
            const SubscribeError error{
                request.requestID,
                RequestErrorCode::GOING_AWAY,
                "setup failed",
                200ms};
            if (source && subscribeAttempts_["video1"] != 0) {
              co_return co_await answerSubscribe(
                  std::move(request), std::move(consumer));
            }
            auto result = co_await answerWithEarlyData(
                std::move(request), std::move(consumer));
            if (source) {
              if (result.hasValue()) {
                result.value()->unsubscribe();
              }
              co_return folly::makeUnexpected(error);
            }
            co_return result;
          });
  auto video = subscribeAfterEarlyData(true);
  ASSERT_TRUE(video.hasValue());
  ASSERT_EQ(sent_, (std::vector<Sent>{{6, "video1", "v1"}}));
  EXPECT_EQ(subscribeAttempts_.at("video1"), 2);
  EXPECT_TRUE(outcomes_.empty());
  publish("video0", 7);
  publish("video1", 7);
  EXPECT_EQ(
      sent_, (std::vector<Sent>{{6, "video1", "v1"}, {7, "video1", "v1"}}));
  EXPECT_TRUE(outcomes_.empty());
  video.value()->unsubscribe();
}

TEST_F(
    LaneManagerCatalogAdditionsTest,
    ReappearanceCancelsHeldStreamDrainCleanup) {
  ON_CALL(*policy_, select(_, "video0", _, _, _))
      .WillByDefault(Return(planTo("video1", 10s)));
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  publish("video0", 6);
  auto held = lanes_.at("video0")->beginSubgroup(7, 0, 0, {});
  ASSERT_TRUE(held.hasValue());
  held.value()->object(0, folly::IOBuf::copyBuffer("head"));
  manager_->onPolicyChanged(Role::Video);
  ASSERT_TRUE(publishCatalogUpdate(7, kOnlyVideo1Catalog));
  EXPECT_CALL(*handles_.at("video0"), unsubscribe(testing::_)).Times(0);
  publish("video1", 8);
  ASSERT_EQ(outcomes_.back(), Kind::Committed);
  held.value()->object(1, folly::IOBuf::copyBuffer("tail"), {}, true);
  ASSERT_TRUE(publishCatalogUpdate(8, kBitrateCatalog));
  evb_.loopOnce(EVLOOP_NONBLOCK);
  EXPECT_EQ(subscribeAttempts_.at("video0"), 1);
  EXPECT_TRUE(laneReady("video0"));
  EXPECT_EQ(
      sent_,
      (std::vector<Sent>{
          {6, "video0", "v0"},
          {7, "head", "v0"},
          {8, "video1", "v1"},
          {7, "tail", ""}}));
  EXPECT_TRUE(
      testing::Mock::VerifyAndClearExpectations(handles_.at("video0").get()));
}

TEST_F(
    LaneManagerCatalogAdditionsTest,
    DrainOnlyLaneDoesNotMaskCurrentFailure) {
  auto video = subscribe(Role::Video);
  ASSERT_TRUE(video.hasValue());
  auto source = lanes_.at("video0")->beginSubgroup(6, 0, 0, {});
  ASSERT_TRUE(source.hasValue());
  source.value()->object(0, folly::IOBuf::copyBuffer("head"));
  ON_CALL(*policy_, select(_, "video0", 6, _, _))
      .WillByDefault(Return(planTo("video1", 10s)));
  ASSERT_TRUE(publishCatalogUpdate(7, kOnlyVideo1Catalog));
  EXPECT_CALL(*handles_.at("video0"), unsubscribe(testing::_)).Times(0);
  publish("video1", 7);
  ASSERT_EQ(outcomes_.back(), Kind::Committed);
  EXPECT_TRUE(
      testing::Mock::VerifyAndClearExpectations(handles_.at("video0").get()));
  EXPECT_CALL(*handles_.at("video0"), unsubscribe(testing::_));
  EXPECT_CALL(
      *client_,
      publishDone(
          testing::Field(
              &PublishDone::statusCode, PublishDoneStatusCode::UNAUTHORIZED)))
      .WillOnce(Return(folly::unit));
  lanes_.at("video1")->publishDone(
      {RequestID(1), PublishDoneStatusCode::UNAUTHORIZED, 0, "ended"});
}

TEST_F(
    LaneManagerEarlyDataTest,
    PendingLaneReappearancePreservesAcceptedStream) {
  servedCatalog_ = kBitrateCatalog;
  keepEarlySubgroup_ = true;
  removeEarlyLane_ = true;
  ON_CALL(*policy_, initialLane(_))
      .WillByDefault([](const SwitchingSet& lanes) {
        return lanes.find("video1") ? "video1" : "video0";
      });
  auto video = subscribeAfterEarlyData(false);
  ASSERT_TRUE(video.hasValue());
  ASSERT_TRUE(earlySubgroup_);
  auto source =
      std::dynamic_pointer_cast<ManagedSubscription>(lanes_.at("video1"));
  ASSERT_TRUE(source);
  ASSERT_EQ(source->state(), ManagedSubscription::State::Pending);
  auto updateCatalog = [&](uint64_t group, const std::string& json) {
    auto update = lanes_.at("catalog")->beginSubgroup(group, 0, 0, {});
    ASSERT_TRUE(update.hasValue());
    EXPECT_TRUE(update.value()
                    ->object(0, folly::IOBuf::copyBuffer(json), {}, true)
                    .hasValue());
  };
  updateCatalog(7, kOnlyVideo0Catalog);
  publish("video1", 7);
  publish("video0", 8);
  ASSERT_EQ(sent_, (std::vector<Sent>{{6, "head", "v1"}, {8, "video0", "v0"}}));
  updateCatalog(8, kBitrateCatalog);
  EXPECT_EQ(lanes_.at("video1"), source);
  EXPECT_EQ(source->state(), ManagedSubscription::State::Pending);
  EXPECT_EQ(subscribeAttempts_.at("video1"), 1);
  acceptEarly_.post();
  ASSERT_TRUE(run(folly::coro::timeout(source->subscribe(), 5s)).hasValue());
  EXPECT_TRUE(
      earlySubgroup_->object(1, folly::IOBuf::copyBuffer("tail"), {}, true)
          .hasValue());
  EXPECT_EQ(sent_.back(), (Sent{6, "tail", ""}));
  evb_.loopOnce(EVLOOP_NONBLOCK);
  EXPECT_TRUE(source->ready());
  video.value()->unsubscribe();
}

TEST_F(LaneManagerEarlyDataTest, DrainOnlyLateReplyKeepsTheRecoveryDeadline) {
  LaneManagerAbrOptions abr;
  abr.removedLaneWait = 100ms;
  manager_ =
      std::make_shared<MoQLaneManager>(proxy_, kBroadcast, kMaxWait, abr);
  servedCatalog_ = kBitrateCatalog;
  keepEarlySubgroup_ = true;
  removeEarlyLane_ = true;
  ON_CALL(*policy_, initialLane(_))
      .WillByDefault([](const SwitchingSet& lanes) {
        return lanes.find("video1") ? "video1" : "video0";
      });
  auto completed = std::make_shared<std::vector<PublishDone>>();
  ON_CALL(*client_, publishDone(_))
      .WillByDefault([completed](PublishDone done) {
        completed->push_back(std::move(done));
        return folly::unit;
      });
  auto video = subscribeAfterEarlyData(false);
  ASSERT_TRUE(video.hasValue());
  ASSERT_TRUE(earlySubgroup_);
  auto source =
      std::dynamic_pointer_cast<ManagedSubscription>(lanes_.at("video1"));
  ASSERT_TRUE(source);
  ASSERT_EQ(source->state(), ManagedSubscription::State::Pending);
  auto update = lanes_.at("catalog")->beginSubgroup(7, 0, 0, {});
  ASSERT_TRUE(update.hasValue());
  ASSERT_TRUE(
      update.value()
          ->object(0, folly::IOBuf::copyBuffer(kReplacementCohortCatalog))
          .hasValue());
  EXPECT_CALL(*handles_.at("video1"), unsubscribe(testing::_)).Times(0);
  acceptEarly_.post();
  ASSERT_TRUE(run(folly::coro::timeout(source->subscribe(), 1s)).hasValue());
  ASSERT_TRUE(source->ready());
  publish("video1", 7);
  EXPECT_EQ(sent_, (std::vector<Sent>{{6, "head", "v1"}}));
  ASSERT_TRUE(
      earlySubgroup_->object(1, folly::IOBuf::copyBuffer("tail")).hasValue());
  EXPECT_EQ(sent_.back(), (Sent{6, "tail", ""}));
  EXPECT_TRUE(completed->empty());
  EXPECT_TRUE(
      testing::Mock::VerifyAndClearExpectations(handles_.at("video1").get()));
  EXPECT_CALL(*handles_.at("video1"), unsubscribe(testing::_)).Times(1);

  ASSERT_TRUE(
      run(folly::coro::timeout(
          waitUntil([&] { return !completed->empty(); }), 1s)));
  ASSERT_EQ(completed->size(), 1);
  EXPECT_EQ(
      completed->front().statusCode, PublishDoneStatusCode::SUBSCRIPTION_ENDED);
}

}} // namespace moxygen::lane_manager
