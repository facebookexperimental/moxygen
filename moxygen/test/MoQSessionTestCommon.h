/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <folly/Singleton.h>
#include <folly/coro/BlockingWait.h>
#include <folly/coro/Sleep.h>
#include <folly/futures/ThreadWheelTimekeeper.h>
#include <folly/io/async/EventBase.h>
#include <folly/logging/xlog.h>
#include <folly/portability/GMock.h>
#include <folly/portability/GTest.h>
#include <proxygen/lib/http/webtransport/test/FakeSharedWebTransport.h>
#include <moxygen/MoQClient.h>
#include <moxygen/MoQClientBase.h>
#include <moxygen/relay/MoQRelayClient.h>
#include "moxygen/MoQSession.h"

#include <quic/common/events/QuicTimer.h>
#include <moxygen/events/MoQFollyExecutorImpl.h>
#include <moxygen/test/Mocks.h>
#include <moxygen/test/TestHelpers.h>
#include <moxygen/test/TestUtils.h>
#include "moxygen/MoQRelaySession.h"

#include <string_view>

namespace moxygen { namespace test {

// MoQExecutor that records the timeout durations passed to scheduleTimeout
class RecordingMoQExecutor : public MoQFollyExecutorImpl {
 public:
  explicit RecordingMoQExecutor(folly::EventBase* evb)
      : MoQFollyExecutorImpl(evb) {}

  void scheduleTimeout(
      quic::QuicTimerCallback* callback,
      std::chrono::milliseconds timeout) override {
    scheduledTimeouts.push_back(timeout);
    MoQFollyExecutorImpl::scheduleTimeout(callback, timeout);
  }

  std::vector<std::chrono::milliseconds> scheduledTimeouts;
};

// Constants
extern const size_t kTestMaxRequestID;
extern const FullTrackName kTestTrackName;
extern const TrackAlias kUselessAlias;

// Matcher for chain data length
MATCHER_P(HasChainDataLengthOf, n, "") {
  return arg->computeChainDataLength() == uint64_t(n);
}

// Helper functions
std::shared_ptr<MockFetchHandle> makeFetchOkResult(
    const Fetch& fetch,
    const AbsoluteLocation& location);

std::shared_ptr<MockSubscriptionHandle> makeSubscribeOkResult(
    const SubscribeRequest& sub,
    const std::optional<AbsoluteLocation>& largest = std::nullopt,
    const std::optional<uint8_t>& publisherPriority = std::nullopt);

TrackStatusOk makeTrackStatusOkResult(
    const TrackStatus& req,
    const std::optional<AbsoluteLocation>& largest = std::nullopt);

inline Publisher::SubscribeNamespaceResult makeSubscribeNamespaceOkResult(
    const auto& subNs) {
  return std::make_shared<MockSubscribeNamespaceHandle>(
      SubscribeNamespaceOk({RequestID(0), subNs.trackNamespacePrefix}));
}

inline Subscriber::PublishNamespaceResult makePublishNamespaceOkResult(
    const auto& pubNs) {
  return std::make_shared<MockPublishNamespaceHandle>(PublishNamespaceOk(
      {.requestID = pubNs.requestID, .requestSpecificParams = {}}));
}

inline Subscriber::PublishResult makePublishOkResult(
    const auto& pub,
    bool expectDone = true) {
  auto mockConsumer = std::make_shared<MockTrackConsumer>();
  EXPECT_CALL(*mockConsumer, setTrackAlias(testing::_))
      .WillRepeatedly(
          testing::Return(
              folly::Expected<folly::Unit, MoQPublishError>(folly::unit)));
  if (expectDone) {
    EXPECT_CALL(*mockConsumer, publishDone(testing::_))
        .WillOnce(testing::Return(folly::unit));
  }

  // Create PublishOk directly
  PublishOk publishOk{
      pub.requestID,
      true, // forward
      128,  // subscriber priority
      std::nullopt,
      LocationFilter::nextObject(),
  };

  // Create the reply task that returns the PublishOk
  auto replyTask =
      folly::coro::makeTask<folly::Expected<PublishOk, PublishError>>(
          std::move(publishOk));

  return Subscriber::PublishConsumerAndReplyTask{
      std::static_pointer_cast<TrackConsumer>(mockConsumer),
      std::move(replyTask)};
}

Fetch getFetch(AbsoluteLocation start, AbsoluteLocation end);

SubscribeRequest getSubscribe(const FullTrackName& ftn);

// A SUBSCRIBE asking for a fill that covers joiningStart groups back from the
// current group.
SubscribeRequest subscribeWithFill(
    const FullTrackName& ftn,
    uint64_t joiningStart,
    std::optional<uint8_t> fillPriority = std::nullopt);

PublishDone getTrackEndedPublishDone(RequestID id);

TrackStatus getTrackStatus();

moxygen::SubscribeNamespace getSubscribeNamespace();

moxygen::SubscribeTracks getSubscribeTracks();

moxygen::PublishNamespace getPublishNamespace();

std::shared_ptr<MockSubscriptionHandle> makePublishHandle();

// Helper to set up mock expectations for subscribeUpdate
void expectSubscribeUpdate(
    std::shared_ptr<MockSubscriptionHandle> mockHandle,
    folly::coro::Baton& baton);

// Helper class to build a vector of Parameter for tests
class ParamBuilder {
 public:
  ParamBuilder() = default;

  // Add a uint64_t parameter
  ParamBuilder& add(TrackRequestParamKey key, uint64_t value);

  // Add a string parameter (for AUTHORIZATION_TOKEN)
  ParamBuilder& add(TrackRequestParamKey key, const std::string& value);

  std::vector<Parameter> build();

 private:
  std::vector<Parameter> params_;
};

struct VersionParams {
  std::vector<uint64_t> clientVersions;
  uint64_t serverVersion;

  VersionParams(std::vector<uint64_t> cv, uint64_t sv);
};

// Prints a VersionParams as its test name, e.g. "Draft18".
void PrintTo(const VersionParams& params, std::ostream* os);

// Names a VersionParams test by its drafts, e.g. "Draft18".
std::string versionParamsName(
    const testing::TestParamInfo<VersionParams>& info);

std::vector<VersionParams> getSupportedVersionParams();

// Timeout callback to prevent tests from hanging indefinitely
class TestTimeoutCallback : public folly::HHWheelTimer::Callback {
 public:
  void timeoutExpired() noexcept override;
};

// Main test fixture
class MoQSessionTest : public testing::TestWithParam<VersionParams>,
                       public MoQSession::ServerSetupCallback {
 public:
  void SetUp() override;
  void TearDown() override;

  folly::Expected<folly::Unit, SessionCloseErrorCode> validateAuthority(
      const moxygen::Setup& clientSetup,
      uint64_t negotiatedVersion,
      std::shared_ptr<MoQSession> session) override;

  folly::Try<moxygen::Setup> onClientSetup(
      moxygen::Setup setup,
      const std::shared_ptr<MoQSession>&) override;

  virtual folly::coro::movable_task<void> setupMoQSession();
  virtual folly::coro::movable_task<void> setupMoQSessionForPublish(
      uint64_t maxRequestID = 10);

  // Shared body for the PUBLISH REQUEST_UPDATE round-trip tests on both
  // MoQSessionTest and Draft18Test. okFailureMsg is logged if the REQUEST_OK
  // reply to the requestUpdate is missing.
  folly::coro::movable_task<void> publishRequestUpdateRoundTrip(
      std::string_view okFailureMsg);

  folly::DrivableExecutor* getExecutor();

 protected:
  using TaskFetchResult = folly::coro::movable_task<Publisher::FetchResult>;
  void expectFetch(
      const std::function<
          TaskFetchResult(Fetch, std::shared_ptr<FetchConsumer>)>& lambda,
      std::optional<FetchErrorCode> error = std::nullopt);

  void expectFetchSuccess();

  // The fetch that serves a fill, which records no fetch outcome stat.
  void expectFillFetch(
      const std::function<
          TaskFetchResult(Fetch, std::shared_ptr<FetchConsumer>)>& lambda);

  // Routes the subscription's fill fetch stream to fetchCallback_.
  void expectBeginFill();

  // Serves a fill on kTestTrackName the way a publisher does, from
  // serverPublisher's own fetch(). Does nothing if `fill` is empty.
  void serveFill(
      RequestID requestID,
      const std::optional<FillParameters>& fill,
      std::shared_ptr<TrackConsumer> pub,
      std::optional<AbsoluteLocation> largest);

  using TaskSubscribeResult =
      folly::coro::movable_task<Publisher::SubscribeResult>;

  std::shared_ptr<moxygen::MockSubscriberStats> getSubscriberStatsCallback(
      MoQControlCodec::Direction direction);

  std::shared_ptr<moxygen::MockPublisherStats> getPublisherStatsCallback(
      MoQControlCodec::Direction direction);

  std::shared_ptr<moxygen::MockPublisher> getPublisher(
      MoQControlCodec::Direction direction);

  std::shared_ptr<moxygen::MockSubscriber> getSubscriber(
      MoQControlCodec::Direction direction);

  MoQControlCodec::Direction oppositeDirection(
      MoQControlCodec::Direction direction);

  void expectSubscribe(
      const std::function<TaskSubscribeResult(
          const SubscribeRequest&,
          std::shared_ptr<TrackConsumer>)>& lambda,
      MoQControlCodec::Direction direction = MoQControlCodec::Direction::SERVER,
      const std::optional<SubscribeErrorCode>& error = std::nullopt,
      bool expectResultStat = true);

  void expectPublishDone(
      MoQControlCodec::Direction recipient =
          MoQControlCodec::Direction::CLIENT);

  // GCC barfs when using struct brace initializers inside a coroutine?
  // Helper function to make ClientSetup with MAX_REQUEST_ID
  moxygen::Setup getClientSetup(uint64_t initialMaxRequestID);

  uint64_t getServerSelectedVersion();

  uint8_t getRequestIDMultiplier() const;

  // Helper for object delivery validation tests (defined in
  // MoQSessionObjectDeliveryTests.cpp)
  using TestLogicFn = std::function<void(
      const SubscribeRequest& sub,
      std::shared_ptr<TrackConsumer> pub,
      std::shared_ptr<SubgroupConsumer> sgp,
      std::shared_ptr<MockSubgroupConsumer> sgc)>;
  folly::coro::movable_task<void> publishValidationTest(
      TestLogicFn testLogic,
      TrackConsumer::BeginSubgroupOptions beginOptions = {});

  folly::coro::movable_task<void> rescheduleN(int n);

  // Returns the stream ID of the nth (0-based) object uni stream on the server.
  // In draft 18, the server uses uni stream 2 for its outgoing control,
  // so object streams start at 6 instead of 2.
  uint64_t serverObjectStreamId(uint64_t n = 0) const;

  folly::EventBase eventBase_;
  std::shared_ptr<MoQFollyExecutorImpl> MoQExecutor_;
  std::unique_ptr<proxygen::test::FakeSharedWebTransport> clientWt_;
  std::unique_ptr<proxygen::test::FakeSharedWebTransport> serverWt_;
  std::shared_ptr<MoQSession> clientSession_;
  std::shared_ptr<MoQSession> serverSession_;
  std::shared_ptr<MockPublisher> clientPublisher{
      std::make_shared<MockPublisher>()};
  std::shared_ptr<MockPublisher> serverPublisher{
      std::make_shared<MockPublisher>()};
  std::shared_ptr<MockSubscriber> clientSubscriber{
      std::make_shared<MockSubscriber>()};
  std::shared_ptr<MockSubscriber> serverSubscriber{
      std::make_shared<MockSubscriber>()};
  uint64_t initialMaxRequestID_{kTestMaxRequestID * getRequestIDMultiplier()};
  bool failServerSetup_{false};
  bool serverAuthTokenCacheEnabled_{true};
  bool invalidVersion_{false};
  bool serverSendsAuthority_{false};
  TrackAlias nextAlias_{12345};
  std::shared_ptr<testing::StrictMock<MockFetchConsumer>> fetchCallback_;
  std::shared_ptr<testing::StrictMock<MockTrackConsumer>> subscribeCallback_;
  folly::coro::Baton publishDone_;
  std::shared_ptr<MockSubscriberStats> clientSubscriberStatsCallback_;
  std::shared_ptr<MockPublisherStats> clientPublisherStatsCallback_;
  std::shared_ptr<MockSubscriberStats> serverSubscriberStatsCallback_;
  std::shared_ptr<MockPublisherStats> serverPublisherStatsCallback_;
  TestTimeoutCallback testTimeout_;
};

// Parameterized to draft 18+ only. Use for tests that exercise bidi request
// streams, uni control streams, or other draft-18-introduced behavior.
class Draft18Test : public MoQSessionTest {};

// Parameterized to draft 22+ only.
class Draft22Test : public MoQSessionTest {};

// Parameterized to pre-draft-18 versions only. Use for tests that exercise
// MAX_REQUEST_ID / REQUESTS_BLOCKED request-ID flow control, which was
// removed in draft 18 in favor of QUIC bidi stream limits.
class PreDraft18Test : public MoQSessionTest {};

}} // namespace moxygen::test
