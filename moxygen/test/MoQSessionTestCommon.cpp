/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "moxygen/test/MoQSessionTestCommon.h"

#include "moxygen/FillFetch.h"
#include "moxygen/MoQTrackProperties.h"

using namespace moxygen;
using testing::_;

namespace moxygen { namespace test {

// Constants
const size_t kTestMaxRequestID = 2;
const FullTrackName kTestTrackName{TrackNamespace{{"foo"}}, "bar"};
const TrackAlias kUselessAlias(std::numeric_limits<uint32_t>::max());

// Helper functions
std::shared_ptr<MockFetchHandle> makeFetchOkResult(
    const Fetch& fetch,
    const AbsoluteLocation& location) {
  return std::make_shared<MockFetchHandle>(FetchOk{
      fetch.requestID,
      GroupOrder::OldestFirst,
      /*endOfTrack=*/0,
      location});
}

std::shared_ptr<MockSubscriptionHandle> makeSubscribeOkResult(
    const SubscribeRequest& sub,
    const std::optional<AbsoluteLocation>& largest,
    const std::optional<uint8_t>& publisherPriority) {
  SubscribeOk subscribeOk;
  subscribeOk.requestID = sub.requestID;
  subscribeOk.trackAlias = TrackAlias(sub.requestID.value);
  subscribeOk.expires = std::chrono::milliseconds(0);
  subscribeOk.groupOrder = GroupOrder::OldestFirst;
  subscribeOk.largest = largest;
  if (publisherPriority.has_value()) {
    setPublisherPriority(subscribeOk, publisherPriority.value());
  }
  return std::make_shared<MockSubscriptionHandle>(std::move(subscribeOk));
}

TrackStatusOk makeTrackStatusOkResult(
    const TrackStatus& req,
    const std::optional<AbsoluteLocation>& largest) {
  return TrackStatusOk{
      .requestID = req.requestID,
      .trackAlias = TrackAlias(req.requestID.value),
      .expires = std::chrono::milliseconds(0),
      .groupOrder = GroupOrder::OldestFirst,
      .largest = largest};
}

Fetch getFetch(AbsoluteLocation start, AbsoluteLocation end) {
  return Fetch(
      RequestID(0), kTestTrackName, start, end, 0, GroupOrder::OldestFirst);
}

SubscribeRequest getSubscribe(const FullTrackName& ftn) {
  return SubscribeRequest{
      RequestID(0),
      ftn,
      0,
      GroupOrder::OldestFirst,
      true,
      LocationFilter::nextObject()};
}

SubscribeRequest subscribeWithFill(
    const FullTrackName& ftn,
    uint64_t joiningStart,
    std::optional<uint8_t> fillPriority) {
  auto sub = getSubscribe(ftn);
  FillParameters fill;
  // A joining FETCH counts back from the current group, one nearer than a
  // Location Filter's relative start.
  fill.locationFilter = LocationFilter::relativeStart(joiningStart + 1);
  fill.subscriberPriority = fillPriority;
  sub.fill = fill;
  return sub;
}

PublishDone getTrackEndedPublishDone(RequestID id) {
  return {id, PublishDoneStatusCode::TRACK_ENDED, 0, "end of track"};
}

TrackStatus getTrackStatus() {
  return TrackStatus{
      .requestID = RequestID(0),
      .fullTrackName = kTestTrackName,
      .groupOrder = std::nullopt,
      .filter = LocationFilter::nextObject()};
}

moxygen::SubscribeNamespace getSubscribeNamespace() {
  return SubscribeNamespace{
      RequestID(0), TrackNamespace{{"foo"}}, true /* forward */};
}

moxygen::SubscribeTracks getSubscribeTracks() {
  return SubscribeTracks{
      RequestID(0), TrackNamespace{{"foo"}}, true /* forward */};
}

moxygen::PublishNamespace getPublishNamespace() {
  return PublishNamespace{RequestID(0), TrackNamespace{{"foo"}}};
}

std::shared_ptr<MockSubscriptionHandle> makePublishHandle() {
  return std::make_shared<MockSubscriptionHandle>(SubscribeOk{
      RequestID(0),
      TrackAlias(100),
      std::chrono::milliseconds(0), // expires
      GroupOrder::OldestFirst,      // groupOrder
      std::nullopt,                 // largest
  });
}

void expectSubscribeUpdate(
    std::shared_ptr<MockSubscriptionHandle> mockHandle,
    folly::coro::Baton& baton) {
  EXPECT_CALL(*mockHandle, requestUpdateCalled)
      .WillOnce(
          testing::Invoke([&baton](const RequestUpdate&) { baton.post(); }));
  EXPECT_CALL(*mockHandle, requestUpdateResult)
      .WillOnce(
          testing::Return(
              folly::Expected<RequestOk, RequestError>(RequestOk{})));
}

// ParamBuilder implementation
ParamBuilder& ParamBuilder::add(TrackRequestParamKey key, uint64_t value) {
  params_.emplace_back(folly::to_underlying(key), value);
  return *this;
}

ParamBuilder& ParamBuilder::add(
    TrackRequestParamKey key,
    const std::string& value) {
  if (key == TrackRequestParamKey::AUTHORIZATION_TOKEN) {
    params_.emplace_back(
        folly::to_underlying(key),
        AuthToken{0, value, AuthToken::DontRegister});
  } else {
    params_.emplace_back(folly::to_underlying(key), value);
  }
  return *this;
}

std::vector<Parameter> ParamBuilder::build() {
  return std::move(params_);
}

// VersionParams implementation
VersionParams::VersionParams(std::vector<uint64_t> cv, uint64_t sv)
    : clientVersions(std::move(cv)), serverVersion(sv) {}

std::string versionParamsName(
    const testing::TestParamInfo<VersionParams>& info) {
  const auto& params = info.param;
  auto server =
      "Draft" + std::to_string(getDraftMajorVersion(params.serverVersion));
  if (params.clientVersions.size() == 1 &&
      params.clientVersions[0] == params.serverVersion) {
    return server;
  }
  std::string name = "Client";
  for (auto version : params.clientVersions) {
    name += "Draft" + std::to_string(getDraftMajorVersion(version));
  }
  return name + "_Server" + server;
}

void PrintTo(const VersionParams& params, std::ostream* os) {
  *os << versionParamsName(testing::TestParamInfo<VersionParams>(params, 0));
}

std::vector<VersionParams> getSupportedVersionParams() {
  std::vector<VersionParams> result;
  result.reserve(kSupportedVersions.size());
  for (auto supportedVersion : kSupportedVersions) {
    result.emplace_back(
        std::vector<uint64_t>{supportedVersion}, supportedVersion);
  }
  return result;
}

// TestTimeoutCallback implementation
void TestTimeoutCallback::timeoutExpired() noexcept {
  XLOG(FATAL) << "Test timeout expired after 10 seconds - test hung!";
}

// MoQSessionTest implementation
void MoQSessionTest::SetUp() {
  // Schedule timeout to crash test if it hangs
  eventBase_.timer().scheduleTimeout(&testTimeout_, std::chrono::seconds(10));
  MoQExecutor_ = std::make_shared<RecordingMoQExecutor>(&eventBase_);
  std::tie(clientWt_, serverWt_) =
      proxygen::test::FakeSharedWebTransport::makeSharedWebTransport();
  clientWt_->setDeliveryExecutor(&eventBase_);
  serverWt_->setDeliveryExecutor(&eventBase_);
  auto version = getServerSelectedVersion();
  clientSession_ = std::make_shared<MoQRelaySession>(
      folly::MaybeManagedPtr<proxygen::WebTransport>(clientWt_.get()),
      version,
      MoQExecutor_);
  serverWt_->setPeerHandler(clientSession_.get());

  serverSession_ = std::make_shared<MoQRelaySession>(
      folly::MaybeManagedPtr<proxygen::WebTransport>(serverWt_.get()),
      version,
      *this,
      MoQExecutor_,
      serverAuthTokenCacheEnabled_);
  clientWt_->setPeerHandler(serverSession_.get());

  fetchCallback_ = std::make_shared<testing::StrictMock<MockFetchConsumer>>();
  subscribeCallback_ =
      std::make_shared<testing::StrictMock<MockTrackConsumer>>();

  // Set default behavior for setTrackAlias to return success
  ON_CALL(*subscribeCallback_, setTrackAlias(_))
      .WillByDefault(
          testing::Return(
              folly::Expected<folly::Unit, MoQPublishError>(folly::unit)));
  EXPECT_CALL(*subscribeCallback_, setTrackAlias(_)).Times(testing::AtLeast(0));

  clientSubscriberStatsCallback_ =
      std::make_shared<testing::NiceMock<MockSubscriberStats>>();
  clientSession_->setSubscriberStatsCallback(clientSubscriberStatsCallback_);

  clientPublisherStatsCallback_ =
      std::make_shared<testing::NiceMock<MockPublisherStats>>();
  clientSession_->setPublisherStatsCallback(clientPublisherStatsCallback_);

  serverSubscriberStatsCallback_ =
      std::make_shared<testing::NiceMock<MockSubscriberStats>>();
  serverSession_->setSubscriberStatsCallback(serverSubscriberStatsCallback_);

  serverPublisherStatsCallback_ =
      std::make_shared<testing::NiceMock<MockPublisherStats>>();
  serverSession_->setPublisherStatsCallback(serverPublisherStatsCallback_);
}

void MoQSessionTest::TearDown() {
  // Cancel the timeout to prevent false alarms after test completes
  testTimeout_.cancelTimeout();
  // Verify every locally-initiated stream (both halves of each bidi, plus
  // each uni's write half) reached terminal state (FIN or RST). One control
  // stream per endpoint is intentionally kept open for the session lifetime
  // and is exempted based on the negotiated version:
  //   - pre-draft-18: client opens a bidi control stream (id 0); no uni
  //     control exists.
  //   - draft-18+:    each endpoint opens a uni control stream (client id 2,
  //                   server id 3); no bidi control exists.
  auto extractIds = [](const auto& container) {
    std::vector<uint64_t> ids;
    ids.reserve(container.size());
    if constexpr (requires { container.begin()->first; }) {
      for (const auto& [id, _] : container) {
        ids.push_back(id);
      }
    } else {
      for (const auto& id : container) {
        ids.push_back(id);
      }
    }
    return ids;
  };
  auto checkLeak = [&](const auto& container,
                       folly::Optional<uint64_t> exemptId,
                       std::string_view kind,
                       std::string_view side) {
    std::string leaks;
    for (uint64_t id : extractIds(container)) {
      if (exemptId && id == *exemptId) {
        continue;
      }
      if (!leaks.empty()) {
        leaks += ',';
      }
      leaks += std::to_string(id);
    }
    EXPECT_TRUE(leaks.empty())
        << side << "-initiated " << kind
        << " streams not fully terminated: ids=[" << leaks << "]";
  };

  const bool uniControl = useUniControlStreams(getServerSelectedVersion());
  constexpr uint64_t kClientControlBidiId = 0;
  constexpr uint64_t kClientControlUniId = 2;
  constexpr uint64_t kServerControlUniId = 3;
  const folly::Optional<uint64_t> clientBidiExempt =
      uniControl ? folly::none : folly::make_optional(kClientControlBidiId);
  const folly::Optional<uint64_t> clientUniExempt =
      uniControl ? folly::make_optional(kClientControlUniId) : folly::none;
  const folly::Optional<uint64_t> serverUniExempt =
      uniControl ? folly::make_optional(kServerControlUniId) : folly::none;

  if (clientWt_) {
    checkLeak(
        clientWt_->openLocalBidiStreams(), clientBidiExempt, "bidi", "client");
    checkLeak(
        clientWt_->openLocalUniStreams(), clientUniExempt, "uni", "client");
  }
  if (serverWt_) {
    checkLeak(serverWt_->openLocalBidiStreams(), folly::none, "bidi", "server");
    checkLeak(
        serverWt_->openLocalUniStreams(), serverUniExempt, "uni", "server");
  }
}

folly::Expected<folly::Unit, SessionCloseErrorCode>
MoQSessionTest::validateAuthority(
    const moxygen::Setup& /* clientSetup */,
    uint64_t /* negotiatedVersion */,
    std::shared_ptr<MoQSession> /* session */) {
  // For test purposes, always return success
  return folly::unit;
}

folly::Try<moxygen::Setup> MoQSessionTest::onClientSetup(
    moxygen::Setup setup,
    const std::shared_ptr<MoQSession>&) {
  if (invalidVersion_) {
    return folly::Try<moxygen::Setup>(std::runtime_error("invalid version"));
  }

  EXPECT_EQ(setup.params.at(0).key, folly::to_underlying(SetupKey::PATH));
  EXPECT_EQ(setup.params.at(0).asString, "/foo");
  if (!useBidiRequestStreams(getServerSelectedVersion())) {
    EXPECT_EQ(
        setup.params.at(1).key, folly::to_underlying(SetupKey::MAX_REQUEST_ID));
    EXPECT_EQ(setup.params.at(1).asUint64, initialMaxRequestID_);
    EXPECT_EQ(
        setup.params.at(2).key,
        folly::to_underlying(SetupKey::MAX_AUTH_TOKEN_CACHE_SIZE));
  }
  if (failServerSetup_) {
    return folly::makeTryWith(
        []() -> moxygen::Setup { throw std::runtime_error("failed"); });
  }
  return folly::Try<moxygen::Setup>([&]() {
    moxygen::Setup ss;
    ss.params.insertParam(
        SetupParameter{
            folly::to_underlying(SetupKey::MAX_REQUEST_ID),
            initialMaxRequestID_});
    if (!useBidiRequestStreams(getServerSelectedVersion())) {
      ss.params.insertParam(
          SetupParameter{
              folly::to_underlying(SetupKey::MAX_AUTH_TOKEN_CACHE_SIZE), 16});
    }
    if (serverSendsAuthority_) {
      ss.params.insertParam(
          SetupParameter{
              folly::to_underlying(SetupKey::AUTHORITY), "moq.example"});
    }
    return ss;
  }());
}

folly::coro::movable_task<void> MoQSessionTest::setupMoQSession() {
  clientSession_->setPublishHandler(clientPublisher);
  clientSession_->setSubscribeHandler(clientSubscriber);
  clientSession_->start();
  serverSession_->setPublishHandler(serverPublisher);
  serverSession_->setSubscribeHandler(serverSubscriber);
  serverSession_->start();
  clientSession_->setServerMaxTokenCacheSizeGuess(1024);

  if (useUniControlStreams(getServerSelectedVersion())) {
    // Draft 18+: server proactively sends SERVER_SETUP on its uni stream.
    // Auth token aliasing is disabled in this mode, so skip the cache size.
    moxygen::Setup serverSetupMsg;
    serverSetupMsg.params.insertParam(
        SetupParameter{
            folly::to_underlying(SetupKey::MAX_REQUEST_ID),
            initialMaxRequestID_});
    serverSession_->sendSetup(std::move(serverSetupMsg));
  }

  auto serverSetup =
      co_await clientSession_->setup(getClientSetup(initialMaxRequestID_));

  if (!useBidiRequestStreams(getServerSelectedVersion())) {
    EXPECT_EQ(
        serverSetup.params.at(0).key,
        folly::to_underlying(SetupKey::MAX_REQUEST_ID));
    EXPECT_EQ(serverSetup.params.at(0).asUint64, initialMaxRequestID_);
  }
}

folly::coro::movable_task<void> MoQSessionTest::setupMoQSessionForPublish(
    uint64_t maxRequestID) {
  // Set up expectations for stats callbacks to prevent GMOCK warnings
  EXPECT_CALL(*serverSubscriberStatsCallback_, onPublish())
      .WillRepeatedly(testing::Return());
  EXPECT_CALL(*serverSubscriberStatsCallback_, onPublishOk())
      .WillRepeatedly(testing::Return());
  EXPECT_CALL(*serverSubscriberStatsCallback_, onPublishError(testing::_))
      .WillRepeatedly(testing::Return());

  EXPECT_CALL(*clientPublisherStatsCallback_, onPublishSuccess())
      .WillRepeatedly(testing::Return());
  EXPECT_CALL(*clientPublisherStatsCallback_, onPublishError(testing::_))
      .WillRepeatedly(testing::Return());
  EXPECT_CALL(*clientPublisherStatsCallback_, recordPublishLatency(testing::_))
      .WillRepeatedly(testing::Return());

  EXPECT_CALL(*serverPublisherStatsCallback_, onPublishSuccess())
      .WillRepeatedly(testing::Return());
  EXPECT_CALL(*serverPublisherStatsCallback_, onPublishError(testing::_))
      .WillRepeatedly(testing::Return());
  EXPECT_CALL(*serverPublisherStatsCallback_, recordPublishLatency(testing::_))
      .WillRepeatedly(testing::Return());

  clientSession_->setPublishHandler(clientPublisher);
  clientSession_->setSubscribeHandler(clientSubscriber);
  clientSession_->start();
  serverSession_->setPublishHandler(serverPublisher);
  serverSession_->setSubscribeHandler(serverSubscriber);
  serverSession_->start();

  if (useUniControlStreams(getServerSelectedVersion())) {
    // Draft 18+: server proactively sends SERVER_SETUP on its uni stream.
    // Auth token aliasing is disabled in this mode, so skip the cache size.
    moxygen::Setup serverSetupMsg;
    serverSetupMsg.params.insertParam(
        SetupParameter{
            folly::to_underlying(SetupKey::MAX_REQUEST_ID), maxRequestID});
    serverSession_->sendSetup(std::move(serverSetupMsg));
  }

  auto serverSetup =
      co_await clientSession_->setup(getClientSetup(maxRequestID));

  if (!useBidiRequestStreams(getServerSelectedVersion())) {
    EXPECT_EQ(
        serverSetup.params.at(0).key,
        folly::to_underlying(SetupKey::MAX_REQUEST_ID));
    EXPECT_EQ(serverSetup.params.at(0).asUint64, maxRequestID);
  }
}

folly::coro::movable_task<void> MoQSessionTest::publishRequestUpdateRoundTrip(
    std::string_view okFailureMsg) {
  co_await setupMoQSessionForPublish(initialMaxRequestID_);

  PublishRequest pub{
      RequestID(0),
      FullTrackName{TrackNamespace{{"test"}}, "test-track"},
      TrackAlias(100),
      GroupOrder::OldestFirst,
      AbsoluteLocation{0, 100},
      true,
      {}, // extensions
  };
  std::shared_ptr<SubscriptionHandle> capturedHandle;
  folly::coro::Baton subscribeUpdateProcessed;

  EXPECT_CALL(*serverSubscriber, publish(_, _))
      .WillOnce(
          [&](const PublishRequest& actualPub,
              std::shared_ptr<SubscriptionHandle> subHandle)
              -> Subscriber::PublishResult {
            capturedHandle = std::move(subHandle);
            return makePublishOkResult(actualPub);
          });

  auto handle = makePublishHandle();
  expectSubscribeUpdate(handle, subscribeUpdateProcessed);

  auto publishResult = clientSession_->publish(std::move(pub), handle);
  EXPECT_TRUE(publishResult.hasValue());
  if (!publishResult.hasValue()) {
    co_return;
  }
  auto replyRes = co_await std::move(publishResult.value().reply);
  EXPECT_TRUE(replyRes.hasValue());
  if (!replyRes.hasValue()) {
    co_return;
  }

  SubscribeUpdate subscribeUpdate{
      RequestID(0),
      RequestID(0),
      LocationFilter::range({0, 0}, {10, 0}),
      kDefaultPriority + 1,
      true};

  EXPECT_CALL(*serverSubscriberStatsCallback_, onRequestUpdate());
  EXPECT_CALL(*clientPublisherStatsCallback_, onRequestUpdate());

  auto updateResult = co_await capturedHandle->requestUpdate(subscribeUpdate);
  EXPECT_TRUE(updateResult.hasValue()) << okFailureMsg;
  co_await subscribeUpdateProcessed;

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

folly::DrivableExecutor* MoQSessionTest::getExecutor() {
  return &eventBase_;
}

void MoQSessionTest::expectFetch(
    const std::function<TaskFetchResult(Fetch, std::shared_ptr<FetchConsumer>)>&
        lambda,
    std::optional<FetchErrorCode> error) {
  if (error) {
    EXPECT_CALL(*serverPublisherStatsCallback_, onFetchError(*error))
        .RetiresOnSaturation();
  } else {
    EXPECT_CALL(*serverPublisherStatsCallback_, onFetchSuccess())
        .RetiresOnSaturation();
  }
  expectFillFetch(lambda);
}

void MoQSessionTest::expectFillFetch(
    const std::function<TaskFetchResult(Fetch, std::shared_ptr<FetchConsumer>)>&
        lambda) {
  EXPECT_CALL(*serverPublisher, fetch(_, _))
      .WillOnce(lambda)
      .RetiresOnSaturation();
}

void MoQSessionTest::expectBeginFill() {
  EXPECT_CALL(*subscribeCallback_, beginFill(testing::_))
      .WillOnce(
          testing::Return(
              folly::Expected<std::shared_ptr<FetchConsumer>, MoQPublishError>(
                  fetchCallback_)));
}

void MoQSessionTest::serveFill(
    RequestID requestID,
    const std::optional<FillParameters>& fill,
    std::shared_ptr<TrackConsumer> pub,
    std::optional<AbsoluteLocation> largest) {
  if (!fill) {
    return;
  }
  auto fetch = makeFillFetch(
      kTestTrackName,
      requestID,
      LocationFilter::nextObject(),
      *fill,
      largest,
      kDefaultPriority,
      TrackRequestParameters{FrameType::SUBSCRIBE});
  if (fetch) {
    serveFillFromFetch(
        getExecutor(), serverPublisher, std::move(pub), std::move(*fetch));
  }
}

void MoQSessionTest::expectFetchSuccess() {
  EXPECT_CALL(*clientSubscriberStatsCallback_, onFetchSuccess());
  EXPECT_CALL(*clientSubscriberStatsCallback_, onSubscriptionStreamOpened())
      .Times(0);
  EXPECT_CALL(*clientSubscriberStatsCallback_, onSubscriptionStreamClosed())
      .Times(0);
}

std::shared_ptr<moxygen::MockSubscriberStats>
MoQSessionTest::getSubscriberStatsCallback(
    MoQControlCodec::Direction direction) {
  switch (direction) {
    case MoQControlCodec::Direction::SERVER:
      return serverSubscriberStatsCallback_;
    case MoQControlCodec::Direction::CLIENT:
      return clientSubscriberStatsCallback_;
    default:
      return nullptr;
  }
}

std::shared_ptr<moxygen::MockPublisherStats>
MoQSessionTest::getPublisherStatsCallback(
    MoQControlCodec::Direction direction) {
  switch (direction) {
    case MoQControlCodec::Direction::SERVER:
      return serverPublisherStatsCallback_;
    case MoQControlCodec::Direction::CLIENT:
      return clientPublisherStatsCallback_;
    default:
      return nullptr;
  }
}

std::shared_ptr<moxygen::MockPublisher> MoQSessionTest::getPublisher(
    MoQControlCodec::Direction direction) {
  switch (direction) {
    case MoQControlCodec::Direction::SERVER:
      return serverPublisher;
    case MoQControlCodec::Direction::CLIENT:
      return clientPublisher;
    default:
      return nullptr;
  }
}

std::shared_ptr<moxygen::MockSubscriber> MoQSessionTest::getSubscriber(
    MoQControlCodec::Direction direction) {
  switch (direction) {
    case MoQControlCodec::Direction::SERVER:
      return serverSubscriber;
    case MoQControlCodec::Direction::CLIENT:
      return clientSubscriber;
    default:
      return nullptr;
  }
}

MoQControlCodec::Direction MoQSessionTest::oppositeDirection(
    MoQControlCodec::Direction direction) {
  return (direction == MoQControlCodec::Direction::CLIENT)
      ? MoQControlCodec::Direction::SERVER
      : MoQControlCodec::Direction::CLIENT;
}

void MoQSessionTest::expectSubscribe(
    const std::function<TaskSubscribeResult(
        const SubscribeRequest&,
        std::shared_ptr<TrackConsumer>)>& lambda,
    MoQControlCodec::Direction direction,
    const std::optional<SubscribeErrorCode>& error,
    bool expectResultStat) {
  EXPECT_CALL(*getPublisher(direction), subscribe(_, _))
      .WillOnce(
          [this, lambda, error, direction, expectResultStat](
              auto sub, auto pub) -> TaskSubscribeResult {
            EXPECT_CALL(
                *getSubscriberStatsCallback(oppositeDirection(direction)),
                recordSubscribeLatency(_));
            pub->setTrackAlias(TrackAlias(sub.requestID.value));
            if (expectResultStat) {
              if (error) {
                EXPECT_CALL(
                    *getPublisherStatsCallback(direction),
                    onSubscribeError(*error))
                    .RetiresOnSaturation();
              } else {
                EXPECT_CALL(
                    *getPublisherStatsCallback(direction), onSubscribeSuccess())
                    .RetiresOnSaturation();
              }
            }
            return lambda(sub, pub);
          })
      .RetiresOnSaturation();
}

void MoQSessionTest::expectPublishDone(MoQControlCodec::Direction recipient) {
  EXPECT_CALL(
      *getPublisherStatsCallback(oppositeDirection(recipient)),
      onPublishDone(_));
  EXPECT_CALL(
      *getPublisherStatsCallback(oppositeDirection(recipient)),
      onSubscriptionEnd());
  EXPECT_CALL(*getSubscriberStatsCallback(recipient), onPublishDone(_));
  EXPECT_CALL(*getSubscriberStatsCallback(recipient), onSubscriptionEnd());
  EXPECT_CALL(*subscribeCallback_, publishDone(_)).WillOnce([&] {
    publishDone_.post();
    return folly::unit;
  });
}

moxygen::Setup MoQSessionTest::getClientSetup(uint64_t initialMaxRequestID) {
  moxygen::Setup setup;
  setup.params.insertParam(
      SetupParameter{folly::to_underlying(SetupKey::PATH), "/foo"});
  setup.params.insertParam(
      SetupParameter{
          folly::to_underlying(SetupKey::MAX_REQUEST_ID), initialMaxRequestID});
  setup.params.insertParam(
      SetupParameter{
          folly::to_underlying(SetupKey::MAX_AUTH_TOKEN_CACHE_SIZE), 16});
  return setup;
}

uint64_t MoQSessionTest::getServerSelectedVersion() {
  return GetParam().serverVersion;
}

uint64_t MoQSessionTest::serverObjectStreamId(uint64_t n) const {
  // Server uni IDs are 3, 7, 11, ...; draft 18 reserves 3 for the control
  // stream.
  uint64_t base = useUniControlStreams(GetParam().serverVersion) ? 7 : 3;
  return base + n * 4;
}

uint8_t MoQSessionTest::getRequestIDMultiplier() const {
  return 2;
}

folly::coro::movable_task<void> MoQSessionTest::rescheduleN(int n) {
  for (int i = 0; i < n; ++i) {
    co_await folly::coro::co_reschedule_on_current_executor;
  }
}

INSTANTIATE_TEST_SUITE_P(
    Draft18Test,
    Draft18Test,
    testing::Values(
        VersionParams{{kVersionDraft18}, kVersionDraft18},
        VersionParams{{kVersionDraft22}, kVersionDraft22}),
    versionParamsName);

INSTANTIATE_TEST_SUITE_P(
    Draft22Test,
    Draft22Test,
    testing::Values(VersionParams{{kVersionDraft22}, kVersionDraft22}),
    versionParamsName);

namespace {
std::vector<VersionParams> getPreDraft18VersionParams() {
  std::vector<VersionParams> result;
  result.reserve(kSupportedVersions.size());
  for (auto v : kSupportedVersions) {
    if (getDraftMajorVersion(v) >= 18) {
      continue;
    }
    result.emplace_back(std::vector<uint64_t>{v}, v);
  }
  return result;
}
} // namespace

INSTANTIATE_TEST_SUITE_P(
    PreDraft18Test,
    PreDraft18Test,
    testing::ValuesIn(getPreDraft18VersionParams()),
    versionParamsName);

}} // namespace moxygen::test
