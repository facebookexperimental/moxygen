/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <fmt/format.h>
#include <folly/coro/BlockingWait.h>
#include <folly/io/async/EventBase.h>
#include <folly/io/async/Request.h>
#include <folly/portability/GMock.h>
#include <folly/portability/GTest.h>
#include <moxygen/MoQClient.h>
#include <moxygen/events/MoQFollyExecutorImpl.h>
#include <moxygen/relay/MoQRelayClient.h>
#include <moxygen/samples/date/DatePublisher.h>
#include <moxygen/test/MockMoQSession.h>
#include <moxygen/test/Mocks.h>
#include <charconv>
#include <chrono>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

using namespace testing;
using namespace moxygen;
using namespace moxygen::test;

namespace {

// The date track is one group per minute: object 0 carries the minute, object
// s + 1 carries second s, and the group ends at object 61.
constexpr uint64_t kMinute = 29944775;

// The current group of the FETCH tests. The clock stands at its second 20, so
// the publisher's Largest Object is {kGroup, 21}.
constexpr uint64_t kGroup = kMinute + 2;
constexpr uint64_t kGroupSecond = 20;
constexpr uint64_t kLargestObject = kGroupSecond + 1;

const FullTrackName kDateTrack{
    TrackNamespace(std::vector<std::string>{"moq-date"}),
    "date"};

// The extensions the publisher puts on each minute object.
Extensions testExtensions() {
  const uint8_t bytes[] = {0x01, 0x02, 0x03, 0x04, 0x05};
  return Extensions{
      std::vector<Extension>{
          {0xacedecade, 1977},
          {0xdeadbeef, folly::IOBuf::copyBuffer(bytes, sizeof(bytes))}},
      {}};
}

// Each call a consumer gets is written as one line, so that a whole delivery
// compares as one string and a mismatch prints as a line diff.
std::string beginSubgroupCall(uint64_t group) {
  return fmt::format("beginSubgroup {}", group);
}

std::string objectCall(
    uint64_t group,
    uint64_t object,
    const std::string& payload,
    bool withTestExtensions = false) {
  return fmt::format(
      "object {}.{} \"{}\"{}",
      group,
      object,
      payload,
      withTestExtensions ? " +test-extensions" : "");
}

// The minute object's payload is the publisher's local time, so only its
// presence and its extensions are compared.
std::string minuteObjectCall(uint64_t group) {
  return objectCall(group, 0, "<minute>", /*withTestExtensions=*/true);
}

std::string secondObjectCall(uint64_t group, uint64_t object) {
  return objectCall(group, object, std::to_string(object - 1));
}

std::string endOfGroupCall(uint64_t group, uint64_t object) {
  return fmt::format("endOfGroup {}.{}", group, object);
}

std::string endOfFetchCall() {
  return "endOfFetch";
}

std::string otherCall(const std::string& what, uint64_t group = 0) {
  return fmt::format("{} {}", what, group);
}

// The location an object call names, or none for any other call.
std::optional<AbsoluteLocation> objectLocation(std::string_view call) {
  constexpr std::string_view kPrefix = "object ";
  if (!call.starts_with(kPrefix)) {
    return std::nullopt;
  }
  call.remove_prefix(kPrefix.size());
  const char* end = call.data() + call.size();
  AbsoluteLocation location;
  auto group = std::from_chars(call.data(), end, location.group);
  if (group.ec != std::errc() || group.ptr == end || *group.ptr != '.') {
    return std::nullopt;
  }
  auto object = std::from_chars(group.ptr + 1, end, location.object);
  if (object.ec != std::errc()) {
    return std::nullopt;
  }
  return location;
}

std::string recordObject(
    uint64_t group,
    uint64_t object,
    const Payload& payload,
    const Extensions& extensions) {
  std::string text = payload ? payload->to<std::string>() : "";
  if (object == 0 && !text.empty()) {
    text = "<minute>";
  }
  std::string line =
      objectCall(group, object, text, extensions == testExtensions());
  if (!extensions.empty() && !(extensions == testExtensions())) {
    line += " +other-extensions";
  }
  return line;
}

std::string join(const std::vector<std::string>& lines) {
  std::string out;
  for (const auto& line : lines) {
    out += line;
    out += "\n";
  }
  return out;
}

using Calls = std::vector<std::string>;

folly::Expected<folly::Unit, MoQPublishError> ok() {
  return folly::unit;
}

std::shared_ptr<SubgroupConsumer> makeSubgroupConsumer(
    std::shared_ptr<Calls> calls,
    uint64_t group) {
  auto consumer = std::make_shared<NiceMock<MockSubgroupConsumer>>();
  ON_CALL(*consumer, object(_, _, _, _))
      .WillByDefault([calls, group](
                         uint64_t object,
                         Payload payload,
                         const Extensions& extensions,
                         bool) {
        calls->push_back(recordObject(group, object, payload, extensions));
        return ok();
      });
  ON_CALL(*consumer, endOfGroup(_)).WillByDefault([calls, group](uint64_t id) {
    calls->push_back(endOfGroupCall(group, id));
    return ok();
  });
  ON_CALL(*consumer, beginObject(_, _, _, _))
      .WillByDefault(
          [calls, group](uint64_t, uint64_t, Payload, const Extensions&) {
            calls->push_back(otherCall("beginObject", group));
            return ok();
          });
  ON_CALL(*consumer, objectPayload(_, _))
      .WillByDefault(
          [calls, group](
              Payload,
              bool) -> folly::Expected<ObjectPublishStatus, MoQPublishError> {
            calls->push_back(otherCall("objectPayload", group));
            return ObjectPublishStatus::DONE;
          });
  ON_CALL(*consumer, endOfTrackAndGroup(_))
      .WillByDefault([calls, group](uint64_t) {
        calls->push_back(otherCall("endOfTrackAndGroup", group));
        return ok();
      });
  ON_CALL(*consumer, endOfSubgroup()).WillByDefault([calls, group]() {
    calls->push_back(otherCall("endOfSubgroup", group));
    return ok();
  });
  ON_CALL(*consumer, checkpoint()).WillByDefault([calls, group]() {
    calls->push_back(otherCall("checkpoint", group));
  });
  ON_CALL(*consumer, reset(_))
      .WillByDefault([calls, group](ResetStreamErrorCode) {
        calls->push_back(otherCall("reset", group));
      });
  ON_CALL(*consumer, awaitReadyToConsume())
      .WillByDefault(
          [calls, group]()
              -> folly::Expected<folly::SemiFuture<uint64_t>, MoQPublishError> {
            calls->push_back(otherCall("awaitReadyToConsume", group));
            return folly::makeSemiFuture<uint64_t>(0);
          });
  return consumer;
}

// beginSubgroup hands out a new recording subgroup consumer on every call, so
// that an extra subgroup shows in the calls.
std::shared_ptr<TrackConsumer> makeTrackConsumer(std::shared_ptr<Calls> calls) {
  auto consumer = std::make_shared<NiceMock<MockTrackConsumer>>();
  ON_CALL(*consumer, setTrackAlias(_)).WillByDefault(Return(ok()));
  ON_CALL(*consumer, beginSubgroup(_, _, _, _))
      .WillByDefault(
          [calls](
              uint64_t group,
              uint64_t,
              Priority,
              TrackConsumer::BeginSubgroupOptions)
              -> folly::
                  Expected<std::shared_ptr<SubgroupConsumer>, MoQPublishError> {
                    calls->push_back(beginSubgroupCall(group));
                    return makeSubgroupConsumer(calls, group);
                  });
  ON_CALL(*consumer, beginFill(_))
      .WillByDefault(
          [calls](RequestID) -> folly::Expected<
                                 std::shared_ptr<FetchConsumer>,
                                 MoQPublishError> {
            calls->push_back(otherCall("beginFill"));
            return folly::makeUnexpected(MoQPublishError(
                MoQPublishError::API_ERROR, "no fill in tests"));
          });
  ON_CALL(*consumer, objectStream(_, _, _))
      .WillByDefault([calls](const ObjectHeader& header, Payload, bool) {
        calls->push_back(otherCall("objectStream", header.group));
        return ok();
      });
  ON_CALL(*consumer, datagram(_, _, _))
      .WillByDefault([calls](const ObjectHeader& header, Payload, bool) {
        calls->push_back(otherCall("datagram", header.group));
        return ok();
      });
  ON_CALL(*consumer, publishDone(_)).WillByDefault([calls](const PublishDone&) {
    calls->push_back(otherCall("publishDone"));
    return ok();
  });
  ON_CALL(*consumer, goaway(_)).WillByDefault([calls](const Goaway&) {
    calls->push_back(otherCall("goaway"));
  });
  return consumer;
}

std::shared_ptr<FetchConsumer> makeFetchConsumer(std::shared_ptr<Calls> calls) {
  auto consumer = std::make_shared<NiceMock<MockFetchConsumer>>();
  ON_CALL(*consumer, object(_, _, _, _, _, _, _))
      .WillByDefault([calls](
                         uint64_t group,
                         uint64_t,
                         uint64_t object,
                         Payload payload,
                         const Extensions& extensions,
                         bool,
                         bool) {
        calls->push_back(recordObject(group, object, payload, extensions));
        return ok();
      });
  ON_CALL(*consumer, endOfGroup(_, _, _, _))
      .WillByDefault([calls](uint64_t group, uint64_t, uint64_t object, bool) {
        calls->push_back(endOfGroupCall(group, object));
        return ok();
      });
  ON_CALL(*consumer, endOfFetch()).WillByDefault([calls]() {
    calls->push_back(endOfFetchCall());
    return ok();
  });
  ON_CALL(*consumer, reset(_)).WillByDefault([calls](ResetStreamErrorCode) {
    calls->push_back(otherCall("reset"));
  });
  ON_CALL(*consumer, beginObject(_, _, _, _, _, _))
      .WillByDefault([calls](
                         uint64_t group,
                         uint64_t,
                         uint64_t,
                         uint64_t,
                         Payload,
                         const Extensions&) {
        calls->push_back(otherCall("beginObject", group));
        return ok();
      });
  ON_CALL(*consumer, objectPayload(_, _))
      .WillByDefault(
          [calls](
              Payload,
              bool) -> folly::Expected<ObjectPublishStatus, MoQPublishError> {
            calls->push_back(otherCall("objectPayload"));
            return ObjectPublishStatus::DONE;
          });
  ON_CALL(*consumer, endOfTrackAndGroup(_, _, _))
      .WillByDefault([calls](uint64_t group, uint64_t, uint64_t) {
        calls->push_back(otherCall("endOfTrackAndGroup", group));
        return ok();
      });
  ON_CALL(*consumer, endOfUnknownRange(_, _, _))
      .WillByDefault([calls](uint64_t group, uint64_t, bool) {
        calls->push_back(otherCall("endOfUnknownRange", group));
        return ok();
      });
  ON_CALL(*consumer, checkpoint()).WillByDefault([calls]() {
    calls->push_back(otherCall("checkpoint"));
  });
  ON_CALL(*consumer, goaway(_)).WillByDefault([calls](const Goaway&) {
    calls->push_back(otherCall("goaway"));
  });
  ON_CALL(*consumer, awaitReadyToConsume())
      .WillByDefault(
          [calls]()
              -> folly::Expected<folly::SemiFuture<uint64_t>, MoQPublishError> {
            calls->push_back(otherCall("awaitReadyToConsume"));
            return folly::makeSemiFuture<uint64_t>(0);
          });
  return consumer;
}

// What a FETCH of a whole past group g delivers: the minute, the 60 seconds
// and the end of the group.
Calls wholeGroup(uint64_t group) {
  Calls calls{minuteObjectCall(group)};
  for (uint64_t object = 1; object <= 60; ++object) {
    calls.push_back(secondObjectCall(group, object));
  }
  calls.push_back(endOfGroupCall(group, 61));
  return calls;
}

void append(Calls& to, const Calls& from) {
  to.insert(to.end(), from.begin(), from.end());
}

folly::coro::movable_task<folly::Expected<PublishOk, PublishError>> publishOk(
    RequestID requestID) {
  co_return PublishOk{.requestID = requestID};
}

// An executor the test drives by hand, as MoQRelayTest's is. MoQExecutor is a
// member so that this class has a single folly::Executor base.
class TestMoQExecutor : public folly::DrivableExecutor,
                        public std::enable_shared_from_this<TestMoQExecutor> {
 public:
  void add(folly::Func func) override {
    moqExecutor_.add(std::move(func));
  }

  void drive() override {
    evb_.loopOnce();
  }

  // Runs queued work, without waiting for more, until done() holds or a
  // bounded number of passes has run.
  void driveUntil(const std::function<bool()>& done) {
    for (int pass = 0; pass < 100 && !done(); ++pass) {
      evb_.loopOnce(EVLOOP_NONBLOCK);
    }
  }

  // Shares ownership of this TestMoQExecutor, so that the EventBase stays
  // alive while the result is held.
  std::shared_ptr<MoQExecutor> moqExecutor() {
    return {shared_from_this(), &moqExecutor_};
  }

 private:
  folly::EventBase evb_;
  MoQFollyExecutorImpl moqExecutor_{&evb_};
};

class DatePublisherTest : public Test {
 protected:
  void SetUp() override {
    exec_ = std::make_shared<TestMoQExecutor>();
  }

  void setClock(uint64_t minute, uint64_t second, uint64_t millis = 0) {
    now_ = std::chrono::system_clock::time_point(
        std::chrono::seconds(minute * 60 + second) +
        std::chrono::milliseconds(millis));
  }

  // A STREAM_PER_GROUP publisher on the default namespace that reads the
  // test's clock, made at the clock's current time.
  void makePublisher() {
    publisher_ = std::make_shared<DatePublisher>(
        DatePublisher::Mode::STREAM_PER_GROUP, "moq-date", [this] {
          return now_;
        });
  }

  std::shared_ptr<MoQSession> makeSession() {
    auto session =
        std::make_shared<NiceMock<MockMoQSession>>(exec_->moqExecutor());
    ON_CALL(*session, getNegotiatedVersion())
        .WillByDefault(Return(kVersionDraftCurrent));
    return session;
  }

  // Runs func as the handling of a request from session.
  template <typename Func>
  auto withSessionContext(std::shared_ptr<MoQSession> session, Func&& func)
      -> decltype(func()) {
    folly::RequestContextScopeGuard guard;
    folly::RequestContext::get()->setContextData(
        sessionRequestToken(),
        std::make_unique<MoQSession::MoQSessionRequestData>(
            std::move(session)));
    return func();
  }

  static const folly::RequestToken& sessionRequestToken() {
    static folly::RequestToken token("moq_session");
    return token;
  }

  // One clock tick at minute:second.
  void tick(uint64_t minute, uint64_t second) {
    setClock(minute, second);
    folly::coro::blockingWait(publisher_->publishOnce(), exec_.get());
  }

  // A tick of the clock loop at minute:second.millis: tick() starts
  // publishOnce on the publisher's executor once a SUBSCRIBE has set it, and
  // the executor then runs what the tick started.
  void clockLoopTick(uint64_t minute, uint64_t second, uint64_t millis) {
    setClock(minute, second, millis);
    publisher_->tick();
    exec_->driveUntil([] { return false; });
  }

  // Sends a SUBSCRIBE with `filter` from session.
  Publisher::SubscribeResult subscribeWith(
      std::shared_ptr<MoQSession> session,
      std::shared_ptr<TrackConsumer> consumer,
      uint64_t requestID,
      LocationFilter filter) {
    SubscribeRequest req;
    req.requestID = RequestID(requestID);
    req.fullTrackName = kDateTrack;
    req.filter = std::move(filter);
    return withSessionContext(session, [&] {
      return folly::coro::blockingWait(
          publisher_->subscribe(std::move(req), std::move(consumer)),
          exec_.get());
    });
  }

  // Subscribes from the next object on.
  void subscribe(
      std::shared_ptr<MoQSession> session,
      std::shared_ptr<TrackConsumer> consumer,
      uint64_t requestID) {
    auto res = subscribeWith(
        std::move(session),
        std::move(consumer),
        requestID,
        LocationFilter::nextObject());
    ASSERT_TRUE(res.hasValue()) << res.error().reasonPhrase;
  }

  void removeSubscriber(std::shared_ptr<MoQSession> session) {
    withSessionContext(session, [&] {
      publisher_->removeSubscriber(
          session->sessionId(), std::nullopt, "subscriber left");
    });
  }

  // Sends a standalone FETCH {start}..{end}, as the wire carries it, then
  // drives the executor until the catch-up it starts has ended.
  Publisher::FetchResult fetch(
      AbsoluteLocation start,
      AbsoluteLocation end,
      std::shared_ptr<Calls> calls) {
    return runFetch(
        makeSession(),
        Fetch(RequestID(7), kDateTrack, start, end),
        std::move(calls));
  }

  // Sends draft 16's relative joining FETCH, joining start 0, for session's
  // SUBSCRIBE `subscribeID`, then drives the executor until the catch-up it
  // starts has ended.
  Publisher::FetchResult joiningFill(
      std::shared_ptr<MoQSession> session,
      uint64_t subscribeID,
      std::shared_ptr<Calls> calls) {
    Fetch fill(
        RequestID(subscribeID + 2),
        RequestID(subscribeID),
        /*joiningStart=*/0,
        FetchType::RELATIVE_JOINING);
    fill.fullTrackName = kDateTrack;
    return runFetch(std::move(session), std::move(fill), std::move(calls));
  }

  Publisher::FetchResult runFetch(
      std::shared_ptr<MoQSession> session,
      Fetch request,
      std::shared_ptr<Calls> calls) {
    auto consumer = makeFetchConsumer(calls);
    auto res = withSessionContext(session, [&] {
      return folly::coro::blockingWait(
          publisher_->fetch(std::move(request), std::move(consumer)),
          exec_.get());
    });
    exec_->driveUntil([&] {
      return !calls->empty() &&
          (calls->back() == endOfFetchCall() ||
           calls->back() == otherCall("reset"));
    });
    return res;
  }

  // A publisher whose Largest Object is {kGroup, kLargestObject}.
  void makeFetchPublisher() {
    setClock(kGroup, kGroupSecond);
    makePublisher();
  }

  std::shared_ptr<TestMoQExecutor> exec_;
  std::chrono::system_clock::time_point now_;
  std::shared_ptr<DatePublisher> publisher_;
};

// A late tick publishes the second that it missed, which ends the group.
TEST_F(DatePublisherTest, MinuteChangeAfterSecond58FinishesTheMinute) {
  setClock(kMinute, 56);
  makePublisher();
  auto calls = std::make_shared<Calls>();
  auto session = makeSession();
  subscribe(session, makeTrackConsumer(calls), 1);

  tick(kMinute, 57);
  tick(kMinute, 58);
  tick(kMinute + 1, 0);

  const Calls expected{
      beginSubgroupCall(kMinute),
      secondObjectCall(kMinute, 58),
      secondObjectCall(kMinute, 59),
      secondObjectCall(kMinute, 60),
      endOfGroupCall(kMinute, 61),
      beginSubgroupCall(kMinute + 1),
      minuteObjectCall(kMinute + 1),
      secondObjectCall(kMinute + 1, 1),
  };
  EXPECT_EQ(join(*calls), join(expected));
}

TEST_F(DatePublisherTest, Second59EndsTheGroupOnce) {
  setClock(kMinute, 57);
  makePublisher();
  auto calls = std::make_shared<Calls>();
  auto session = makeSession();
  subscribe(session, makeTrackConsumer(calls), 1);

  tick(kMinute, 58);
  tick(kMinute, 59);
  tick(kMinute + 1, 0);

  const Calls expected{
      beginSubgroupCall(kMinute),
      secondObjectCall(kMinute, 59),
      secondObjectCall(kMinute, 60),
      endOfGroupCall(kMinute, 61),
      beginSubgroupCall(kMinute + 1),
      minuteObjectCall(kMinute + 1),
      secondObjectCall(kMinute + 1, 1),
  };
  EXPECT_EQ(join(*calls), join(expected));
}

TEST_F(DatePublisherTest, SubscriberLeftMidMinuteThenMinuteChanges) {
  setClock(kMinute, 28);
  makePublisher();
  auto oldCalls = std::make_shared<Calls>();
  auto oldSession = makeSession();
  subscribe(oldSession, makeTrackConsumer(oldCalls), 1);
  tick(kMinute, 29);
  tick(kMinute, 30);
  removeSubscriber(oldSession);
  // It left with group kMinute open.
  const Calls expectedOld{
      beginSubgroupCall(kMinute),
      secondObjectCall(kMinute, 30),
      secondObjectCall(kMinute, 31),
      otherCall("reset", kMinute),
  };
  EXPECT_EQ(join(*oldCalls), join(expectedOld));

  tick(kMinute + 1, 0);
  // Subscribed after the minute's first tick, so that the group the old
  // subscriber left open ends with no subscriber at all.
  auto newCalls = std::make_shared<Calls>();
  auto newSession = makeSession();
  subscribe(newSession, makeTrackConsumer(newCalls), 2);
  tick(kMinute + 1, 1);

  // Nothing reached the old consumer after its removal.
  EXPECT_EQ(join(*oldCalls), join(expectedOld));
  const Calls expectedNew{
      beginSubgroupCall(kMinute + 1),
      secondObjectCall(kMinute + 1, 2),
  };
  EXPECT_EQ(join(*newCalls), join(expectedNew));
}

TEST_F(DatePublisherTest, WholeGroupFetchEndServesTheWholeGroup) {
  makeFetchPublisher();
  auto calls = std::make_shared<Calls>();

  auto res = fetch({kGroup - 2, 0}, {kGroup - 2, 0}, calls);

  ASSERT_TRUE(res.hasValue()) << res.error().reasonPhrase;
  EXPECT_EQ(
      res.value()->fetchOk().endLocation,
      (AbsoluteLocation{kGroup, kLargestObject}));
  Calls expected = wholeGroup(kGroup - 2);
  expected.push_back(endOfFetchCall());
  EXPECT_EQ(join(*calls), join(expected));
}

TEST_F(DatePublisherTest, FetchEndingAtAGroupStartServesThroughThatGroup) {
  makeFetchPublisher();
  auto calls = std::make_shared<Calls>();

  auto res = fetch({kGroup - 2, 0}, {kGroup - 1, 0}, calls);

  ASSERT_TRUE(res.hasValue()) << res.error().reasonPhrase;
  Calls expected = wholeGroup(kGroup - 2);
  append(expected, wholeGroup(kGroup - 1));
  expected.push_back(endOfFetchCall());
  EXPECT_EQ(join(*calls), join(expected));
}

TEST_F(DatePublisherTest, WholeGroupFetchOfTheCurrentGroupStopsAtLargest) {
  makeFetchPublisher();
  auto calls = std::make_shared<Calls>();

  auto res = fetch({kGroup, 0}, {kGroup, 0}, calls);

  ASSERT_TRUE(res.hasValue()) << res.error().reasonPhrase;
  EXPECT_EQ(
      res.value()->fetchOk().endLocation,
      (AbsoluteLocation{kGroup, kLargestObject}));
  Calls expected{minuteObjectCall(kGroup)};
  for (uint64_t object = 1; object <= kLargestObject; ++object) {
    expected.push_back(secondObjectCall(kGroup, object));
  }
  expected.push_back(endOfFetchCall());
  EXPECT_EQ(join(*calls), join(expected));
}

TEST_F(DatePublisherTest, FetchEndInsideAGroupExcludesTheEndObject) {
  makeFetchPublisher();
  auto calls = std::make_shared<Calls>();

  auto res = fetch({kGroup - 1, 0}, {kGroup - 1, 10}, calls);

  ASSERT_TRUE(res.hasValue()) << res.error().reasonPhrase;
  Calls expected{minuteObjectCall(kGroup - 1)};
  for (uint64_t object = 1; object <= 9; ++object) {
    expected.push_back(secondObjectCall(kGroup - 1, object));
  }
  expected.push_back(endOfFetchCall());
  EXPECT_EQ(join(*calls), join(expected));
}

TEST_F(
    DatePublisherTest,
    FetchFromInsideAGroupToItsEndServesTheRestOfThatGroup) {
  makeFetchPublisher();
  auto calls = std::make_shared<Calls>();

  auto res = fetch({kGroup - 1, 5}, {kGroup - 1, 0}, calls);

  ASSERT_TRUE(res.hasValue()) << res.error().reasonPhrase;
  Calls expected;
  for (uint64_t object = 5; object <= 60; ++object) {
    expected.push_back(secondObjectCall(kGroup - 1, object));
  }
  expected.push_back(endOfGroupCall(kGroup - 1, 61));
  expected.push_back(endOfFetchCall());
  EXPECT_EQ(join(*calls), join(expected));
}

TEST_F(DatePublisherTest, FetchOfTheMissingTailIsRefusedAsInTheFuture) {
  makeFetchPublisher();
  auto calls = std::make_shared<Calls>();

  auto res = fetch({kGroup, kLargestObject + 1}, {kGroup, 0}, calls);

  ASSERT_TRUE(res.hasError());
  EXPECT_EQ(res.error().errorCode, FetchErrorCode::INVALID_RANGE);
  EXPECT_EQ(res.error().reasonPhrase, "fetch starts in future");
  EXPECT_EQ(join(*calls), "");
}

TEST_F(DatePublisherTest, FetchEndingTwoGroupsBeforeItsStartIsRefused) {
  makeFetchPublisher();
  auto calls = std::make_shared<Calls>();

  auto res = fetch({kGroup - 1, 0}, {kGroup - 3, 0}, calls);

  ASSERT_TRUE(res.hasError());
  EXPECT_EQ(res.error().errorCode, FetchErrorCode::INVALID_RANGE);
  EXPECT_EQ(res.error().reasonPhrase, "No objects");
  EXPECT_EQ(join(*calls), "");
}

TEST_F(DatePublisherTest, FetchStartingPastTheEndOfAGroupServesTheNextGroup) {
  makeFetchPublisher();
  auto calls = std::make_shared<Calls>();

  auto res = fetch({kGroup - 2, 62}, {kGroup - 1, 0}, calls);

  ASSERT_TRUE(res.hasValue()) << res.error().reasonPhrase;
  Calls expected = wholeGroup(kGroup - 1);
  expected.push_back(endOfFetchCall());
  EXPECT_EQ(join(*calls), join(expected));
}

TEST_F(DatePublisherTest, ClockStepBackToAnEarlierMinutePublishesNothing) {
  setClock(kMinute + 1, 10);
  makePublisher();
  auto calls = std::make_shared<Calls>();
  auto session = makeSession();
  subscribe(session, makeTrackConsumer(calls), 1);

  tick(kMinute + 1, 11);
  tick(kMinute, 30);
  tick(kMinute + 1, 12);

  const Calls expected{
      beginSubgroupCall(kMinute + 1),
      secondObjectCall(kMinute + 1, 12),
      secondObjectCall(kMinute + 1, 13),
  };
  EXPECT_EQ(join(*calls), join(expected));
}

// The server makes its publisher before it connects to the relay.
TEST_F(DatePublisherTest, PublishToARelayStartsAfterTheCurrentTick) {
  setClock(kMinute, 5);
  makePublisher();
  auto calls = std::make_shared<Calls>();
  auto session =
      std::make_shared<NiceMock<MockMoQSession>>(exec_->moqExecutor());
  EXPECT_CALL(*session, publish(_, _))
      .WillOnce([calls](
                    const PublishRequest& req,
                    const std::shared_ptr<Publisher::SubscriptionHandle>&) {
        return Subscriber::PublishResult(
            Subscriber::PublishConsumerAndReplyTask{
                makeTrackConsumer(calls), publishOk(req.requestID)});
      });
  auto client = std::make_unique<MoQClient>(
      exec_->moqExecutor(), proxygen::URL("https://localhost/"));
  client->moqSession_ = session;
  MoQRelayClient relayClient(std::move(client));

  setClock(kMinute, 10);
  folly::coro::blockingWait(
      publisher_->callPublish(
          &relayClient, kDateTrack.trackNamespace, 0, exec_->moqExecutor()),
      exec_.get());
  tick(kMinute, 11);

  const Calls expected{
      beginSubgroupCall(kMinute),
      secondObjectCall(kMinute, 12),
  };
  EXPECT_EQ(join(*calls), join(expected));
}

// Ticks before the first SUBSCRIBE publish nothing, so the publisher's
// construction second is long gone when the first subscription starts.
TEST_F(
    DatePublisherTest,
    FirstSubscribeStartsAfterTheSecondCurrentAtTheSubscribe) {
  setClock(kMinute, 54, 985);
  makePublisher();
  clockLoopTick(kMinute, 54, 989);
  clockLoopTick(kMinute, 56, 0);
  auto calls = std::make_shared<Calls>();
  auto fillCalls = std::make_shared<Calls>();
  auto session = makeSession();

  setClock(kMinute, 56, 82);
  auto res = subscribeWith(
      session, makeTrackConsumer(calls), 1, LocationFilter::nextObject());
  auto fill = joiningFill(session, 1, fillCalls);
  ASSERT_TRUE(res.hasValue()) << res.error().reasonPhrase;
  ASSERT_TRUE(fill.hasValue()) << fill.error().reasonPhrase;

  EXPECT_EQ(
      res.value()->subscribeOk().largest,
      std::make_optional(AbsoluteLocation{kMinute, 57}));
  Calls expectedFill{minuteObjectCall(kMinute)};
  for (uint64_t object = 1; object <= 57; ++object) {
    expectedFill.push_back(secondObjectCall(kMinute, object));
  }
  expectedFill.push_back(endOfFetchCall());
  EXPECT_EQ(join(*fillCalls), join(expectedFill));

  clockLoopTick(kMinute, 57, 11);

  const Calls expected{
      beginSubgroupCall(kMinute),
      secondObjectCall(kMinute, 58),
  };
  EXPECT_EQ(join(*calls), join(expected));
}

TEST_F(DatePublisherTest, ATickInTheSubscribesSecondSendsNothingTwice) {
  setClock(kMinute, 54, 985);
  makePublisher();
  clockLoopTick(kMinute, 54, 989);
  clockLoopTick(kMinute, 56, 0);
  auto calls = std::make_shared<Calls>();

  // A start at the location the first SUBSCRIBE makes Largest, which the
  // forwarder keeps, so that an object at Largest would reach the consumer.
  setClock(kMinute, 56, 82);
  auto res = subscribeWith(
      makeSession(),
      makeTrackConsumer(calls),
      1,
      LocationFilter::absoluteStart({kMinute, 57}));
  ASSERT_TRUE(res.hasValue()) << res.error().reasonPhrase;
  ASSERT_TRUE(res.value()->subscribeOk().largest.has_value());
  const auto largest = *res.value()->subscribeOk().largest;

  clockLoopTick(kMinute, 56, 900);
  clockLoopTick(kMinute, 57, 11);

  for (const auto& call : *calls) {
    const auto location = objectLocation(call);
    if (location) {
      EXPECT_GT(*location, largest) << join(*calls);
    }
  }
  EXPECT_THAT(*calls, Contains(secondObjectCall(kMinute, 58)));
}

// The first subscription in second 59 starts at the next group, which the
// minute change after it opens with no end for the group it never had.
TEST_F(
    DatePublisherTest,
    FirstSubscribeInSecond59ThenMinuteChangeOpensOnlyTheNextGroup) {
  setClock(kMinute, 58, 985);
  makePublisher();
  clockLoopTick(kMinute, 58, 989);
  clockLoopTick(kMinute, 59, 0);
  auto calls = std::make_shared<Calls>();

  setClock(kMinute, 59, 82);
  auto res = subscribeWith(
      makeSession(), makeTrackConsumer(calls), 1, LocationFilter::nextObject());
  ASSERT_TRUE(res.hasValue()) << res.error().reasonPhrase;

  clockLoopTick(kMinute + 1, 0, 11);

  const Calls expected{
      beginSubgroupCall(kMinute + 1),
      minuteObjectCall(kMinute + 1),
      secondObjectCall(kMinute + 1, 1),
  };
  EXPECT_EQ(join(*calls), join(expected));
}

// Ticks before the first SUBSCRIBE publish nothing, but the minutes they pass
// are still in the past for its range.
TEST_F(DatePublisherTest, FirstSubscribeWithARangeTheClockHasPassedIsRefused) {
  setClock(kMinute, 20);
  makePublisher();
  clockLoopTick(kMinute + 5, 10, 0);
  auto calls = std::make_shared<Calls>();

  auto past = subscribeWith(
      makeSession(),
      makeTrackConsumer(calls),
      1,
      LocationFilter::range({kMinute + 1, 0}, kMinute + 2));
  auto current = subscribeWith(
      makeSession(),
      makeTrackConsumer(calls),
      2,
      LocationFilter::range({kMinute + 1, 0}, kMinute + 5));

  ASSERT_TRUE(past.hasError());
  EXPECT_EQ(past.error().errorCode, SubscribeErrorCode::INVALID_RANGE);
  EXPECT_EQ(past.error().reasonPhrase, "Range in the past, use FETCH");
  ASSERT_TRUE(current.hasValue()) << current.error().reasonPhrase;
  EXPECT_EQ(
      current.value()->subscribeOk().largest,
      std::make_optional(AbsoluteLocation{kMinute + 5, 11}));
}

// A clock that moves on 1 ms at each reading crosses into the next minute
// during this SUBSCRIBE.
TEST_F(DatePublisherTest, FirstSubscribeStartsAtTheReadingItsRangeCheckUsed) {
  publisher_ = std::make_shared<DatePublisher>(
      DatePublisher::Mode::STREAM_PER_GROUP, "moq-date", [this] {
        const auto reading = now_;
        now_ += std::chrono::milliseconds(1);
        return reading;
      });
  setClock(kMinute, 59, 999);
  auto calls = std::make_shared<Calls>();

  auto res = subscribeWith(
      makeSession(),
      makeTrackConsumer(calls),
      1,
      LocationFilter::range({kMinute, 0}, kMinute));

  ASSERT_TRUE(res.hasValue()) << res.error().reasonPhrase;
  EXPECT_EQ(
      res.value()->subscribeOk().largest,
      std::make_optional(AbsoluteLocation{kMinute, 60}));
}

TEST_F(DatePublisherTest, FetchBeforeAnySubscribeServesWhatTheClockHasPassed) {
  setClock(kMinute, 20);
  makePublisher();
  clockLoopTick(kMinute + 5, 10, 0);
  auto calls = std::make_shared<Calls>();

  auto res = fetch({kMinute + 4, 0}, {kMinute + 4, 0}, calls);

  ASSERT_TRUE(res.hasValue()) << res.error().reasonPhrase;
  EXPECT_EQ(
      res.value()->fetchOk().endLocation, (AbsoluteLocation{kMinute + 5, 11}));
  Calls expected = wholeGroup(kMinute + 4);
  expected.push_back(endOfFetchCall());
  EXPECT_EQ(join(*calls), join(expected));
}

TEST_F(
    DatePublisherTest,
    TrackStatusBeforeAnySubscribeReportsTheCurrentSecond) {
  setClock(kMinute, 20);
  makePublisher();
  clockLoopTick(kMinute + 5, 10, 0);
  TrackStatus req;
  req.requestID = RequestID(1);
  req.fullTrackName = kDateTrack;

  auto res = folly::coro::blockingWait(
      publisher_->trackStatus(std::move(req)), exec_.get());

  ASSERT_TRUE(res.hasValue()) << res.error().reasonPhrase;
  EXPECT_EQ(
      res.value().largest,
      std::make_optional(AbsoluteLocation{kMinute + 5, 11}));
}

} // namespace
