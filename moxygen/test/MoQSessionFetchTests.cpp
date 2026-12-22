/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "moxygen/FillFetch.h"
#include "moxygen/test/MoQSessionTestCommon.h"

#include "moxygen/MoQTrackProperties.h"
#include "moxygen/mlog/MLogger.h"

using namespace moxygen;
using namespace moxygen::test;
using testing::_;

namespace {
// Records the priority of each received FETCH object.
class FetchPriorityLogger : public MLogger {
 public:
  using MLogger::MLogger;
  void outputLogs() override {}
  void onFetchObject(Direction dir, DataStream, const ObjectHeader& header)
      override {
    if (dir == Direction::Received) {
      priorities.push_back(header.priority);
    }
  }
  std::vector<std::optional<uint8_t>> priorities;
};
} // namespace

CO_TEST_P_X(Draft22Test, FetchOmitsUnrequestedTrackProperties) {
  co_await setupMoQSession();
  expectFetch([](Fetch fetch, auto) -> TaskFetchResult {
    EXPECT_FALSE(fetch.includeProperties);
    auto ok = makeFetchOkResult(fetch, AbsoluteLocation{0, 1})->fetchOk();
    ok.extensions.insertMutableExtension(
        Extension{kPublisherPriorityExtensionType, 100});
    co_return std::make_shared<MockFetchHandle>(std::move(ok));
  });
  expectFetchSuccess();

  auto request = getFetch({0, 0}, {0, 1});
  request.includeProperties = false;
  auto result = co_await clientSession_->fetch(request, fetchCallback_);
  EXPECT_TRUE(result.hasValue());
  if (result.hasError()) {
    clientSession_->close(SessionCloseErrorCode::NO_ERROR);
    co_return;
  }
  EXPECT_TRUE(result.value()->fetchOk().extensions.empty());

  EXPECT_CALL(*fetchCallback_, reset(_));
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// === FETCH tests ===

CO_TEST_P_X(Draft18Test, FetchSerializationErrorDoesNotSendRequest) {
  co_await setupMoQSession();

  auto fetch = getFetch({0, 0}, {0, 1});
  fetch.params.setMajorVersion(22);
  // INCLUDE_PROPERTIES = 2 is not encodable at any draft, so the write fails.
  auto insertResult = fetch.params.insertParam(Parameter(
      folly::to_underlying(TrackRequestParamKey::INCLUDE_PROPERTIES),
      uint64_t(2)));
  EXPECT_TRUE(insertResult.hasValue());
  if (insertResult.hasError()) {
    clientSession_->close(SessionCloseErrorCode::NO_ERROR);
    co_return;
  }

  EXPECT_CALL(
      *clientSubscriberStatsCallback_,
      onFetchError(FetchErrorCode::INTERNAL_ERROR));
  EXPECT_CALL(*clientSubscriberStatsCallback_, recordFetchLatency(_));
  auto result = co_await clientSession_->fetch(fetch, fetchCallback_);
  EXPECT_TRUE(result.hasError());
  if (result.hasError()) {
    EXPECT_EQ(result.error().errorCode, FetchErrorCode::INTERNAL_ERROR);
    EXPECT_EQ(result.error().reasonPhrase, "local write failed");
  }

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(MoQSessionTest, Fetch) {
  co_await setupMoQSession();
  EXPECT_CALL(*serverPublisherStatsCallback_, onFetchBegin()).Times(1);
  EXPECT_CALL(*serverPublisherStatsCallback_, onFetchEnd()).Times(1);
  EXPECT_CALL(*clientSubscriberStatsCallback_, onFetchBegin()).Times(1);
  EXPECT_CALL(*clientSubscriberStatsCallback_, onFetchEnd()).Times(1);
  // Usage
  expectFetch([](Fetch fetch, auto fetchPub) -> TaskFetchResult {
    auto standalone = std::get_if<StandaloneFetch>(&fetch.args);
    EXPECT_NE(standalone, nullptr);
    EXPECT_EQ(fetch.fullTrackName, kTestTrackName);
    fetchPub->object(
        standalone->start.group,
        /*subgroupID=*/0,
        standalone->start.object,
        moxygen::test::makeBuf(100),
        noExtensions(),
        /*finFetch=*/true);
    co_return makeFetchOkResult(fetch, AbsoluteLocation{100, 100});
  });

  folly::coro::Baton baton;
  EXPECT_CALL(
      *fetchCallback_, object(0, 0, 0, HasChainDataLengthOf(100), _, true, _))
      .WillOnce([&] {
        baton.post();
        return folly::unit;
      });
  expectFetchSuccess();
  EXPECT_CALL(*clientSubscriberStatsCallback_, recordFetchLatency(_));
  auto res =
      co_await clientSession_->fetch(getFetch({0, 0}, {0, 1}), fetchCallback_);
  EXPECT_FALSE(res.hasError());
  co_await baton;
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// A FETCH object carries the priority it was published with, and the
// subscriber's FetchConsumer receives it. An object published without one goes
// at the publisher's priority, the default for a standalone FETCH.
CO_TEST_P_X(MoQSessionTest, FetchObjectsCarryTheirOwnPriority) {
  co_await setupMoQSession();
  std::shared_ptr<FetchConsumer> fetchPub;
  expectFetch([&fetchPub](Fetch fetch, auto pub) -> TaskFetchResult {
    fetchPub = pub;
    pub->object(
        0, 0, 0, makeBuf(10), noExtensions(), false, false, /*priority=*/5);
    pub->object(
        0, 0, 1, makeBuf(10), noExtensions(), false, false, /*priority=*/5);
    pub->object(0, 0, 2, makeBuf(10));
    pub->beginObject(0, 0, 3, 10, makeBuf(5), noExtensions(), /*priority=*/9);
    co_return makeFetchOkResult(fetch, AbsoluteLocation{100, 100});
  });
  EXPECT_CALL(*fetchCallback_, object(0, 0, _, _, _, false, _))
      .Times(3)
      .WillRepeatedly(testing::Return(folly::unit));
  folly::coro::Baton begun;
  EXPECT_CALL(*fetchCallback_, beginObject(0, 0, 3, 10, _, _)).WillOnce([&] {
    begun.post();
    return folly::unit;
  });
  expectFetchSuccess();
  auto res =
      co_await clientSession_->fetch(getFetch({0, 0}, {0, 4}), fetchCallback_);
  EXPECT_FALSE(res.hasError());
  co_await begun;
  folly::coro::Baton done;
  EXPECT_CALL(*fetchCallback_, objectPayload(_, false))
      .WillOnce(testing::Return(ObjectPublishStatus::DONE));
  EXPECT_CALL(*fetchCallback_, endOfFetch()).WillOnce([&] {
    done.post();
    return folly::unit;
  });
  fetchPub->objectPayload(makeBuf(5), /*finSubgroup=*/true);
  co_await done;
  EXPECT_EQ(
      fetchCallback_->priorities,
      (std::vector<std::optional<uint8_t>>{5, 5, kDefaultPriority, 9}));
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// endOfGroup on a FETCH stream serializes nothing. If it did, the
// subscriber would read those bytes as the next object and desync.
CO_TEST_P_X(MoQSessionTest, FetchEndOfGroupBetweenObjects) {
  co_await setupMoQSession();
  std::shared_ptr<FetchConsumer> publisher;
  expectFetch([&publisher](Fetch fetch, auto fetchPub) -> TaskFetchResult {
    publisher = fetchPub;
    EXPECT_TRUE(
        fetchPub->object(0, 0, 0, moxygen::test::makeBuf(100), noExtensions())
            .hasValue());
    EXPECT_TRUE(fetchPub->endOfGroup(0, 0, 1, /*finFetch=*/false).hasValue());
    EXPECT_TRUE(fetchPub
                    ->object(
                        1,
                        0,
                        0,
                        moxygen::test::makeBuf(100),
                        noExtensions(),
                        /*finFetch=*/true)
                    .hasValue());
    co_return makeFetchOkResult(fetch, AbsoluteLocation{1, 1});
  });

  folly::coro::Baton baton;
  {
    testing::InSequence seq;
    EXPECT_CALL(
        *fetchCallback_,
        object(0, 0, 0, HasChainDataLengthOf(100), _, false, _))
        .WillOnce(testing::Return(folly::unit));
    EXPECT_CALL(
        *fetchCallback_, object(1, 0, 0, HasChainDataLengthOf(100), _, true, _))
        .WillOnce([&] {
          baton.post();
          return folly::unit;
        });
  }
  expectFetchSuccess();
  EXPECT_CALL(*clientSubscriberStatsCallback_, recordFetchLatency(_));
  auto res =
      co_await clientSession_->fetch(getFetch({0, 0}, {1, 1}), fetchCallback_);
  EXPECT_FALSE(res.hasError());
  co_await baton;
  // One stream carries both groups. The end of group is not written, so
  // neither side counts it.
  for (const auto& stats :
       {trackStatsOf(*publisher), trackStatsOf(*res.value())}) {
    EXPECT_NE(stats, nullptr);
    if (!stats) {
      continue;
    }
    EXPECT_EQ(stats->objects, 2);
    EXPECT_EQ(stats->bytes, 200);
    EXPECT_EQ(stats->groups, 2);
    EXPECT_EQ(stats->statusObjects, 0);
  }
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(MoQSessionTest, FetchNewestFirstResponseObjects) {
  if (getDraftMajorVersion(getServerSelectedVersion()) < 18) {
    co_return;
  }

  co_await setupMoQSession();
  expectFetch([](Fetch fetch, auto fetchPub) -> TaskFetchResult {
    EXPECT_EQ(fetch.groupOrder, GroupOrder::NewestFirst);
    auto standalone = std::get_if<StandaloneFetch>(&fetch.args);
    EXPECT_NE(standalone, nullptr);
    EXPECT_EQ(fetch.fullTrackName, kTestTrackName);
    auto first = fetchPub->object(
        /*groupID=*/10,
        /*subgroupID=*/0,
        /*objectID=*/5,
        moxygen::test::makeBuf(100),
        noExtensions());
    EXPECT_TRUE(first.hasValue());
    auto second = fetchPub->object(
        /*groupID=*/7,
        /*subgroupID=*/0,
        /*objectID=*/1,
        moxygen::test::makeBuf(100),
        noExtensions(),
        /*finFetch=*/true);
    EXPECT_TRUE(second.hasValue());
    co_return std::make_shared<MockFetchHandle>(FetchOk{
        fetch.requestID,
        GroupOrder::NewestFirst,
        /*endOfTrack=*/false,
        AbsoluteLocation{7, 1}});
  });

  folly::coro::Baton baton;
  {
    testing::InSequence seq;
    EXPECT_CALL(
        *fetchCallback_,
        object(10, 0, 5, HasChainDataLengthOf(100), _, false, _))
        .WillOnce(testing::Return(folly::unit));
    EXPECT_CALL(
        *fetchCallback_, object(7, 0, 1, HasChainDataLengthOf(100), _, true, _))
        .WillOnce([&] {
          baton.post();
          return folly::unit;
        });
  }
  expectFetchSuccess();
  auto fetch = getFetch({7, 1}, {10, 5});
  fetch.groupOrder = GroupOrder::NewestFirst;
  auto res = co_await clientSession_->fetch(fetch, fetchCallback_);
  EXPECT_FALSE(res.hasError());
  co_await baton;
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(MoQSessionTest, RelativeJoiningFetch) {
  co_await setupMoQSession();
  expectSubscribe([this](auto sub, auto pub) -> TaskSubscribeResult {
    serveFill(sub.requestID, sub.fill, pub, AbsoluteLocation{0, 0});
    pub->datagram(
        ObjectHeader(0, 0, 1, 0, 11), folly::IOBuf::copyBuffer("hello world"));
    pub->publishDone(getTrackEndedPublishDone(sub.requestID));
    co_return makeSubscribeOkResult(sub, AbsoluteLocation{0, 0});
  });
  auto fillFetch = useFillFetch(GetParam().serverVersion);
  auto serveJoin = [fillFetch](Fetch fetch, auto fetchPub) -> TaskFetchResult {
    // Draft 22 serves the join as a fill with a resolved standalone range.
    if (fillFetch) {
      auto standalone = std::get_if<StandaloneFetch>(&fetch.args);
      EXPECT_NE(standalone, nullptr);
      if (standalone) {
        EXPECT_EQ(standalone->start, (AbsoluteLocation{0, 0}));
      }
    } else {
      EXPECT_NE(std::get_if<JoiningFetch>(&fetch.args), nullptr);
    }
    EXPECT_EQ(fetch.fullTrackName, FullTrackName(kTestTrackName));
    fetchPub->object(
        /*groupID=*/0,
        /*subgroupID=*/0,
        /*objectID=*/0,
        moxygen::test::makeBuf(100),
        noExtensions(),
        /*finFetch=*/true);
    co_return makeFetchOkResult(fetch, AbsoluteLocation{100, 100});
  };
  if (fillFetch) {
    expectFillFetch(serveJoin);
  } else {
    expectFetch(serveJoin);
  }
  EXPECT_CALL(*subscribeCallback_, datagram(_, _, _))
      .WillOnce([&](const auto& header, auto, bool) {
        EXPECT_EQ(header.length, 11);
        return folly::unit;
      });
  expectPublishDone();
  folly::coro::Baton fetchBaton;
  EXPECT_CALL(
      *fetchCallback_, object(0, 0, 0, HasChainDataLengthOf(100), _, true, _))
      .WillOnce([&] {
        fetchBaton.post();
        return folly::unit;
      });
  EXPECT_CALL(*clientSubscriberStatsCallback_, onSubscriptionStreamOpened())
      .Times(0);
  EXPECT_CALL(*clientSubscriberStatsCallback_, onSubscriptionStreamClosed())
      .Times(0);
  expectBeginFill();
  auto res = co_await clientSession_->subscribe(
      subscribeWithFill(
          kTestTrackName, /*joiningStart=*/1, /*fillPriority=*/129),
      subscribeCallback_);
  EXPECT_FALSE(res.hasError());
  co_await publishDone_;
  co_await fetchBaton;
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
CO_TEST_P_X(MoQSessionTest, BadRelativeJoiningFetch) {
  co_await setupMoQSession();
  auto res = co_await clientSession_->fetch(
      Fetch(
          RequestID(0),
          RequestID(17),
          1,
          FetchType::RELATIVE_JOINING,
          128,
          GroupOrder::OldestFirst),
      fetchCallback_);
  EXPECT_TRUE(res.hasError());
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
CO_TEST_P_X(MoQSessionTest, AbsoluteJoiningFetch) {
  co_await setupMoQSession();
  expectSubscribe([](auto sub, auto pub) -> TaskSubscribeResult {
    for (uint32_t group = 6; group < 10; group++) {
      pub->datagram(
          ObjectHeader(group, 0, 0, 0, 11),
          folly::IOBuf::copyBuffer("hello world"));
    }
    pub->publishDone(getTrackEndedPublishDone(sub.requestID));
    co_return makeSubscribeOkResult(sub, AbsoluteLocation{0, 0});
  });
  // The join starts after Largest Object, so nothing is backfilled. Only drafts
  // below 22 still answer the Joining FETCH.
  auto fillFetch = useFillFetch(GetParam().serverVersion);
  if (!fillFetch) {
    expectFetch([](Fetch fetch, auto fetchPub) -> TaskFetchResult {
      EXPECT_NE(std::get_if<JoiningFetch>(&fetch.args), nullptr);
      EXPECT_EQ(fetch.fullTrackName, FullTrackName(kTestTrackName));
      for (uint32_t group = 2; group < 6; group++) {
        auto objectPubResult = fetchPub->object(
            /*groupID=*/group,
            /*subgroupID=*/0,
            /*objectID=*/0,
            moxygen::test::makeBuf(100),
            noExtensions(),
            /*finFetch=*/(group == 5));
        EXPECT_TRUE(objectPubResult.hasValue());
      }
      co_return makeFetchOkResult(fetch, AbsoluteLocation{100, 100});
    });
  }
  EXPECT_CALL(*subscribeCallback_, datagram(_, _, _))
      .WillRepeatedly([&](const auto& header, auto, bool) {
        EXPECT_EQ(header.length, 11);
        return folly::unit;
      });
  expectPublishDone();
  folly::coro::Baton fetchBaton;
  for (uint32_t group = 2; group < 6; group++) {
    EXPECT_CALL(
        *fetchCallback_,
        object(group, 0, 0, HasChainDataLengthOf(100), _, _, _))
        .WillRepeatedly([&] {
          fetchBaton.post();
          return folly::unit;
        });
  }
  EXPECT_CALL(*clientSubscriberStatsCallback_, onSubscriptionStreamOpened())
      .Times(0);
  EXPECT_CALL(*clientSubscriberStatsCallback_, onSubscriptionStreamClosed())
      .Times(0);
  expectBeginFill();
  if (fillFetch) {
    // An empty fill gets only the reset at subscription end.
    EXPECT_CALL(*fetchCallback_, reset(ResetStreamErrorCode::CANCELLED));
  }
  auto sub = subscribeWithFill(kTestTrackName, 0, /*fillPriority=*/129);
  sub.fill->locationFilter = LocationFilter::absoluteStart({2, 0});
  auto res = co_await clientSession_->subscribe(sub, subscribeCallback_);
  EXPECT_FALSE(res.hasError());
  co_await publishDone_;
  if (!fillFetch) {
    co_await fetchBaton;
  }
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
CO_TEST_P_X(MoQSessionTest, BadAbsoluteJoiningFetch) {
  co_await setupMoQSession();
  auto res = co_await clientSession_->fetch(
      Fetch(
          RequestID(0),
          RequestID(17),
          1,
          FetchType::ABSOLUTE_JOINING,
          128,
          GroupOrder::OldestFirst),
      fetchCallback_);
  EXPECT_TRUE(res.hasError());
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// The Joining FETCH that carries a fill names the SUBSCRIBE's request ID.
CO_TEST_P_X(MoQSessionTest, FillJoiningFetchNamesSubscribeRequestID) {
  if (useFillFetch(getServerSelectedVersion())) {
    // Draft 22 does not send a Joining FETCH for a fill.
    co_return;
  }
  co_await setupMoQSession();
  // Both are captured rather than compared in the handlers: the handlers race
  // under collectAll, and RequestID{} is 0, which is a real ID.
  std::optional<RequestID> subscribeRequestID;
  std::optional<RequestID> joiningRequestID;
  expectSubscribe(
      [&subscribeRequestID](auto sub, auto pub) -> TaskSubscribeResult {
        subscribeRequestID = sub.requestID;
        pub->datagram(
            ObjectHeader(0, 0, 1, 0, 11),
            folly::IOBuf::copyBuffer("hello world"));
        pub->publishDone(getTrackEndedPublishDone(sub.requestID));
        co_return makeSubscribeOkResult(sub, AbsoluteLocation{0, 0});
      });
  expectFetch(
      [&joiningRequestID](Fetch fetch, auto fetchPub) -> TaskFetchResult {
        auto joining = std::get_if<JoiningFetch>(&fetch.args);
        EXPECT_NE(joining, nullptr);
        if (joining) {
          joiningRequestID = joining->joiningRequestID;
        }
        EXPECT_EQ(fetch.fullTrackName, FullTrackName(kTestTrackName));
        auto objectPubResult = fetchPub->object(
            /*groupID=*/0,
            /*subgroupID=*/0,
            /*objectID=*/0,
            moxygen::test::makeBuf(100),
            noExtensions(),
            /*finFetch=*/true);
        EXPECT_TRUE(objectPubResult.hasValue());
        co_return makeFetchOkResult(fetch, AbsoluteLocation{100, 100});
      });
  EXPECT_CALL(*subscribeCallback_, datagram(_, _, _))
      .WillOnce([&](const auto& header, auto, bool) {
        EXPECT_EQ(header.length, 11);
        return folly::unit;
      });
  expectPublishDone();
  folly::coro::Baton fetchBaton;
  EXPECT_CALL(
      *fetchCallback_, object(0, 0, 0, HasChainDataLengthOf(100), _, true, _))
      .WillOnce([&] {
        fetchBaton.post();
        return folly::unit;
      });
  EXPECT_CALL(*clientSubscriberStatsCallback_, onSubscriptionStreamOpened())
      .Times(0);
  EXPECT_CALL(*clientSubscriberStatsCallback_, onSubscriptionStreamClosed())
      .Times(0);
  expectBeginFill();
  auto res = co_await clientSession_->subscribe(
      subscribeWithFill(
          kTestTrackName, /*joiningStart=*/1, /*fillPriority=*/129),
      subscribeCallback_);
  EXPECT_FALSE(res.hasError());
  co_await publishDone_;
  co_await fetchBaton;
  // Both handlers have run by now. Requiring subscribeRequestID to be engaged
  // keeps the comparison below from passing on two nullopts.
  EXPECT_TRUE(subscribeRequestID.has_value());
  EXPECT_EQ(joiningRequestID, subscribeRequestID);
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// Below draft 22, a fill for an absolute range goes out as a standalone FETCH
// for exactly that range.
CO_TEST_P_X(MoQSessionTest, FillAbsoluteRangeIsAStandaloneFetch) {
  if (useFillFetch(getServerSelectedVersion())) {
    // Draft 22 serves the fill on its own stream.
    co_return;
  }
  co_await setupMoQSession();
  expectSubscribe([](auto sub, auto) -> TaskSubscribeResult {
    co_return makeSubscribeOkResult(sub, AbsoluteLocation{3, 0});
  });
  std::optional<StandaloneFetch> range;
  expectFetch([&range](Fetch fetch, auto fetchPub) -> TaskFetchResult {
    if (auto standalone = std::get_if<StandaloneFetch>(&fetch.args)) {
      range = *standalone;
    }
    fetchPub->object(
        /*groupID=*/1,
        /*subgroupID=*/0,
        /*objectID=*/1,
        moxygen::test::makeBuf(10),
        noExtensions(),
        /*finFetch=*/true);
    co_return makeFetchOkResult(fetch, AbsoluteLocation{3, 0});
  });
  folly::coro::Baton fetchDone;
  EXPECT_CALL(*fetchCallback_, object(1, 0, 1, _, _, true, _)).WillOnce([&] {
    fetchDone.post();
    return folly::unit;
  });
  EXPECT_CALL(*fetchCallback_, reset(_)).WillRepeatedly(testing::Return());
  EXPECT_CALL(*subscribeCallback_, publishDone(_))
      .WillRepeatedly(testing::Return(folly::unit));
  expectBeginFill();

  auto sub = getSubscribe(kTestTrackName);
  sub.fill = FillParameters{
      LocationFilter::range({1, 1}, AbsoluteLocation{2, 1}), {}, {}, {}};
  auto res = co_await clientSession_->subscribe(sub, subscribeCallback_);
  CO_ASSERT_TRUE(!res.hasError());
  co_await fetchDone;
  CO_ASSERT_TRUE(range.has_value());
  EXPECT_EQ(range->start, (AbsoluteLocation{1, 1}));
  EXPECT_EQ(range->end, (AbsoluteLocation{2, 2}));
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(MoQSessionTest, FetchCleanupFromStreamFin) {
  co_await setupMoQSession();
  int publisherActive = 0;
  int subscriberActive = 0;
  folly::coro::Baton publisherEnded;
  folly::coro::Baton subscriberEnded;
  testing::Sequence publisherSequence;
  testing::Sequence subscriberSequence;
  EXPECT_CALL(*serverPublisherStatsCallback_, onFetchBegin())
      .InSequence(publisherSequence)
      .WillOnce([&] { ++publisherActive; });
  EXPECT_CALL(*serverPublisherStatsCallback_, onFetchEnd())
      .InSequence(publisherSequence)
      .WillOnce([&] {
        --publisherActive;
        publisherEnded.post();
      });
  EXPECT_CALL(*clientSubscriberStatsCallback_, onFetchBegin())
      .InSequence(subscriberSequence)
      .WillOnce([&] { ++subscriberActive; });
  EXPECT_CALL(*clientSubscriberStatsCallback_, onFetchEnd())
      .InSequence(subscriberSequence)
      .WillOnce([&] {
        --subscriberActive;
        subscriberEnded.post();
      });

  std::shared_ptr<FetchConsumer> fetchPub;
  expectFetch([&fetchPub](Fetch fetch, auto inFetchPub) -> TaskFetchResult {
    EXPECT_EQ(fetch.fullTrackName, kTestTrackName);
    fetchPub = std::move(inFetchPub);
    co_return makeFetchOkResult(fetch, AbsoluteLocation{100, 100});
  });

  expectFetchSuccess();
  auto res =
      co_await clientSession_->fetch(getFetch({0, 0}, {0, 1}), fetchCallback_);
  EXPECT_FALSE(res.hasError());
  if (res.hasError()) {
    clientSession_->close(SessionCloseErrorCode::NO_ERROR);
    co_return;
  }
  EXPECT_EQ(publisherActive, 1);
  EXPECT_EQ(subscriberActive, 1);
  // publish here now we know FETCH_OK has been received at client
  XCHECK(fetchPub);
  fetchPub->object(
      /*groupID=*/0,
      /*subgroupID=*/0,
      /*objectID=*/0,
      moxygen::test::makeBuf(100),
      noExtensions(),
      /*finFetch=*/true);
  folly::coro::Baton baton;
  EXPECT_CALL(
      *fetchCallback_, object(0, 0, 0, HasChainDataLengthOf(100), _, true, _))
      .WillOnce([&] {
        baton.post();
        return folly::unit;
      });
  co_await baton;
  co_await publisherEnded;
  co_await subscriberEnded;
  EXPECT_EQ(publisherActive, 0);
  EXPECT_EQ(subscriberActive, 0);
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
CO_TEST_P_X(MoQSessionTest, FetchError) {
  co_await setupMoQSession();
  EXPECT_CALL(
      *serverPublisherStatsCallback_,
      onFetchError(FetchErrorCode::INVALID_RANGE));
  EXPECT_CALL(
      *clientSubscriberStatsCallback_,
      onFetchError(FetchErrorCode::INVALID_RANGE));
  auto res =
      co_await clientSession_->fetch(getFetch({0, 2}, {0, 1}), fetchCallback_);
  EXPECT_TRUE(res.hasError());
  EXPECT_EQ(res.error().errorCode, FetchErrorCode::INVALID_RANGE);
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
CO_TEST_P_X(MoQSessionTest, FetchPublisherError) {
  co_await setupMoQSession();
  EXPECT_CALL(*serverPublisherStatsCallback_, onFetchBegin()).Times(0);
  EXPECT_CALL(*serverPublisherStatsCallback_, onFetchEnd()).Times(0);
  EXPECT_CALL(*clientSubscriberStatsCallback_, onFetchBegin()).Times(0);
  EXPECT_CALL(*clientSubscriberStatsCallback_, onFetchEnd()).Times(0);
  expectFetch(
      [](Fetch fetch, auto) -> TaskFetchResult {
        co_return folly::makeUnexpected(
            FetchError{
                fetch.requestID,
                FetchErrorCode::DOES_NOT_EXIST,
                "Bad trackname"});
      },
      FetchErrorCode::DOES_NOT_EXIST);
  auto res =
      co_await clientSession_->fetch(getFetch({0, 0}, {0, 1}), fetchCallback_);
  EXPECT_TRUE(res.hasError());
  EXPECT_EQ(res.error().errorCode, FetchErrorCode::DOES_NOT_EXIST);
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
CO_TEST_P_X(MoQSessionTest, FetchPublisherThrow) {
  co_await setupMoQSession();
  EXPECT_CALL(*serverPublisherStatsCallback_, onFetchBegin()).Times(0);
  EXPECT_CALL(*serverPublisherStatsCallback_, onFetchEnd()).Times(0);
  EXPECT_CALL(*clientSubscriberStatsCallback_, onFetchBegin()).Times(0);
  EXPECT_CALL(*clientSubscriberStatsCallback_, onFetchEnd()).Times(0);
  expectFetch(
      [](Fetch fetch, auto) -> TaskFetchResult {
        throw std::runtime_error("panic!");
        co_return makeFetchOkResult(fetch, AbsoluteLocation{100, 100});
      },
      FetchErrorCode::INTERNAL_ERROR);
  auto res =
      co_await clientSession_->fetch(getFetch({0, 0}, {0, 1}), fetchCallback_);
  EXPECT_TRUE(res.hasError());
  EXPECT_EQ(res.error().errorCode, FetchErrorCode::INTERNAL_ERROR);
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
CO_TEST_P_X(MoQSessionTest, FetchCancel) {
  co_await setupMoQSession();
  EXPECT_CALL(*serverPublisherStatsCallback_, onFetchBegin()).Times(1);
  EXPECT_CALL(*serverPublisherStatsCallback_, onFetchEnd()).Times(1);
  EXPECT_CALL(*clientSubscriberStatsCallback_, onFetchBegin()).Times(1);
  EXPECT_CALL(*clientSubscriberStatsCallback_, onFetchEnd()).Times(1);
  std::shared_ptr<FetchConsumer> fetchPub;
  expectFetch([&fetchPub](Fetch fetch, auto inFetchPub) -> TaskFetchResult {
    auto standalone = std::get_if<StandaloneFetch>(&fetch.args);
    EXPECT_NE(standalone, nullptr);
    EXPECT_EQ(fetch.fullTrackName, kTestTrackName);
    fetchPub = std::move(inFetchPub);
    fetchPub->object(
        standalone->start.group,
        /*subgroupID=*/0,
        standalone->start.object,
        moxygen::test::makeBuf(100));
    // published 1 object
    co_return makeFetchOkResult(fetch, AbsoluteLocation{100, 100});
  });
  EXPECT_CALL(
      *fetchCallback_, object(0, 0, 0, HasChainDataLengthOf(100), _, false, _))
      .WillOnce(testing::Return(folly::unit));
  EXPECT_CALL(*fetchCallback_, reset(ResetStreamErrorCode::CANCELLED));
  expectFetchSuccess();
  auto res =
      co_await clientSession_->fetch(getFetch({0, 0}, {0, 2}), fetchCallback_);
  EXPECT_FALSE(res.hasError());
  res.value()->fetchCancel();
  co_await folly::coro::co_reschedule_on_current_executor;
  co_await folly::coro::co_reschedule_on_current_executor;
  co_await folly::coro::co_reschedule_on_current_executor;
  XCHECK(fetchPub);
  auto res2 = fetchPub->object(
      /*groupID=*/0,
      /*subgroupID=*/0,
      /*objectID=*/1,
      moxygen::test::makeBuf(100),
      noExtensions(),
      /*finFetch=*/true);
  // publish after fetchCancel fails
  EXPECT_TRUE(res2.hasError());
  co_await folly::coro::co_reschedule_on_current_executor;
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(Draft18Test, FetchCancelDeliversErrorCode) {
  co_await setupMoQSession();
  // The handler publishes nothing, so no data stream opens and the cancel
  // reaches the publisher on the request stream.
  std::shared_ptr<FetchConsumer> fetchPub;
  std::shared_ptr<MockFetchHandle> serverHandle;
  expectFetch(
      [&fetchPub, &serverHandle](
          Fetch fetch, auto inFetchPub) -> TaskFetchResult {
        fetchPub = std::move(inFetchPub);
        serverHandle = makeFetchOkResult(fetch, AbsoluteLocation{100, 100});
        co_return serverHandle;
      });
  EXPECT_CALL(*fetchCallback_, reset(ResetStreamErrorCode::EXCESSIVE_LOAD));
  expectFetchSuccess();
  auto res =
      co_await clientSession_->fetch(getFetch({0, 0}, {0, 2}), fetchCallback_);
  CO_ASSERT_TRUE(res.hasValue());

  folly::coro::Baton cancelled;
  EXPECT_CALL(*serverHandle, fetchCancel(ResetStreamErrorCode::EXCESSIVE_LOAD))
      .WillOnce([&cancelled] { cancelled.post(); });
  res.value()->fetchCancel(ResetStreamErrorCode::EXCESSIVE_LOAD);
  co_await cancelled;
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(Draft18Test, FetchStallDeliversDeliveryTimeout) {
  co_await setupMoQSession();
  MoQSettings moqSettings;
  moqSettings.requestTimeout = std::chrono::milliseconds(100);
  clientSession_->setMoqSettings(moqSettings);
  // The handler does not publish after FETCH_OK, so the fetch stalls.
  folly::coro::Baton cancelled;
  std::shared_ptr<FetchConsumer> fetchPub;
  std::shared_ptr<MockFetchHandle> serverHandle;
  expectFetch([&](Fetch fetch, auto inFetchPub) -> TaskFetchResult {
    fetchPub = std::move(inFetchPub);
    serverHandle = makeFetchOkResult(fetch, AbsoluteLocation{100, 100});
    EXPECT_CALL(
        *serverHandle, fetchCancel(ResetStreamErrorCode::DELIVERY_TIMEOUT))
        .WillOnce([&cancelled] { cancelled.post(); });
    co_return serverHandle;
  });
  EXPECT_CALL(*fetchCallback_, reset(ResetStreamErrorCode::DELIVERY_TIMEOUT));
  expectFetchSuccess();
  auto res =
      co_await clientSession_->fetch(getFetch({0, 0}, {0, 2}), fetchCallback_);
  CO_ASSERT_TRUE(res.hasValue());
  co_await cancelled;
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(MoQSessionTest, FetchEarlyCancel) {
  co_await setupMoQSession();
  EXPECT_CALL(*serverPublisherStatsCallback_, onFetchBegin()).Times(1);
  EXPECT_CALL(*serverPublisherStatsCallback_, onFetchEnd()).Times(1);
  EXPECT_CALL(*clientSubscriberStatsCallback_, onFetchBegin()).Times(1);
  EXPECT_CALL(*clientSubscriberStatsCallback_, onFetchEnd()).Times(1);
  expectFetch([](Fetch fetch, auto) -> TaskFetchResult {
    EXPECT_EQ(fetch.fullTrackName, kTestTrackName);
    co_return makeFetchOkResult(fetch, AbsoluteLocation{100, 100});
  });
  expectFetchSuccess();
  auto res =
      co_await clientSession_->fetch(getFetch({0, 0}, {0, 2}), fetchCallback_);
  EXPECT_FALSE(res.hasError());
  EXPECT_CALL(*fetchCallback_, reset(ResetStreamErrorCode::CANCELLED));
  res.value()->fetchCancel();
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
CO_TEST_P_X(MoQSessionTest, FetchBadLength) {
  co_await setupMoQSession();
  expectFetch([](Fetch fetch, auto fetchPub) -> TaskFetchResult {
    auto standalone = std::get_if<StandaloneFetch>(&fetch.args);
    EXPECT_NE(standalone, nullptr);
    EXPECT_EQ(fetch.fullTrackName, kTestTrackName);
    auto objPub = fetchPub->beginObject(
        standalone->start.group,
        /*subgroupID=*/0,
        standalone->start.object,
        100,
        moxygen::test::makeBuf(10));
    // this should close the session too
    fetchPub->endOfFetch();
    co_return makeFetchOkResult(fetch, AbsoluteLocation{100, 100});
  });
  expectFetchSuccess();
  auto res =
      co_await clientSession_->fetch(getFetch({0, 0}, {0, 1}), fetchCallback_);
  EXPECT_FALSE(res.hasError());
  // FETCH_OK comes but the FETCH stream is reset and we timeout waiting
  // for a new object.
  auto contract = folly::coro::makePromiseContract<folly::Unit>();
  ON_CALL(*fetchCallback_, beginObject(_, _, _, _, _, _)).WillByDefault([&] {
    contract.first.setValue();
    return folly::Expected<folly::Unit, MoQPublishError>(folly::unit);
  });
  EXPECT_THROW(
      co_await folly::coro::timeout(
          std::move(contract.second), std::chrono::milliseconds(100)),
      folly::FutureTimeout);
  EXPECT_CALL(*fetchCallback_, reset(ResetStreamErrorCode::SESSION_CLOSED));
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
CO_TEST_P_X(PreDraft18Test, FetchOverLimit) {
  co_await setupMoQSession();
  expectFetch([](Fetch fetch, auto) -> TaskFetchResult {
    EXPECT_EQ(fetch.fullTrackName, kTestTrackName);
    co_return makeFetchOkResult(fetch, AbsoluteLocation{100, 100});
  });
  expectFetch([](Fetch fetch, auto) -> TaskFetchResult {
    EXPECT_EQ(fetch.fullTrackName, kTestTrackName);
    co_return makeFetchOkResult(fetch, AbsoluteLocation{100, 100});
  });

  auto fetchCallback1 =
      std::make_shared<testing::StrictMock<MockFetchConsumer>>();
  auto fetchCallback2 =
      std::make_shared<testing::StrictMock<MockFetchConsumer>>();
  auto fetchCallback3 =
      std::make_shared<testing::StrictMock<MockFetchConsumer>>();
  Fetch fetch = getFetch({0, 0}, {0, 1});
  EXPECT_CALL(*clientSubscriberStatsCallback_, onFetchSuccess()).Times(2);
  auto res = co_await clientSession_->fetch(fetch, fetchCallback1);
  res = co_await clientSession_->fetch(fetch, fetchCallback2);
  EXPECT_CALL(
      *clientSubscriberStatsCallback_,
      onFetchError(FetchErrorCode::INTERNAL_ERROR));
  EXPECT_CALL(*fetchCallback1, reset(ResetStreamErrorCode::SESSION_CLOSED));
  EXPECT_CALL(*fetchCallback2, reset(ResetStreamErrorCode::SESSION_CLOSED));
  res = co_await clientSession_->fetch(fetch, fetchCallback3);
  EXPECT_TRUE(res.hasError());
}
// Draft-18 mirror of FetchOverLimit: each fetch consumes a client-initiated
// bidi stream for the request. When the bidi stream limit is reached, the
// next fetch fails with INTERNAL_ERROR from createBidiStream.
CO_TEST_P_X(Draft18Test, FetchOverBidiStreamLimit) {
  constexpr uint64_t kLimit = 2;
  clientWt_->setMaxLocalBidiStreams(kLimit);
  co_await setupMoQSession();

  expectFetch([](Fetch fetch, auto) -> TaskFetchResult {
    co_return makeFetchOkResult(fetch, AbsoluteLocation{100, 100});
  });
  expectFetch([](Fetch fetch, auto) -> TaskFetchResult {
    co_return makeFetchOkResult(fetch, AbsoluteLocation{100, 100});
  });

  auto fetchCb = std::make_shared<testing::StrictMock<MockFetchConsumer>>();
  Fetch fetch = getFetch({0, 0}, {0, 1});

  EXPECT_CALL(*clientSubscriberStatsCallback_, onFetchSuccess()).Times(kLimit);
  for (uint64_t i = 0; i < kLimit; ++i) {
    auto res = co_await clientSession_->fetch(fetch, fetchCb);
    EXPECT_FALSE(res.hasError()) << "fetch " << i << " should succeed";
  }

  EXPECT_CALL(
      *clientSubscriberStatsCallback_,
      onFetchError(FetchErrorCode::INTERNAL_ERROR));
  auto blocked = co_await clientSession_->fetch(fetch, fetchCb);
  EXPECT_TRUE(blocked.hasError());
  EXPECT_EQ(blocked.error().errorCode, FetchErrorCode::INTERNAL_ERROR);

  EXPECT_CALL(*fetchCb, reset(ResetStreamErrorCode::SESSION_CLOSED))
      .Times(kLimit);
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
CO_TEST_P_X(MoQSessionTest, FetchOutOfOrder) {
  co_await setupMoQSession();
  std::shared_ptr<FetchConsumer> fetchPub;
  expectFetch(
      [&fetchPub, this](Fetch fetch, auto inFetchPub) -> TaskFetchResult {
        EXPECT_EQ(fetch.fullTrackName, kTestTrackName);
        fetchPub = std::move(inFetchPub);
        eventBase_.add([this, fetchPub] {
          fetchPub->object(1, 0, 1, moxygen::test::makeBuf(100));
          // delay the bad API call one more loop, so the FETCH_HEADER comes
          // through - can remove with checkpoint() someday
          eventBase_.add([fetchPub] {
            // object 0 after object 1
            EXPECT_EQ(
                fetchPub->object(1, 0, 0, moxygen::test::makeBuf(100))
                    .error()
                    .code,
                MoQPublishError::API_ERROR);
            // group 0 after group 1
            EXPECT_EQ(
                fetchPub->object(0, 0, 2, moxygen::test::makeBuf(100))
                    .error()
                    .code,
                MoQPublishError::API_ERROR);
            EXPECT_EQ(
                fetchPub->beginObject(0, 0, 0, 100, test::makeBuf(10))
                    .error()
                    .code,
                MoQPublishError::API_ERROR);
            EXPECT_EQ(
                fetchPub->endOfGroup(0, 0, 0).error().code,
                MoQPublishError::API_ERROR);
            EXPECT_EQ(
                fetchPub->endOfTrackAndGroup(0, 0, 0).error().code,
                MoQPublishError::API_ERROR);
            // writeHandle gone
            EXPECT_EQ(
                fetchPub->endOfFetch().error().code,
                MoQPublishError::CANCELLED);
          });
        });
        co_return makeFetchOkResult(fetch, AbsoluteLocation{100, 100});
      });

  EXPECT_CALL(
      *fetchCallback_, object(1, 0, 1, HasChainDataLengthOf(100), _, false, _))
      .WillOnce(testing::Return(folly::unit));
  EXPECT_CALL(*fetchCallback_, reset(ResetStreamErrorCode::INTERNAL_ERROR));

  EXPECT_CALL(*clientSubscriberStatsCallback_, onSubscriptionStreamOpened())
      .Times(0);
  EXPECT_CALL(*clientSubscriberStatsCallback_, onSubscriptionStreamClosed())
      .Times(0);
  auto res = co_await clientSession_->fetch(
      getFetch(kLocationMin, kLocationMax), fetchCallback_);
  EXPECT_FALSE(res.hasError());
  co_await folly::coro::co_reschedule_on_current_executor;
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// Test that when a fetch callback returns an error, the fetch stream terminates
CO_TEST_P_X(MoQSessionTest, FetchCallbackErrorTerminatesStream) {
  co_await setupMoQSession();
  std::shared_ptr<FetchConsumer> fetchConsumer;
  expectFetch(
      [this, &fetchConsumer](auto fetch, auto consumer) -> TaskFetchResult {
        fetchConsumer = consumer;
        eventBase_.add([consumer, fetch] {
          // Send first object - should succeed
          auto res1 = consumer->object(
              0, 0, 0, moxygen::test::makeBuf(10), noExtensions(), false);
          // Send second object - consumer will error, stream should terminate
          auto res2 = consumer->object(
              0, 0, 1, moxygen::test::makeBuf(10), noExtensions(), false);
          // Send third object - should not be delivered
          auto res3 = consumer->object(
              0, 0, 2, moxygen::test::makeBuf(10), noExtensions(), false);
        });
        co_return makeFetchOkResult(fetch, AbsoluteLocation{0, 0});
      });

  {
    testing::InSequence enforceOrder;
    // First object succeeds
    EXPECT_CALL(*fetchCallback_, object(0, 0, 0, _, _, false, _))
        .WillOnce(testing::Return(folly::unit));
    // Second object returns error
    EXPECT_CALL(*fetchCallback_, object(0, 0, 1, _, _, false, _))
        .WillOnce(
            testing::Return(
                folly::makeUnexpected(MoQPublishError(
                    MoQPublishError::CANCELLED, "test fetch error"))));
    // Third object should NOT be delivered
    EXPECT_CALL(*fetchCallback_, object(0, 0, 2, _, _, false, _)).Times(0);
  }
  // The ERROR_TERMINATE from the object error triggers reset on the
  // FetchConsumer to properly clean up the stream state.
  EXPECT_CALL(*fetchCallback_, reset(_)).Times(1);

  EXPECT_CALL(*clientSubscriberStatsCallback_, onSubscriptionStreamOpened())
      .Times(0);
  EXPECT_CALL(*clientSubscriberStatsCallback_, onSubscriptionStreamClosed())
      .Times(0);
  auto fetch = getFetch(AbsoluteLocation{0, 0}, AbsoluteLocation{0, 2});
  auto res = co_await clientSession_->fetch(fetch, fetchCallback_);
  EXPECT_FALSE(res.hasError());

  co_await folly::coro::co_reschedule_on_current_executor;
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// A standalone FETCH needs an absolute range, so both forms relative to
// Largest Object are refused.
CO_TEST_P_X(Draft22Test, FetchRelativeToLargestIsRejected) {
  co_await setupMoQSession();
  EXPECT_CALL(*serverPublisher, fetch(_, _)).Times(0);
  EXPECT_CALL(*serverPublisherStatsCallback_, onFetchError(_)).Times(2);
  EXPECT_CALL(*clientSubscriberStatsCallback_, onFetchError(_)).Times(2);

  for (const auto& filter :
       {LocationFilter::nextObject(), LocationFilter::relativeStart(3)}) {
    auto fetch = getFetch({0, 0}, {0, 0});
    fetch.filter = filter;
    auto res = co_await clientSession_->fetch(fetch, fetchCallback_);
    CO_ASSERT_TRUE(res.hasError());
    EXPECT_EQ(res.error().errorCode, FetchErrorCode::INVALID_RANGE);
  }
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// === Draft 18+ bidi early-close coverage ===

// Peer FINs the FETCH bidi response stream without sending FETCH_OK or
// FETCH_ERROR; the sender's coroutine resolves with a synthesized error.
CO_TEST_P_X(Draft18Test, FetchFailsOnPeerFinWithoutReply) {
  co_await setupMoQSession();

  folly::coro::Baton serverSawFetch;
  folly::coro::Baton releaseHandler;
  EXPECT_CALL(*serverPublisher, fetch(_, _))
      .WillOnce([&](Fetch fetch, auto /*pub*/) -> TaskFetchResult {
        serverSawFetch.post();
        co_await releaseHandler;
        co_return makeFetchOkResult(fetch, AbsoluteLocation{0, 0});
      });

  std::optional<FetchErrorCode> errorCode;
  folly::coro::Baton done;
  folly::coro::co_withExecutor(
      MoQExecutor_.get(),
      folly::coro::co_invoke([&]() -> folly::coro::movable_task<void> {
        auto result = co_await clientSession_->fetch(
            getFetch({0, 0}, {0, 1}), fetchCallback_);
        if (result.hasError()) {
          errorCode = result.error().errorCode;
        }
        done.post();
      }))
      .start();

  co_await serverSawFetch;
  // Stream id 0 is the client-initiated FETCH bidi.
  serverWt_->writeHandles.at(0)->writeStreamData(
      nullptr, /*fin=*/true, nullptr);

  co_await done;
  EXPECT_TRUE(errorCode.has_value());
  if (errorCode.has_value()) {
    EXPECT_EQ(*errorCode, FetchErrorCode::CANCELLED);
  }

  releaseHandler.post();
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// Same as above but the peer RESETs the bidi (exceptionalExit path) rather
// than FINing it cleanly.
CO_TEST_P_X(Draft18Test, FetchFailsOnPeerResetWithoutReply) {
  co_await setupMoQSession();

  folly::coro::Baton serverSawFetch;
  folly::coro::Baton releaseHandler;
  EXPECT_CALL(*serverPublisher, fetch(_, _))
      .WillOnce([&](Fetch fetch, auto /*pub*/) -> TaskFetchResult {
        serverSawFetch.post();
        co_await releaseHandler;
        co_return makeFetchOkResult(fetch, AbsoluteLocation{0, 0});
      });

  std::optional<FetchErrorCode> errorCode;
  folly::coro::Baton done;
  folly::coro::co_withExecutor(
      MoQExecutor_.get(),
      folly::coro::co_invoke([&]() -> folly::coro::movable_task<void> {
        auto result = co_await clientSession_->fetch(
            getFetch({0, 0}, {0, 1}), fetchCallback_);
        if (result.hasError()) {
          errorCode = result.error().errorCode;
        }
        done.post();
      }))
      .start();

  co_await serverSawFetch;
  serverWt_->writeHandles.at(0)->resetStream(
      folly::to_underlying(ResetStreamErrorCode::CANCELLED));

  co_await done;
  EXPECT_TRUE(errorCode.has_value());
  if (errorCode.has_value()) {
    EXPECT_EQ(*errorCode, FetchErrorCode::CANCELLED);
  }

  releaseHandler.post();
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// Peer STOP_SENDING on FETCH bidi → onFetchCancel + server cleanup.
CO_TEST_P_X(Draft18Test, FetchBidiStreamStopSending) {
  co_await setupMoQSession();
  std::shared_ptr<MockFetchHandle> pubHandle;
  expectFetch([&pubHandle](Fetch fetch, auto /*fetchPub*/) -> TaskFetchResult {
    pubHandle = makeFetchOkResult(fetch, AbsoluteLocation{100, 100});
    co_return pubHandle;
  });
  expectFetchSuccess();
  EXPECT_CALL(*clientSubscriberStatsCallback_, recordFetchLatency(_));
  auto res =
      co_await clientSession_->fetch(getFetch({0, 0}, {0, 1}), fetchCallback_);
  EXPECT_FALSE(res.hasError());

  folly::coro::Baton cancelBaton;
  EXPECT_CALL(*pubHandle, fetchCancel(testing::_)).WillOnce([&] {
    cancelBaton.post();
  });

  // Client STOP_SENDING on its FETCH bidi (id 0) → server onFetchCancel.
  clientWt_->readHandles.at(0)->stopSending(0);
  co_await cancelBaton;

  EXPECT_CALL(*fetchCallback_, reset(ResetStreamErrorCode::SESSION_CLOSED));
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(Draft18Test, FetchCancelStopsDataStream) {
  co_await setupMoQSession();
  expectFetch([](Fetch fetch, auto fetchPub) -> TaskFetchResult {
    fetchPub->object(0, 0, 0, moxygen::test::makeBuf(100));
    co_return makeFetchOkResult(fetch, AbsoluteLocation{100, 100});
  });

  folly::coro::Baton objectReceived;
  EXPECT_CALL(*fetchCallback_, object(_, _, _, _, _, false, _)).WillOnce([&] {
    objectReceived.post();
    return folly::unit;
  });
  auto res =
      co_await clientSession_->fetch(getFetch({0, 0}, {0, 1}), fetchCallback_);
  EXPECT_TRUE(res.hasValue());
  co_await objectReceived;

  auto dataStream = serverWt_->writeHandles.at(serverObjectStreamId());
  auto* dataWriteHandle =
      static_cast<proxygen::WebTransport::StreamWriteHandle*>(dataStream.get());
  std::optional<uint32_t> stopSendingCode;
  folly::CancellationCallback stopSendingCallback(
      dataWriteHandle->getCancelToken(), [&] {
        if (auto* exception = dataWriteHandle->exception()) {
          stopSendingCode = exception->error;
        }
      });

  EXPECT_CALL(*fetchCallback_, reset(ResetStreamErrorCode::CANCELLED));
  res.value()->fetchCancel();
  EXPECT_EQ(stopSendingCode, 0);

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// Subscriber-initiated fetchCancel() (RST write + STOP_SENDING read) must
// reach the publisher's fetchCancel handle — peer-initiated path's mirror.
CO_TEST_P_X(Draft18Test, FetchBidiStreamFetchCancel) {
  co_await setupMoQSession();
  std::shared_ptr<MockFetchHandle> pubHandle;
  expectFetch([&pubHandle](Fetch fetch, auto /*fetchPub*/) -> TaskFetchResult {
    pubHandle = makeFetchOkResult(fetch, AbsoluteLocation{100, 100});
    co_return pubHandle;
  });
  expectFetchSuccess();
  EXPECT_CALL(*clientSubscriberStatsCallback_, recordFetchLatency(_));
  auto res =
      co_await clientSession_->fetch(getFetch({0, 0}, {0, 1}), fetchCallback_);
  EXPECT_FALSE(res.hasError());

  folly::coro::Baton cancelBaton;
  EXPECT_CALL(*pubHandle, fetchCancel(testing::_)).WillOnce([&] {
    cancelBaton.post();
  });
  EXPECT_CALL(*fetchCallback_, reset(ResetStreamErrorCode::CANCELLED));

  res.value()->fetchCancel();
  co_await cancelBaton;

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(Draft18Test, FetchSessionCleanupBeforeDataStreamOpens) {
  co_await setupMoQSession();
  EXPECT_CALL(*serverPublisherStatsCallback_, onFetchBegin()).Times(1);
  EXPECT_CALL(*serverPublisherStatsCallback_, onFetchEnd()).Times(1);
  EXPECT_CALL(*clientSubscriberStatsCallback_, onFetchBegin()).Times(1);
  EXPECT_CALL(*clientSubscriberStatsCallback_, onFetchEnd()).Times(1);

  expectFetch([](Fetch fetch, auto /*fetchPub*/) -> TaskFetchResult {
    co_return makeFetchOkResult(fetch, AbsoluteLocation{100, 100});
  });
  expectFetchSuccess();
  EXPECT_CALL(*clientSubscriberStatsCallback_, recordFetchLatency(_));
  auto res =
      co_await clientSession_->fetch(getFetch({0, 0}, {0, 1}), fetchCallback_);
  EXPECT_TRUE(res.hasValue());

  folly::coro::Baton resetBaton;
  EXPECT_CALL(*fetchCallback_, reset(ResetStreamErrorCode::SESSION_CLOSED))
      .WillOnce([&] { resetBaton.post(); });

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
  co_await resetBaton;
}

CO_TEST_P_X(MoQSessionTest, FetchSessionCleanupWithOpenDataStream) {
  co_await setupMoQSession();
  EXPECT_CALL(*serverPublisherStatsCallback_, onFetchBegin()).Times(1);
  EXPECT_CALL(*serverPublisherStatsCallback_, onFetchEnd()).Times(1);
  EXPECT_CALL(*clientSubscriberStatsCallback_, onFetchBegin()).Times(1);
  EXPECT_CALL(*clientSubscriberStatsCallback_, onFetchEnd()).Times(1);

  expectFetch([this](Fetch fetch, auto fetchPub) -> TaskFetchResult {
    eventBase_.add([fetchPub = std::move(fetchPub)] {
      EXPECT_TRUE(
          fetchPub
              ->object(
                  0, 0, 0, moxygen::test::makeBuf(100), noExtensions(), false)
              .hasValue());
    });
    co_return makeFetchOkResult(fetch, AbsoluteLocation{100, 100});
  });

  folly::coro::Baton objectReceived;
  EXPECT_CALL(
      *fetchCallback_, object(0, 0, 0, HasChainDataLengthOf(100), _, false, _))
      .WillOnce([&] {
        objectReceived.post();
        return folly::unit;
      });
  expectFetchSuccess();
  EXPECT_CALL(*clientSubscriberStatsCallback_, recordFetchLatency(_));
  auto res =
      co_await clientSession_->fetch(getFetch({0, 0}, {0, 1}), fetchCallback_);
  EXPECT_TRUE(res.hasValue());
  co_await objectReceived;

  folly::coro::Baton resetBaton;
  EXPECT_CALL(*fetchCallback_, reset(ResetStreamErrorCode::SESSION_CLOSED))
      .WillOnce([&] { resetBaton.post(); });
  auto dataStream = serverWt_->writeHandles.at(serverObjectStreamId());

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
  co_await resetBaton;

  auto* dataException = dataStream->writeException();
  EXPECT_NE(dataException, nullptr);
  if (dataException) {
    const uint32_t expectedWireCode =
        getDraftMajorVersion(getServerSelectedVersion()) >= 18 ? 0x3 : 0x2;
    EXPECT_EQ(dataException->error, expectedWireCode);
  }
}

CO_TEST_P_X(MoQSessionTest, EstablishedFetchCancelledOnSessionClose) {
  co_await setupMoQSession();
  EXPECT_CALL(*serverPublisherStatsCallback_, onFetchBegin()).Times(1);
  EXPECT_CALL(*serverPublisherStatsCallback_, onFetchEnd()).Times(1);
  EXPECT_CALL(*clientSubscriberStatsCallback_, onFetchBegin()).Times(1);
  EXPECT_CALL(*clientSubscriberStatsCallback_, onFetchEnd()).Times(1);

  size_t cancelCalls = 0;
  std::shared_ptr<FetchConsumer> publishing;
  std::weak_ptr<FetchConsumer> weakPublishing;
  std::weak_ptr<MockFetchHandle> weakHandle;
  expectFetch([&](Fetch fetch, auto fetchPub) -> TaskFetchResult {
    publishing = std::move(fetchPub);
    weakPublishing = publishing;
    auto handle = makeFetchOkResult(fetch, AbsoluteLocation{0, 2});
    weakHandle = handle;
    EXPECT_CALL(*handle, fetchCancel(testing::_)).Times(1).WillOnce([&] {
      ++cancelCalls;
      publishing.reset();
    });
    co_return handle;
  });
  expectFetchSuccess();
  EXPECT_CALL(*clientSubscriberStatsCallback_, recordFetchLatency(_));

  auto consumer = std::make_shared<testing::StrictMock<MockFetchConsumer>>();
  std::weak_ptr<FetchConsumer> weakConsumer = consumer;
  folly::coro::Baton objectReceived;
  EXPECT_CALL(
      *consumer, object(0, 0, 0, HasChainDataLengthOf(100), _, false, _))
      .WillOnce([&] {
        objectReceived.post();
        return folly::unit;
      });
  EXPECT_CALL(*consumer, reset(ResetStreamErrorCode::SESSION_CLOSED)).Times(1);
  auto result = co_await clientSession_->fetch(
      getFetch({0, 0}, {0, 2}), std::move(consumer));
  CO_ASSERT_TRUE(result.hasValue());
  CO_ASSERT_NE(publishing, nullptr);
  EXPECT_FALSE(weakHandle.expired());
  EXPECT_FALSE(weakConsumer.expired());
  EXPECT_TRUE(
      publishing
          ->object(0, 0, 0, moxygen::test::makeBuf(100), noExtensions(), false)
          .hasValue());
  co_await objectReceived;

  serverSession_->close(SessionCloseErrorCode::NO_ERROR);
  co_await rescheduleN(4);
  EXPECT_EQ(cancelCalls, 1);
  EXPECT_TRUE(weakPublishing.expired());
  EXPECT_TRUE(weakHandle.expired());
  EXPECT_TRUE(weakConsumer.expired());

  serverSession_->close(SessionCloseErrorCode::NO_ERROR);
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
  co_await rescheduleN(4);
  EXPECT_EQ(cancelCalls, 1);
  publishing.reset();
}

// Once the FETCH data stream FINs, peer STOP_SENDING on the bidi is
// informational and must not re-fire fetchCancel on the torn-down handle.
CO_TEST_P_X(Draft18Test, NoFetchCancelAfterFetchComplete) {
  co_await setupMoQSession();
  std::shared_ptr<MockFetchHandle> pubHandle;
  expectFetch([&pubHandle](Fetch fetch, auto fetchPub) -> TaskFetchResult {
    auto standalone = std::get_if<StandaloneFetch>(&fetch.args);
    EXPECT_NE(standalone, nullptr);
    fetchPub->object(
        standalone->start.group,
        /*subgroupID=*/0,
        standalone->start.object,
        moxygen::test::makeBuf(100),
        noExtensions(),
        /*finFetch=*/true);
    pubHandle = makeFetchOkResult(fetch, AbsoluteLocation{100, 100});
    co_return pubHandle;
  });

  folly::coro::Baton objBaton;
  EXPECT_CALL(
      *fetchCallback_, object(0, 0, 0, HasChainDataLengthOf(100), _, true, _))
      .WillOnce([&] {
        objBaton.post();
        return folly::unit;
      });
  expectFetchSuccess();
  EXPECT_CALL(*clientSubscriberStatsCallback_, recordFetchLatency(_));
  auto res =
      co_await clientSession_->fetch(getFetch({0, 0}, {0, 1}), fetchCallback_);
  EXPECT_FALSE(res.hasError());
  co_await objBaton;

  // Handle is torn down; STOP_SENDING must not fire fetchCancel.
  EXPECT_CALL(*pubHandle, fetchCancel(testing::_)).Times(0);
  clientWt_->readHandles.at(0)->stopSending(0);

  co_await folly::coro::co_reschedule_on_current_executor;
  co_await folly::coro::co_reschedule_on_current_executor;
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// Same as the FIN / RESET pair above, but the peer STOP_SENDINGs our write
// half, which cancels the read loop before it can fail the pending FETCH.
CO_TEST_P_X(Draft18Test, FetchFailsOnPeerStopSendingWithoutReply) {
  co_await setupMoQSession();

  folly::coro::Baton serverSawFetch;
  folly::coro::Baton releaseHandler;
  EXPECT_CALL(*serverPublisher, fetch(_, _))
      .WillOnce([&](Fetch fetch, auto /*pub*/) -> TaskFetchResult {
        serverSawFetch.post();
        co_await releaseHandler;
        co_return makeFetchOkResult(fetch, AbsoluteLocation{0, 0});
      });

  std::optional<FetchErrorCode> errorCode;
  folly::coro::Baton done;
  folly::coro::co_withExecutor(
      MoQExecutor_.get(),
      folly::coro::co_invoke([&]() -> folly::coro::movable_task<void> {
        auto result = co_await clientSession_->fetch(
            getFetch({0, 0}, {0, 1}), fetchCallback_);
        if (result.hasError()) {
          errorCode = result.error().errorCode;
        }
        done.post();
      }))
      .start();

  co_await serverSawFetch;
  serverWt_->readHandles.at(0)->stopSending(
      folly::to_underlying(ResetStreamErrorCode::CANCELLED));

  co_await done;
  EXPECT_TRUE(errorCode.has_value());
  if (errorCode.has_value()) {
    EXPECT_EQ(*errorCode, FetchErrorCode::CANCELLED);
  }

  releaseHandler.post();
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// After FETCH_OK the data streams own completion, so a peer FIN on the bidi is
// informational. The fetch must stay registered and keep receiving objects --
// tearing it down here would drop the rest of the response on the floor.
CO_TEST_P_X(Draft18Test, FetchSurvivesPeerFinAfterFetchOk) {
  co_await setupMoQSession();

  std::shared_ptr<FetchConsumer> fetchPub;
  expectFetch([&fetchPub](Fetch fetch, auto pub) -> TaskFetchResult {
    fetchPub = std::move(pub);
    co_return makeFetchOkResult(fetch, AbsoluteLocation{100, 100});
  });
  expectFetchSuccess();
  EXPECT_CALL(*clientSubscriberStatsCallback_, recordFetchLatency(_));
  auto res =
      co_await clientSession_->fetch(getFetch({0, 0}, {0, 1}), fetchCallback_);
  EXPECT_FALSE(res.hasError());
  EXPECT_NE(fetchPub, nullptr);
  if (!fetchPub) {
    co_return;
  }

  // Peer FINs the already-answered FETCH bidi (stream id 0).
  serverWt_->writeHandles.at(0)->writeStreamData(
      nullptr, /*fin=*/true, nullptr);
  co_await rescheduleN(4);

  bool objectDelivered = false;
  EXPECT_CALL(
      *fetchCallback_, object(0, 0, 0, HasChainDataLengthOf(100), _, true, _))
      .WillOnce([&] {
        objectDelivered = true;
        return folly::unit;
      });
  fetchPub->object(
      0, 0, 0, moxygen::test::makeBuf(100), noExtensions(), /*finFetch=*/true);
  co_await rescheduleN(4);
  EXPECT_TRUE(objectDelivered)
      << "peer FIN after FETCH_OK tore down the live fetch";

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// The publisher closes its half of the FETCH request stream once FETCH_OK is
// sent and the data stream is done, whichever comes last.
CO_TEST_P_X(Draft18Test, FetchClosesRequestStreamWhenDataEndsFirst) {
  co_await setupMoQSession();
  expectFetch([](Fetch fetch, auto fetchPub) -> TaskFetchResult {
    fetchPub->object(
        0,
        0,
        0,
        moxygen::test::makeBuf(100),
        noExtensions(),
        /*finFetch=*/true);
    co_return makeFetchOkResult(fetch, AbsoluteLocation{0, 0});
  });
  folly::coro::Baton objBaton;
  EXPECT_CALL(
      *fetchCallback_, object(0, 0, 0, HasChainDataLengthOf(100), _, true, _))
      .WillOnce([&] {
        objBaton.post();
        return folly::unit;
      });
  expectFetchSuccess();
  EXPECT_CALL(*clientSubscriberStatsCallback_, recordFetchLatency(_));
  auto res =
      co_await clientSession_->fetch(getFetch({0, 0}, {0, 1}), fetchCallback_);
  EXPECT_FALSE(res.hasError());
  co_await objBaton;
  co_await rescheduleN(4);

  EXPECT_TRUE(serverWt_->writeHandles.at(0)->fin_);
  EXPECT_EQ(serverWt_->writeHandles.at(0)->resetCount_, 0);
  EXPECT_TRUE(clientWt_->openLocalBidiStreams().empty());
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(Draft18Test, FetchClosesRequestStreamWhenDataEndsAfterFetchOk) {
  co_await setupMoQSession();
  std::shared_ptr<FetchConsumer> fetchPub;
  expectFetch([&fetchPub](Fetch fetch, auto pub) -> TaskFetchResult {
    fetchPub = std::move(pub);
    co_return makeFetchOkResult(fetch, AbsoluteLocation{0, 0});
  });
  expectFetchSuccess();
  EXPECT_CALL(*clientSubscriberStatsCallback_, recordFetchLatency(_));
  auto res =
      co_await clientSession_->fetch(getFetch({0, 0}, {0, 1}), fetchCallback_);
  EXPECT_FALSE(res.hasError());
  EXPECT_NE(fetchPub, nullptr);
  if (!fetchPub) {
    co_return;
  }
  co_await rescheduleN(4);
  EXPECT_FALSE(serverWt_->writeHandles.at(0)->fin_);

  folly::coro::Baton objBaton;
  EXPECT_CALL(
      *fetchCallback_, object(0, 0, 0, HasChainDataLengthOf(100), _, true, _))
      .WillOnce([&] {
        objBaton.post();
        return folly::unit;
      });
  fetchPub->object(
      0, 0, 0, moxygen::test::makeBuf(100), noExtensions(), /*finFetch=*/true);
  co_await objBaton;
  co_await rescheduleN(4);

  EXPECT_TRUE(serverWt_->writeHandles.at(0)->fin_);
  EXPECT_EQ(serverWt_->writeHandles.at(0)->resetCount_, 0);
  EXPECT_TRUE(clientWt_->openLocalBidiStreams().empty());
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// A requester cancel resets the request stream rather than closing it.
CO_TEST_P_X(Draft18Test, FetchCancelResetsRequestStream) {
  co_await setupMoQSession();
  expectFetch([](Fetch fetch, auto fetchPub) -> TaskFetchResult {
    fetchPub->object(0, 0, 0, moxygen::test::makeBuf(100));
    co_return makeFetchOkResult(fetch, AbsoluteLocation{100, 100});
  });
  folly::coro::Baton objectReceived;
  EXPECT_CALL(*fetchCallback_, object(_, _, _, _, _, false, _)).WillOnce([&] {
    objectReceived.post();
    return folly::unit;
  });
  auto res =
      co_await clientSession_->fetch(getFetch({0, 0}, {0, 1}), fetchCallback_);
  EXPECT_TRUE(res.hasValue());
  if (!res.hasValue()) {
    co_return;
  }
  co_await objectReceived;

  EXPECT_CALL(*fetchCallback_, reset(ResetStreamErrorCode::CANCELLED));
  res.value()->fetchCancel();
  co_await rescheduleN(4);

  EXPECT_FALSE(serverWt_->writeHandles.at(0)->fin_);
  EXPECT_EQ(serverWt_->writeHandles.at(0)->resetCount_, 1);
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// A completed FETCH has to close both halves of its request stream, or the
// peer's bidi stream limit caps how many FETCHes a session can ever send.
CO_TEST_P_X(Draft18Test, CompletedFetchReleasesBidiStream) {
  constexpr uint64_t kLimit = 2;
  constexpr uint64_t kFetches = kLimit + 1;
  clientWt_->setMaxLocalBidiStreams(kLimit);
  co_await setupMoQSession();

  EXPECT_CALL(*clientSubscriberStatsCallback_, onFetchSuccess())
      .Times(kFetches);
  EXPECT_CALL(*clientSubscriberStatsCallback_, recordFetchLatency(_))
      .Times(testing::AnyNumber());
  for (uint64_t i = 0; i < kFetches; ++i) {
    expectFetch([](Fetch fetch, auto fetchPub) -> TaskFetchResult {
      fetchPub->object(
          0,
          0,
          0,
          moxygen::test::makeBuf(100),
          noExtensions(),
          /*finFetch=*/true);
      co_return makeFetchOkResult(fetch, AbsoluteLocation{0, 1});
    });
    auto fetchCb = std::make_shared<testing::StrictMock<MockFetchConsumer>>();
    folly::coro::Baton objBaton;
    EXPECT_CALL(*fetchCb, object(0, 0, 0, _, _, true, _)).WillOnce([&] {
      objBaton.post();
      return folly::unit;
    });
    auto res =
        co_await clientSession_->fetch(getFetch({0, 0}, {0, 1}), fetchCb);
    if (res.hasError()) {
      ADD_FAILURE() << "fetch " << i << ": " << res.error().reasonPhrase;
      break;
    }
    co_await objBaton;
    // The FIN exchange trails the last object by a few loop turns.
    for (int j = 0; j < 100 && !clientWt_->openLocalBidiStreams().empty();
         ++j) {
      co_await folly::coro::co_reschedule_on_current_executor;
    }
    EXPECT_TRUE(clientWt_->openLocalBidiStreams().empty()) << "fetch " << i;
  }
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

namespace {
// Holds the REQUEST_UPDATE reply until the test releases it.
class PendingUpdateFetchHandle : public Publisher::FetchHandle {
 public:
  explicit PendingUpdateFetchHandle(FetchOk ok)
      : Publisher::FetchHandle(std::move(ok)) {}

  void fetchCancel(
      ResetStreamErrorCode /*code*/ =
          ResetStreamErrorCode::CANCELLED) override {}

  folly::coro::movable_task<folly::Expected<RequestOk, RequestError>>
  requestUpdate(RequestUpdate update) override {
    updateArrived.post();
    co_await releaseReply;
    co_return RequestOk{.requestID = update.requestID};
  }

  folly::coro::Baton updateArrived;
  folly::coro::Baton releaseReply;
};
} // namespace

// A subscriber can FIN right after a REQUEST_UPDATE. The publisher's FIN has
// to wait for the reply, or the subscriber never receives it.
CO_TEST_P_X(Draft18Test, FetchFinWaitsForRequestUpdateReply) {
  co_await setupMoQSession();
  std::shared_ptr<PendingUpdateFetchHandle> pubHandle;
  std::shared_ptr<FetchConsumer> fetchPub;
  expectFetch([&](Fetch fetch, auto inFetchPub) -> TaskFetchResult {
    fetchPub = std::move(inFetchPub);
    pubHandle = std::make_shared<PendingUpdateFetchHandle>(
        makeFetchOkResult(fetch, AbsoluteLocation{0, 10})->fetchOk());
    co_return pubHandle;
  });
  expectFetchSuccess();
  EXPECT_CALL(*clientSubscriberStatsCallback_, recordFetchLatency(_));
  auto res =
      co_await clientSession_->fetch(getFetch({0, 0}, {0, 10}), fetchCallback_);
  if (res.hasError()) {
    ADD_FAILURE() << res.error().reasonPhrase;
    co_return;
  }

  // moxygen's client does not send FETCH REQUEST_UPDATE, so deliver one
  // straight to the server. Draft 18's first client bidi is stream 0. Hold
  // the server's writes on it so the client does not parse the reply.
  auto serverStream = serverWt_->writeHandles.at(0);
  serverStream->setImmediateDelivery(false);
  EXPECT_CALL(*serverPublisherStatsCallback_, onRequestUpdate());
  RequestUpdate update;
  update.existingRequestID = res.value()->fetchOk().requestID;
  update.requestID = RequestID(getRequestIDMultiplier());
  update.priority = kDefaultPriority + 1;
  static_cast<MoQControlCodec::ControlCallback*>(serverSession_.get())
      ->onRequestUpdate(std::move(update));
  co_await rescheduleN(5);
  EXPECT_TRUE(pubHandle->updateArrived.ready());

  // The subscriber is done updating.
  clientWt_->writeHandles.at(0)->writeStreamData(nullptr, true, nullptr);
  co_await rescheduleN(5);
  EXPECT_TRUE(serverStream->open()) << "FIN sent before the REQUEST_OK";

  pubHandle->releaseReply.post();
  co_await rescheduleN(5);
  EXPECT_FALSE(serverStream->open()) << "no FIN after the REQUEST_OK";

  EXPECT_CALL(*fetchCallback_, reset(ResetStreamErrorCode::SESSION_CLOSED));
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// Failing a request because its bidi closed early must run the drain check:
// if it was the last open request on a draining session, the session closes.
CO_TEST_P_X(Draft18Test, DrainClosesSessionWhenEarlyCloseEndsLastFetch) {
  co_await setupMoQSession();

  folly::coro::Baton serverSawFetch;
  folly::coro::Baton releaseHandler;
  EXPECT_CALL(*serverPublisher, fetch(_, _))
      .WillOnce([&](Fetch fetch, auto /*pub*/) -> TaskFetchResult {
        serverSawFetch.post();
        co_await releaseHandler;
        co_return makeFetchOkResult(fetch, AbsoluteLocation{0, 0});
      });

  folly::coro::Baton done;
  folly::coro::co_withExecutor(
      MoQExecutor_.get(),
      folly::coro::co_invoke([&]() -> folly::coro::movable_task<void> {
        auto result = co_await clientSession_->fetch(
            getFetch({0, 0}, {0, 1}), fetchCallback_);
        EXPECT_TRUE(result.hasError());
        done.post();
      }))
      .start();

  co_await serverSawFetch;

  // The in-flight fetch holds the session open through the drain.
  clientSession_->drain();
  EXPECT_FALSE(clientSession_->isClosed());

  // Failing the fetch closes the drained session, which clears the fake
  // transport's handle maps; keep this handle alive across its own call.
  auto readHandle = serverWt_->readHandles.at(0);
  readHandle->stopSending(
      folly::to_underlying(ResetStreamErrorCode::CANCELLED));
  co_await done;
  co_await rescheduleN(4);

  EXPECT_TRUE(clientSession_->isClosed())
      << "draining session did not close after its last fetch was failed";

  releaseHandler.post();
}

// Draft 22 refuses a Joining FETCH; a fill replaces it.
CO_TEST_P_X(Draft22Test, JoiningFetchRefused) {
  co_await setupMoQSession();
  auto res = co_await clientSession_->fetch(
      Fetch(
          RequestID(0),
          RequestID(17),
          1,
          FetchType::RELATIVE_JOINING,
          128,
          GroupOrder::OldestFirst),
      fetchCallback_);
  CO_ASSERT_TRUE(res.hasError());
  EXPECT_EQ(res.error().errorCode, FetchErrorCode::NOT_SUPPORTED);
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// The fill opens before the subscription's priority is set by SUBSCRIBE_OK, and
// its objects carry that priority.
CO_TEST_P_X(Draft22Test, FillObjectsCarrySubscriptionPublisherPriority) {
  auto clientLogger =
      std::make_shared<FetchPriorityLogger>(VantagePoint::CLIENT);
  clientSession_->setLogger(clientLogger);
  co_await setupMoQSession();
  expectSubscribe([this](auto sub, auto pub) -> TaskSubscribeResult {
    serveFill(sub.requestID, sub.fill, pub, AbsoluteLocation{0, 0});
    pub->publishDone(getTrackEndedPublishDone(sub.requestID));
    co_return makeSubscribeOkResult(
        sub, AbsoluteLocation{0, 0}, /*publisherPriority=*/7);
  });
  expectFillFetch([](Fetch fetch, auto fetchPub) -> TaskFetchResult {
    fetchPub->object(
        0,
        0,
        0,
        moxygen::test::makeBuf(100),
        noExtensions(),
        /*finFetch=*/true);
    co_return makeFetchOkResult(fetch, AbsoluteLocation{100, 100});
  });
  expectPublishDone();
  folly::coro::Baton fillObject;
  EXPECT_CALL(*fetchCallback_, object(0, 0, 0, _, _, true, _)).WillOnce([&] {
    fillObject.post();
    return folly::unit;
  });
  expectBeginFill();
  auto res = co_await clientSession_->subscribe(
      subscribeWithFill(kTestTrackName, /*joiningStart=*/1),
      subscribeCallback_);
  EXPECT_FALSE(res.hasError());
  co_await publishDone_;
  co_await fillObject;
  EXPECT_EQ(clientLogger->priorities, std::vector<std::optional<uint8_t>>{7});
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// A publisher that cannot serve a fill opens the stream and resets it.
CO_TEST_P_X(Draft22Test, FailedFillOpensAndResetsItsStream) {
  co_await setupMoQSession();
  EXPECT_CALL(*serverPublisherStatsCallback_, onFetchBegin()).Times(0);
  EXPECT_CALL(*serverPublisherStatsCallback_, onFetchEnd()).Times(0);
  EXPECT_CALL(*clientSubscriberStatsCallback_, onFetchBegin()).Times(0);
  EXPECT_CALL(*clientSubscriberStatsCallback_, onFetchEnd()).Times(0);
  expectSubscribe([this](auto sub, auto pub) -> TaskSubscribeResult {
    serveFill(sub.requestID, sub.fill, pub, AbsoluteLocation{4, 0});
    co_return makeSubscribeOkResult(sub, AbsoluteLocation{4, 0});
  });
  folly::coro::Baton fetchCalled;
  EXPECT_CALL(*serverPublisher, fetch(_, _))
      .WillOnce([&](Fetch fetch, auto) -> TaskFetchResult {
        fetchCalled.post();
        co_return folly::makeUnexpected(
            FetchError{
                fetch.requestID,
                FetchErrorCode::INTERNAL_ERROR,
                "cannot serve"});
      });
  // A fill does not get a reply, so neither fetch outcome is reported.
  EXPECT_CALL(*serverPublisherStatsCallback_, onFetchError(_)).Times(0);
  EXPECT_CALL(*serverPublisherStatsCallback_, onFetchSuccess()).Times(0);

  EXPECT_CALL(*subscribeCallback_, publishDone(_))
      .WillRepeatedly(testing::Return(folly::unit));
  // This transport drops the FETCH_HEADER along with the reset, so the fill
  // consumer is told only when the session closes.
  EXPECT_CALL(*fetchCallback_, reset(_)).WillRepeatedly(testing::Return());
  expectBeginFill();
  auto res = co_await clientSession_->subscribe(
      subscribeWithFill(kTestTrackName, /*joiningStart=*/1),
      subscribeCallback_);
  EXPECT_FALSE(res.hasError());
  co_await fetchCalled;
  co_await rescheduleN(4);

  // The stream must exist and carry a reset. This transport drops the header
  // on reset; a real connection has usually sent it already.
  auto streamIt = serverWt_->writeHandles.find(serverObjectStreamId());
  CO_ASSERT_NE(streamIt, serverWt_->writeHandles.end());
  EXPECT_TRUE(streamIt->second->getWriteErr().has_value());
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// Cancelling a fill stops only its stream; a FETCH_CANCEL for the shared
// request ID would hit the subscription.
CO_TEST_P_X(Draft22Test, FillFetchCancelStopsDataStream) {
  co_await setupMoQSession();
  expectSubscribe([this](auto sub, auto pub) -> TaskSubscribeResult {
    serveFill(sub.requestID, sub.fill, pub, AbsoluteLocation{0, 0});
    pub->publishDone(getTrackEndedPublishDone(sub.requestID));
    co_return makeSubscribeOkResult(sub, AbsoluteLocation{0, 0});
  });
  // No fin, so the fill stream is still open when the cancel arrives.
  expectFillFetch([](Fetch fetch, auto fetchPub) -> TaskFetchResult {
    fetchPub->object(0, 0, 0, moxygen::test::makeBuf(100));
    co_return makeFetchOkResult(fetch, AbsoluteLocation{100, 100});
  });
  expectPublishDone();

  folly::coro::Baton objectReceived;
  EXPECT_CALL(*fetchCallback_, object(_, _, _, _, _, false, _)).WillOnce([&] {
    objectReceived.post();
    return folly::unit;
  });
  expectBeginFill();
  auto res = co_await clientSession_->subscribe(
      subscribeWithFill(
          kTestTrackName, /*joiningStart=*/1, /*fillPriority=*/129),
      subscribeCallback_);
  EXPECT_FALSE(res.hasError());
  co_await publishDone_;
  co_await objectReceived;

  auto dataStream = serverWt_->writeHandles.at(serverObjectStreamId());
  auto* dataWriteHandle =
      static_cast<proxygen::WebTransport::StreamWriteHandle*>(dataStream.get());
  std::optional<uint32_t> stopSendingCode;
  folly::CancellationCallback stopSendingCallback(
      dataWriteHandle->getCancelToken(), [&] {
        if (auto* exception = dataWriteHandle->exception()) {
          stopSendingCode = exception->error;
        }
      });

  EXPECT_CALL(*fetchCallback_, reset(ResetStreamErrorCode::CANCELLED));
  // The fill carries the subscribe's request ID.
  res.value()->cancelFill(res.value()->subscribeOk().requestID);
  EXPECT_EQ(
      stopSendingCode,
      toWireResetStreamErrorCode(
          ResetStreamErrorCode::CANCELLED, GetParam().serverVersion));

  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// Unsubscribing resets the subscription's open fill streams.
CO_TEST_P_X(Draft22Test, UnsubscribeResetsAnOpenFill) {
  co_await setupMoQSession();
  expectSubscribe([this](auto sub, auto pub) -> TaskSubscribeResult {
    serveFill(sub.requestID, sub.fill, pub, AbsoluteLocation{4, 0});
    co_return makeSubscribeOkResult(sub, AbsoluteLocation{4, 0});
  });
  // No fin, so the fill stream is still open when the unsubscribe arrives.
  expectFillFetch([](Fetch fetch, auto fetchPub) -> TaskFetchResult {
    fetchPub->object(0, 0, 0, moxygen::test::makeBuf(100));
    co_return makeFetchOkResult(fetch, AbsoluteLocation{100, 100});
  });
  folly::coro::Baton objectReceived;
  EXPECT_CALL(*fetchCallback_, object(_, _, _, _, _, false, _)).WillOnce([&] {
    objectReceived.post();
    return folly::unit;
  });
  EXPECT_CALL(*fetchCallback_, reset(_)).WillRepeatedly(testing::Return());
  EXPECT_CALL(*subscribeCallback_, publishDone(_))
      .WillRepeatedly(testing::Return(folly::unit));
  expectBeginFill();

  auto res = co_await clientSession_->subscribe(
      subscribeWithFill(kTestTrackName, /*joiningStart=*/1),
      subscribeCallback_);
  CO_ASSERT_TRUE(!res.hasError());
  co_await objectReceived;

  res.value()->unsubscribe();
  co_await rescheduleN(4);

  auto streamIt = serverWt_->writeHandles.find(serverObjectStreamId());
  CO_ASSERT_NE(streamIt, serverWt_->writeHandles.end());
  EXPECT_TRUE(streamIt->second->getWriteErr().has_value());
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// A paused SUBSCRIBE does not open a fill.
CO_TEST_P_X(Draft22Test, PausedSubscribeOpensNoFill) {
  co_await setupMoQSession();
  expectSubscribe([this](auto sub, auto pub) -> TaskSubscribeResult {
    serveFill(sub.requestID, sub.fill, pub, AbsoluteLocation{4, 0});
    co_return makeSubscribeOkResult(sub, AbsoluteLocation{4, 0});
  });
  // beginFill runs when the SUBSCRIBE is sent; pausing only stops the
  // publisher from serving the fill.
  EXPECT_CALL(*serverPublisher, fetch(_, _)).Times(0);
  EXPECT_CALL(*fetchCallback_, reset(_)).WillRepeatedly(testing::Return());
  EXPECT_CALL(*subscribeCallback_, publishDone(_))
      .WillRepeatedly(testing::Return(folly::unit));
  expectBeginFill();

  auto sub = subscribeWithFill(kTestTrackName, /*joiningStart=*/1);
  sub.forward = false;
  auto res = co_await clientSession_->subscribe(sub, subscribeCallback_);
  CO_ASSERT_TRUE(!res.hasError());
  co_await rescheduleN(4);
  EXPECT_EQ(serverWt_->writeHandles.count(serverObjectStreamId()), 0);
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// A failed SUBSCRIBE ends the fill it registered.
CO_TEST_P_X(Draft22Test, SubscribeErrorEndsTheFill) {
  co_await setupMoQSession();
  expectSubscribe(
      [](auto sub, auto) -> TaskSubscribeResult {
        co_return folly::makeUnexpected(
            SubscribeError{
                sub.requestID, SubscribeErrorCode::UNAUTHORIZED, "bad"});
      },
      MoQControlCodec::Direction::SERVER,
      SubscribeErrorCode::UNAUTHORIZED);
  EXPECT_CALL(
      *clientSubscriberStatsCallback_,
      onSubscribeError(SubscribeErrorCode::UNAUTHORIZED));
  EXPECT_CALL(*fetchCallback_, reset(ResetStreamErrorCode::CANCELLED));
  expectBeginFill();

  auto res = co_await clientSession_->subscribe(
      subscribeWithFill(kTestTrackName, /*joiningStart=*/1),
      subscribeCallback_);
  CO_ASSERT_TRUE(res.hasError());
  testing::Mock::VerifyAndClearExpectations(fetchCallback_.get());
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// beginFill opens each requested fill once, and nothing else.
CO_TEST_P_X(Draft22Test, BeginFillOpensEachRequestedFillOnce) {
  co_await setupMoQSession();
  expectSubscribe([](auto sub, auto pub) -> TaskSubscribeResult {
    EXPECT_TRUE(pub->beginFill(RequestID(sub.requestID.value + 2)).hasError());
    auto fill = pub->beginFill(sub.requestID);
    EXPECT_TRUE(fill.hasValue());
    EXPECT_TRUE(pub->beginFill(sub.requestID).hasError());
    if (fill) {
      fill.value()->endOfFetch();
    }
    co_return makeSubscribeOkResult(sub, AbsoluteLocation{4, 0});
  });
  folly::coro::Baton fillEnded;
  expectBeginFill();
  EXPECT_CALL(*subscribeCallback_, publishDone(_))
      .WillRepeatedly(testing::Return(folly::unit));
  EXPECT_CALL(*fetchCallback_, endOfFetch()).WillOnce([&] {
    fillEnded.post();
    return folly::unit;
  });

  auto res = co_await clientSession_->subscribe(
      subscribeWithFill(kTestTrackName, /*joiningStart=*/1),
      subscribeCallback_);
  CO_ASSERT_TRUE(!res.hasError());
  co_await fillEnded;
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// A fill cannot open after PUBLISH_DONE, which would not count it.
CO_TEST_P_X(Draft22Test, BeginFillRefusedAfterPublishDone) {
  co_await setupMoQSession();
  expectSubscribe([](auto sub, auto pub) -> TaskSubscribeResult {
    pub->publishDone(getTrackEndedPublishDone(sub.requestID));
    EXPECT_TRUE(pub->beginFill(sub.requestID).hasError());
    co_return makeSubscribeOkResult(sub, AbsoluteLocation{4, 0});
  });
  EXPECT_CALL(*fetchCallback_, reset(_)).WillRepeatedly(testing::Return());
  expectBeginFill();
  expectPublishDone();

  auto res = co_await clientSession_->subscribe(
      subscribeWithFill(kTestTrackName, /*joiningStart=*/1),
      subscribeCallback_);
  CO_ASSERT_TRUE(!res.hasError());
  co_await publishDone_;
  EXPECT_EQ(serverWt_->writeHandles.count(serverObjectStreamId()), 0);
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// A subscription paused by a REQUEST_UPDATE does not open a later fill.
CO_TEST_P_X(Draft22Test, FillOnAPausedSubscriptionOpensNoStream) {
  co_await setupMoQSession();
  std::shared_ptr<MockSubscriptionHandle> mockSubscriptionHandle;
  expectSubscribe(
      [&mockSubscriptionHandle](auto sub, auto /*pub*/) -> TaskSubscribeResult {
        mockSubscriptionHandle =
            makeSubscribeOkResult(sub, AbsoluteLocation{15, 20});
        co_return mockSubscriptionHandle;
      });
  EXPECT_CALL(*serverPublisher, fetch(_, _)).Times(0);
  EXPECT_CALL(*fetchCallback_, reset(_)).WillRepeatedly(testing::Return());
  EXPECT_CALL(*subscribeCallback_, beginFill(_))
      .WillRepeatedly([this](RequestID) {
        return folly::Expected<std::shared_ptr<FetchConsumer>, MoQPublishError>(
            fetchCallback_);
      });
  EXPECT_CALL(*subscribeCallback_, publishDone(_))
      .WillRepeatedly(testing::Return(folly::unit));
  EXPECT_CALL(*clientSubscriberStatsCallback_, onRequestUpdate())
      .Times(testing::AnyNumber());
  EXPECT_CALL(*serverPublisherStatsCallback_, onRequestUpdate())
      .Times(testing::AnyNumber());

  auto res = co_await clientSession_->subscribe(
      getSubscribe(kTestTrackName), subscribeCallback_);
  CO_ASSERT_TRUE(!res.hasError());
  auto subscribeHandle = res.value();
  CO_ASSERT_NE(mockSubscriptionHandle, nullptr);
  EXPECT_CALL(*mockSubscriptionHandle, requestUpdateCalled)
      .WillRepeatedly([](const auto&) {});
  EXPECT_CALL(*mockSubscriptionHandle, requestUpdateResult)
      .WillRepeatedly(testing::Return(RequestOk{.requestID = RequestID(0)}));

  RequestUpdate pause;
  pause.existingRequestID = subscribeHandle->subscribeOk().requestID;
  pause.forward = false;
  EXPECT_FALSE((co_await subscribeHandle->requestUpdate(pause)).hasError());

  RequestUpdate askFill;
  askFill.existingRequestID = subscribeHandle->subscribeOk().requestID;
  askFill.fill =
      FillParameters{LocationFilter::absoluteStart({10, 0}), {}, {}, {}};
  EXPECT_FALSE((co_await subscribeHandle->requestUpdate(askFill)).hasError());
  co_await rescheduleN(4);
  EXPECT_EQ(serverWt_->writeHandles.count(serverObjectStreamId()), 0);
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// A reset fill ends only its own stream; the subscription keeps delivering.
CO_TEST_P_X(Draft22Test, FillResetLeavesTheSubscriptionAlive) {
  co_await setupMoQSession();
  std::shared_ptr<TrackConsumer> trackConsumer;
  expectSubscribe(
      [this, &trackConsumer](auto sub, auto pub) -> TaskSubscribeResult {
        trackConsumer = pub;
        serveFill(sub.requestID, sub.fill, pub, AbsoluteLocation{4, 0});
        co_return makeSubscribeOkResult(sub, AbsoluteLocation{4, 0});
      });
  folly::coro::Baton fetchCalled;
  EXPECT_CALL(*serverPublisher, fetch(_, _))
      .WillOnce([&](Fetch fetch, auto) -> TaskFetchResult {
        fetchCalled.post();
        co_return folly::makeUnexpected(
            FetchError{
                fetch.requestID,
                FetchErrorCode::INTERNAL_ERROR,
                "cannot serve"});
      });
  EXPECT_CALL(*fetchCallback_, reset(_)).WillRepeatedly(testing::Return());
  expectBeginFill();
  expectPublishDone();

  auto res = co_await clientSession_->subscribe(
      subscribeWithFill(kTestTrackName, /*joiningStart=*/1),
      subscribeCallback_);
  CO_ASSERT_TRUE(!res.hasError());
  co_await fetchCalled;
  co_await rescheduleN(4);

  // The fill stream was opened and reset.
  auto streamIt = serverWt_->writeHandles.find(serverObjectStreamId());
  CO_ASSERT_NE(streamIt, serverWt_->writeHandles.end());
  EXPECT_TRUE(streamIt->second->getWriteErr().has_value());

  // The subscription still delivers after its fill died.
  folly::coro::Baton datagramReceived;
  EXPECT_CALL(*subscribeCallback_, datagram(_, _, _)).WillOnce([&] {
    datagramReceived.post();
    return folly::unit;
  });
  trackConsumer->datagram(
      ObjectHeader(5, 0, 0, 0, 11), folly::IOBuf::copyBuffer("hello world"));
  co_await datagramReceived;

  trackConsumer->publishDone(
      getTrackEndedPublishDone(res.value()->subscribeOk().requestID));
  co_await publishDone_;
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// Draft 22 counts a fill stream in PUBLISH_DONE's Stream Count.
CO_TEST_P_X(Draft22Test, PublishDoneStreamCountIncludesTheFill) {
  co_await setupMoQSession();
  std::shared_ptr<TrackConsumer> trackConsumer;
  expectSubscribe(
      [this, &trackConsumer](auto sub, auto pub) -> TaskSubscribeResult {
        trackConsumer = pub;
        serveFill(sub.requestID, sub.fill, pub, AbsoluteLocation{4, 0});
        co_return makeSubscribeOkResult(sub, AbsoluteLocation{4, 0});
      });
  expectFillFetch([](Fetch fetch, auto fetchPub) -> TaskFetchResult {
    fetchPub->object(
        /*groupID=*/3,
        /*subgroupID=*/0,
        /*objectID=*/0,
        moxygen::test::makeBuf(100),
        noExtensions(),
        /*finFetch=*/true);
    co_return makeFetchOkResult(fetch, AbsoluteLocation{4, 0});
  });
  folly::coro::Baton fillObject;
  EXPECT_CALL(*fetchCallback_, object(3, 0, 0, _, _, true, _)).WillOnce([&] {
    fillObject.post();
    return folly::unit;
  });
  expectBeginFill();

  uint64_t observedStreamCount = 0;
  folly::coro::Baton donePosted;
  EXPECT_CALL(*subscribeCallback_, publishDone(_))
      .WillOnce([&](const PublishDone& done) {
        observedStreamCount = done.streamCount;
        donePosted.post();
        return folly::unit;
      });
  EXPECT_CALL(*serverPublisherStatsCallback_, onPublishDone(_));
  EXPECT_CALL(*serverPublisherStatsCallback_, onSubscriptionEnd());
  EXPECT_CALL(*clientSubscriberStatsCallback_, onPublishDone(_));
  EXPECT_CALL(*clientSubscriberStatsCallback_, onSubscriptionEnd());

  auto res = co_await clientSession_->subscribe(
      subscribeWithFill(kTestTrackName, /*joiningStart=*/1),
      subscribeCallback_);
  CO_ASSERT_TRUE(!res.hasError());
  co_await fillObject;

  trackConsumer->publishDone(
      getTrackEndedPublishDone(res.value()->subscribeOk().requestID));
  co_await donePosted;

  // The fill stream is the only stream this subscription opened.
  EXPECT_EQ(observedStreamCount, 1);
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// The fill stream can reach the subscriber before the SUBSCRIBE_OK on the
// request stream, and the fill is still delivered.
CO_TEST_P_X(Draft22Test, FillArrivesBeforeSubscribeOk) {
  co_await setupMoQSession();
  EXPECT_CALL(*serverPublisherStatsCallback_, onFetchBegin()).Times(0);
  EXPECT_CALL(*serverPublisherStatsCallback_, onFetchEnd()).Times(0);
  EXPECT_CALL(*clientSubscriberStatsCallback_, onFetchBegin()).Times(0);
  EXPECT_CALL(*clientSubscriberStatsCallback_, onFetchEnd()).Times(0);
  std::shared_ptr<proxygen::test::FakeStreamHandle> subscribeReplyStream;
  expectSubscribe([&](auto sub, auto pub) -> TaskSubscribeResult {
    // The client sent the SUBSCRIBE on its first bidi stream.
    subscribeReplyStream = serverWt_->writeHandles.at(0);
    subscribeReplyStream->setImmediateDelivery(false);
    serveFill(sub.requestID, sub.fill, pub, AbsoluteLocation{4, 0});
    co_return makeSubscribeOkResult(sub, AbsoluteLocation{4, 0});
  });
  expectFillFetch([](Fetch fetch, auto fetchPub) -> TaskFetchResult {
    fetchPub->object(
        /*groupID=*/3,
        /*subgroupID=*/0,
        /*objectID=*/0,
        moxygen::test::makeBuf(100),
        noExtensions(),
        /*finFetch=*/true);
    co_return makeFetchOkResult(fetch, AbsoluteLocation{4, 0});
  });
  folly::coro::Baton fillObject;
  EXPECT_CALL(*fetchCallback_, object(3, 0, 0, _, _, true, _)).WillOnce([&] {
    fillObject.post();
    return folly::unit;
  });
  expectBeginFill();
  EXPECT_CALL(*subscribeCallback_, publishDone(_))
      .WillRepeatedly(testing::Return(folly::unit));

  bool subscribeReplied = false;
  auto subscribe =
      folly::coro::co_withExecutor(
          &eventBase_,
          folly::coro::co_invoke(
              [&]() -> folly::coro::movable_task<Publisher::SubscribeResult> {
                auto res = co_await clientSession_->subscribe(
                    subscribeWithFill(kTestTrackName, /*joiningStart=*/1),
                    subscribeCallback_);
                subscribeReplied = true;
                co_return res;
              }))
          .start();
  co_await fillObject;
  EXPECT_FALSE(subscribeReplied);

  subscribeReplyStream->setImmediateDelivery(true);
  subscribeReplyStream->deliverInflightData();
  auto res = co_await std::move(subscribe);
  EXPECT_FALSE(res.hasError());
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// A fill inherits the subscription's priority and authorization, except where
// FILL_PARAMETERS override them. Without its own group order a fill is
// ascending.
TEST(MakeFillFetch, InheritsTheSubscription) {
  TrackRequestParameters params{FrameType::SUBSCRIBE};
  params.insertParam(Parameter(
      folly::to_underlying(TrackRequestParamKey::AUTHORIZATION_TOKEN),
      AuthToken{0, "subscription-secret", true}));
  const auto filter = LocationFilter::absoluteStart({2, 0});
  const AbsoluteLocation largest{4, 0};

  auto fetch = makeFillFetch(
      kTestTrackName,
      RequestID(7),
      filter,
      FillParameters{},
      largest,
      /*priority=*/64,
      params);
  ASSERT_TRUE(fetch.has_value());
  EXPECT_EQ(fetch->requestID, RequestID(7));
  EXPECT_EQ(fetch->priority, 64);
  EXPECT_EQ(fetch->groupOrder, GroupOrder::OldestFirst);
  EXPECT_EQ(
      std::get<StandaloneFetch>(fetch->args).start, (AbsoluteLocation{2, 0}));
  ASSERT_EQ(fetch->params.size(), 1);
  EXPECT_EQ(fetch->params.at(0).asAuthToken.tokenValue, "subscription-secret");

  auto overridden = makeFillFetch(
      kTestTrackName,
      RequestID(7),
      filter,
      FillParameters{
          LocationFilter::absoluteStart({3, 0}),
          8,
          GroupOrder::NewestFirst,
          {}},
      largest,
      /*priority=*/64,
      params);
  ASSERT_TRUE(overridden.has_value());
  EXPECT_EQ(overridden->priority, 8);
  EXPECT_EQ(overridden->groupOrder, GroupOrder::NewestFirst);
  EXPECT_EQ(
      std::get<StandaloneFetch>(overridden->args).start,
      (AbsoluteLocation{3, 0}));
}

// With no Largest, or a range past it, there is nothing to fill.
TEST(MakeFillFetch, NothingToFill) {
  const TrackRequestParameters params{FrameType::SUBSCRIBE};
  EXPECT_FALSE(makeFillFetch(
                   kTestTrackName,
                   RequestID(7),
                   LocationFilter::absoluteStart({0, 0}),
                   FillParameters{},
                   std::nullopt,
                   kDefaultPriority,
                   params)
                   .has_value());
  EXPECT_FALSE(makeFillFetch(
                   kTestTrackName,
                   RequestID(7),
                   LocationFilter::absoluteStart({9, 0}),
                   FillParameters{},
                   AbsoluteLocation{4, 0},
                   kDefaultPriority,
                   params)
                   .has_value());
}

// Regression: FETCH publishers live in pubTracks_ but never fire
// onSubscriptionBegin, so session close must not decrement the active gauge.
CO_TEST_P_X(MoQSessionTest, NoSubscriptionEndForInFlightFetchAtClose) {
  co_await setupMoQSession();
  EXPECT_CALL(*serverPublisherStatsCallback_, onFetchBegin()).Times(0);
  EXPECT_CALL(*serverPublisherStatsCallback_, onFetchEnd()).Times(0);
  EXPECT_CALL(*clientSubscriberStatsCallback_, onFetchBegin()).Times(0);
  EXPECT_CALL(*clientSubscriberStatsCallback_, onFetchEnd()).Times(0);

  folly::coro::Baton serverSawFetch;
  folly::coro::Baton releaseHandler;
  EXPECT_CALL(*serverPublisher, fetch(_, _))
      .WillOnce([&](Fetch fetch, auto /*pub*/) -> TaskFetchResult {
        serverSawFetch.post();
        co_await releaseHandler;
        co_return makeFetchOkResult(fetch, AbsoluteLocation{0, 0});
      });

  EXPECT_CALL(*serverPublisherStatsCallback_, onSubscriptionBegin()).Times(0);
  EXPECT_CALL(*serverPublisherStatsCallback_, onSubscriptionEnd()).Times(0);

  folly::coro::Baton fetchReturned;
  folly::coro::co_withExecutor(
      MoQExecutor_.get(),
      folly::coro::co_invoke([&]() -> folly::coro::movable_task<void> {
        co_await clientSession_->fetch(
            getFetch({0, 0}, {0, 1}), fetchCallback_);
        fetchReturned.post();
      }))
      .start();

  // The FetchPublisherImpl is in the server's pubTracks_ and stays there:
  // the handler never returns, so neither fetchOk nor fetchError fires.
  co_await serverSawFetch;
  serverSession_->close(SessionCloseErrorCode::NO_ERROR);
  releaseHandler.post();
  // The detached coro captures test locals by reference; it must finish first.
  co_await fetchReturned;
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// A fetch whose caller is cancelled before FETCH_OK must reset and release its
// consumer, and call fetchCancel() on the publisher's handle.
CO_TEST_P_X(MoQSessionTest, FetchCallerCancelledBeforeFetchOk) {
  co_await setupMoQSession();
  EXPECT_CALL(*serverPublisherStatsCallback_, onFetchBegin()).Times(0);
  EXPECT_CALL(*serverPublisherStatsCallback_, onFetchEnd()).Times(0);
  EXPECT_CALL(*clientSubscriberStatsCallback_, onFetchBegin()).Times(0);
  EXPECT_CALL(*clientSubscriberStatsCallback_, onFetchEnd()).Times(0);

  folly::coro::Baton serverSawFetch;
  folly::coro::Baton releaseHandler;
  bool serverSawFetchCancel = false;
  std::shared_ptr<MockFetchHandle> serverHandle;
  EXPECT_CALL(*serverPublisher, fetch(_, _))
      .WillOnce([&](Fetch fetch, auto /*pub*/) -> TaskFetchResult {
        serverSawFetch.post();
        co_await releaseHandler;
        serverHandle = makeFetchOkResult(fetch, AbsoluteLocation{0, 0});
        EXPECT_CALL(*serverHandle, fetchCancel(testing::_)).WillRepeatedly([&] {
          serverSawFetchCancel = true;
        });
        co_return serverHandle;
      });

  auto consumer = std::make_shared<testing::StrictMock<MockFetchConsumer>>();
  EXPECT_CALL(*consumer, reset(ResetStreamErrorCode::CANCELLED));
  std::weak_ptr<FetchConsumer> weakConsumer = consumer;
  folly::CancellationSource cancelSource;
  auto fetchFut = folly::coro::co_withExecutor(
                      &eventBase_,
                      folly::coro::co_withCancellation(
                          cancelSource.getToken(),
                          clientSession_->fetch(
                              getFetch({0, 0}, {0, 1}), std::move(consumer))))
                      .start()
                      .via(&eventBase_);
  co_await serverSawFetch;

  cancelSource.requestCancellation();
  EXPECT_THROW(co_await std::move(fetchFut), folly::OperationCancelled);
  releaseHandler.post();
  co_await folly::coro::sleep(std::chrono::milliseconds(200));

  EXPECT_TRUE(weakConsumer.expired());
  EXPECT_TRUE(serverSawFetchCancel);
  if (serverHandle) {
    testing::Mock::VerifyAndClearExpectations(serverHandle.get());
  }
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(MoQSessionTest, FetchCallerCancelledBeforeRequestTimeout) {
  co_await setupMoQSession();
  MoQSettings moqSettings;
  moqSettings.requestTimeout = std::chrono::milliseconds(100);
  clientSession_->setMoqSettings(moqSettings);

  folly::coro::Baton serverSawFetch;
  folly::coro::Baton releaseHandler;
  std::shared_ptr<MockFetchHandle> serverHandle;
  EXPECT_CALL(*serverPublisher, fetch(_, _))
      .WillOnce([&](Fetch fetch, auto /*pub*/) -> TaskFetchResult {
        serverSawFetch.post();
        co_await releaseHandler;
        serverHandle = makeFetchOkResult(fetch, AbsoluteLocation{0, 0});
        EXPECT_CALL(*serverHandle, fetchCancel(testing::_))
            .Times(testing::AnyNumber());
        co_return serverHandle;
      });

  auto consumer = std::make_shared<testing::StrictMock<MockFetchConsumer>>();
  EXPECT_CALL(*consumer, reset(ResetStreamErrorCode::CANCELLED));
  folly::CancellationSource cancelSource;
  auto fetchFut = folly::coro::co_withExecutor(
                      &eventBase_,
                      folly::coro::co_withCancellation(
                          cancelSource.getToken(),
                          clientSession_->fetch(
                              getFetch({0, 0}, {0, 1}), std::move(consumer))))
                      .start()
                      .via(&eventBase_);
  co_await serverSawFetch;

  // The caller's cancellation, not the armed deadline, ends the request.
  cancelSource.requestCancellation();
  EXPECT_THROW(co_await std::move(fetchFut), folly::OperationCancelled);
  co_await folly::coro::sleep(std::chrono::milliseconds(200));
  releaseHandler.post();
  co_await folly::coro::sleep(std::chrono::milliseconds(50));

  EXPECT_FALSE(clientSession_->isClosed());
  if (serverHandle) {
    testing::Mock::VerifyAndClearExpectations(serverHandle.get());
  }
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(MoQSessionTest, FetchTimesOutBeforeFetchOk) {
  co_await setupMoQSession();
  int publisherBegins = 0;
  int publisherEnds = 0;
  EXPECT_CALL(*serverPublisherStatsCallback_, onFetchBegin())
      .Times(testing::AtMost(1))
      .WillOnce([&] { ++publisherBegins; });
  EXPECT_CALL(*serverPublisherStatsCallback_, onFetchEnd())
      .Times(testing::AtMost(1))
      .WillOnce([&] {
        ++publisherEnds;
        EXPECT_LE(publisherEnds, publisherBegins);
      });
  EXPECT_CALL(*clientSubscriberStatsCallback_, onFetchBegin()).Times(0);
  EXPECT_CALL(*clientSubscriberStatsCallback_, onFetchEnd()).Times(0);
  MoQSettings moqSettings;
  moqSettings.requestTimeout = std::chrono::milliseconds(50);
  clientSession_->setMoqSettings(moqSettings);

  folly::coro::Baton releaseHandler;
  bool serverSawFetchCancel = false;
  std::shared_ptr<MockFetchHandle> serverHandle;
  EXPECT_CALL(*serverPublisher, fetch(_, _))
      .WillOnce([&](Fetch fetch, auto /*pub*/) -> TaskFetchResult {
        co_await releaseHandler;
        serverHandle = makeFetchOkResult(fetch, AbsoluteLocation{0, 0});
        EXPECT_CALL(*serverHandle, fetchCancel(testing::_)).WillRepeatedly([&] {
          serverSawFetchCancel = true;
        });
        co_return serverHandle;
      });
  EXPECT_CALL(
      *clientSubscriberStatsCallback_, onFetchError(FetchErrorCode::TIMEOUT));
  auto consumer = std::make_shared<testing::StrictMock<MockFetchConsumer>>();
  std::weak_ptr<FetchConsumer> weakConsumer = consumer;

  auto res = co_await clientSession_->fetch(
      getFetch({0, 0}, {0, 1}), std::move(consumer));
  EXPECT_TRUE(res.hasError());
  if (res.hasError()) {
    EXPECT_EQ(res.error().errorCode, FetchErrorCode::TIMEOUT);
  }
  releaseHandler.post();
  co_await folly::coro::sleep(std::chrono::milliseconds(200));

  EXPECT_TRUE(weakConsumer.expired());
  EXPECT_TRUE(serverSawFetchCancel);
  EXPECT_EQ(publisherEnds, publisherBegins);
  EXPECT_FALSE(clientSession_->isClosed());
  if (serverHandle) {
    testing::Mock::VerifyAndClearExpectations(serverHandle.get());
  }
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(MoQSessionTest, FetchThatStallsAfterFetchOkIsReset) {
  co_await setupMoQSession();
  EXPECT_CALL(*serverPublisherStatsCallback_, onFetchBegin()).Times(1);
  EXPECT_CALL(*serverPublisherStatsCallback_, onFetchEnd()).Times(1);
  EXPECT_CALL(*clientSubscriberStatsCallback_, onFetchBegin()).Times(1);
  EXPECT_CALL(*clientSubscriberStatsCallback_, onFetchEnd()).Times(1);
  MoQSettings moqSettings;
  moqSettings.requestTimeout = std::chrono::milliseconds(100);
  clientSession_->setMoqSettings(moqSettings);

  bool serverSawFetchCancel = false;
  std::shared_ptr<FetchConsumer> serverPub;
  std::shared_ptr<MockFetchHandle> serverHandle;
  EXPECT_CALL(*serverPublisher, fetch(_, _))
      .WillOnce([&](Fetch fetch, auto pub) -> TaskFetchResult {
        serverPub = std::move(pub);
        serverHandle = makeFetchOkResult(fetch, AbsoluteLocation{0, 0});
        EXPECT_CALL(*serverHandle, fetchCancel(testing::_)).WillRepeatedly([&] {
          serverSawFetchCancel = true;
        });
        co_return serverHandle;
      });
  expectFetchSuccess();
  EXPECT_CALL(*clientSubscriberStatsCallback_, recordFetchLatency(_));
  bool consumerReset = false;
  auto consumer = std::make_shared<testing::StrictMock<MockFetchConsumer>>();
  EXPECT_CALL(*consumer, reset(ResetStreamErrorCode::DELIVERY_TIMEOUT))
      .WillOnce([&] { consumerReset = true; });

  auto res = co_await clientSession_->fetch(
      getFetch({0, 0}, {0, 1}), std::move(consumer));
  EXPECT_TRUE(res.hasValue());
  co_await folly::coro::sleep(std::chrono::milliseconds(400));

  EXPECT_TRUE(consumerReset);
  EXPECT_TRUE(serverSawFetchCancel);
  EXPECT_FALSE(clientSession_->isClosed());
  if (serverHandle) {
    testing::Mock::VerifyAndClearExpectations(serverHandle.get());
  }
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

CO_TEST_P_X(MoQSessionTest, FetchWhoseDataKeepsArrivingIsNotReset) {
  co_await setupMoQSession();
  MoQSettings moqSettings;
  moqSettings.requestTimeout = std::chrono::milliseconds(500);
  clientSession_->setMoqSettings(moqSettings);

  constexpr uint64_t kObjects = 30;
  std::shared_ptr<FetchConsumer> serverPub;
  expectFetch([&serverPub](Fetch fetch, auto pub) -> TaskFetchResult {
    serverPub = std::move(pub);
    co_return makeFetchOkResult(fetch, AbsoluteLocation{0, kObjects - 1});
  });
  expectFetchSuccess();
  EXPECT_CALL(*clientSubscriberStatsCallback_, recordFetchLatency(_));
  EXPECT_CALL(*fetchCallback_, object(0, 0, _, _, _, _, _))
      .Times(kObjects)
      .WillRepeatedly(testing::Return(folly::unit));

  auto res = co_await clientSession_->fetch(
      getFetch({0, 0}, {0, kObjects}), fetchCallback_);
  EXPECT_TRUE(res.hasValue());
  for (uint64_t objectID = 0; objectID < kObjects; ++objectID) {
    co_await folly::coro::sleep(std::chrono::milliseconds(20));
    serverPub->object(
        0,
        0,
        objectID,
        moxygen::test::makeBuf(10),
        noExtensions(),
        /*finFetch=*/objectID == kObjects - 1);
  }
  co_await folly::coro::sleep(std::chrono::milliseconds(600));

  EXPECT_FALSE(clientSession_->isClosed());
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// The consumer stays BLOCKED for longer than the stall timeout while the last
// object waits in the stream. The fetch must finish, not time out.
CO_TEST_P_X(MoQSessionTest, FetchConsumerBlockedLongerThanStallTimeout) {
  co_await setupMoQSession();
  MoQSettings moqSettings;
  moqSettings.requestTimeout = std::chrono::milliseconds(100);
  clientSession_->setMoqSettings(moqSettings);

  std::shared_ptr<FetchConsumer> serverPub;
  expectFetch([&serverPub](Fetch fetch, auto pub) -> TaskFetchResult {
    serverPub = std::move(pub);
    co_return makeFetchOkResult(fetch, AbsoluteLocation{0, 1});
  });
  expectFetchSuccess();
  EXPECT_CALL(*clientSubscriberStatsCallback_, recordFetchLatency(_));

  EXPECT_CALL(*fetchCallback_, object(0, 0, 0, _, _, false, _)).WillOnce([] {
    return folly::makeUnexpected(
        MoQPublishError(MoQPublishError::BLOCKED, "test blocked"));
  });
  folly::Promise<uint64_t> readyPromise;
  folly::coro::Baton blockedBaton;
  EXPECT_CALL(*fetchCallback_, awaitReadyToConsume()).WillOnce([&] {
    auto [promise, future] = folly::makePromiseContract<uint64_t>();
    readyPromise = std::move(promise);
    blockedBaton.post();
    return std::move(future);
  });
  folly::coro::Baton lastObjectBaton;
  EXPECT_CALL(*fetchCallback_, object(0, 0, 1, _, _, true, _)).WillOnce([&] {
    lastObjectBaton.post();
    return folly::unit;
  });

  auto res =
      co_await clientSession_->fetch(getFetch({0, 0}, {0, 2}), fetchCallback_);
  CO_ASSERT_FALSE(res.hasError());
  serverPub->object(
      0, 0, 0, moxygen::test::makeBuf(10), noExtensions(), /*finFetch=*/false);
  co_await blockedBaton;
  serverPub->object(
      0, 0, 1, moxygen::test::makeBuf(10), noExtensions(), /*finFetch=*/true);
  co_await folly::coro::sleep(std::chrono::milliseconds(400));

  readyPromise.setValue(0);
  co_await lastObjectBaton;
  EXPECT_FALSE(clientSession_->isClosed());
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// Fetch Y's caller is cancelled from inside subscribe X's SUBSCRIBE_OK
// processing while Y's FETCH_OK is already queued behind it. Y's FETCH_OK is
// then processed before Y's coroutine resumes. The cancellation must still end
// Y at the peer and reset Y's consumer.
CO_TEST_P_X(MoQSessionTest, FetchCancelledWhileFetchOkQueued) {
  co_await setupMoQSession();

  folly::coro::Baton serverSawX;
  folly::coro::Baton serverSawY;
  folly::coro::Baton releaseX;
  folly::coro::Baton releaseY;
  std::shared_ptr<MockFetchHandle> serverHandleY;
  bool serverSawFetchCancelY = false;
  EXPECT_CALL(*serverPublisher, subscribe(_, _))
      .WillOnce([&](auto sub, auto /*pub*/) -> TaskSubscribeResult {
        serverSawX.post();
        co_await releaseX;
        auto handle = makeSubscribeOkResult(sub);
        EXPECT_CALL(*handle, unsubscribe(testing::_))
            .Times(testing::AnyNumber());
        co_return handle;
      });
  EXPECT_CALL(*serverPublisher, fetch(_, _))
      .WillOnce([&](Fetch fetch, auto /*pub*/) -> TaskFetchResult {
        serverSawY.post();
        co_await releaseY;
        serverHandleY = makeFetchOkResult(fetch, AbsoluteLocation{0, 0});
        EXPECT_CALL(*serverHandleY, fetchCancel(testing::_))
            .WillRepeatedly([&] { serverSawFetchCancelY = true; });
        co_return serverHandleY;
      });

  std::string trace;
  folly::CancellationSource cancelY;
  bool yCallerResumed = false;
  bool cancelledWithYOkSent = false;
  auto consumerX = std::make_shared<testing::NiceMock<MockTrackConsumer>>();
  ON_CALL(*consumerX, setTrackAlias(_)).WillByDefault([&](TrackAlias) {
    // The server writes FETCH_OK right after its handler returns.
    cancelledWithYOkSent = serverHandleY != nullptr && !yCallerResumed;
    trace += folly::to<std::string>(
        "[X SUBSCRIBE_OK: Y OK sent=",
        serverHandleY != nullptr,
        ", cancel Y] ");
    cancelY.requestCancellation();
    return folly::Expected<folly::Unit, MoQPublishError>(folly::unit);
  });
  ON_CALL(*consumerX, publishDone(_))
      .WillByDefault(
          testing::Return(
              folly::Expected<folly::Unit, MoQPublishError>(folly::unit)));
  auto consumerY = std::make_shared<testing::StrictMock<MockFetchConsumer>>();
  EXPECT_CALL(*consumerY, reset(ResetStreamErrorCode::CANCELLED));

  auto subscribeX =
      folly::coro::co_withExecutor(
          &eventBase_,
          clientSession_->subscribe(getSubscribe(kTestTrackName), consumerX))
          .start()
          .via(&eventBase_);
  auto fetchY =
      folly::coro::co_withExecutor(
          &eventBase_,
          folly::coro::co_withCancellation(
              cancelY.getToken(),
              folly::coro::co_invoke(
                  [&]() -> folly::coro::movable_task<Publisher::FetchResult> {
                    auto res =
                        co_await folly::coro::co_awaitTry(clientSession_->fetch(
                            getFetch({0, 0}, {0, 1}), consumerY));
                    yCallerResumed = true;
                    trace += "[Y caller resumed] ";
                    co_return std::move(res).value();
                  })))
          .start()
          .via(&eventBase_);
  co_await serverSawX;
  co_await serverSawY;

  // Both handlers resume, in this order, before the client reads either reply.
  releaseX.post();
  releaseY.post();
  auto resultX = co_await folly::coro::co_awaitTry(std::move(subscribeX));
  EXPECT_TRUE(resultX.hasValue() && resultX->hasValue());
  auto resultY = co_await folly::coro::co_awaitTry(std::move(fetchY));
  EXPECT_TRUE(resultY.hasException<folly::OperationCancelled>()) << trace;
  EXPECT_TRUE(cancelledWithYOkSent) << trace;
  co_await folly::coro::sleep(std::chrono::milliseconds(200));

  EXPECT_TRUE(serverSawFetchCancelY) << trace;
  if (serverHandleY) {
    testing::Mock::VerifyAndClearExpectations(serverHandleY.get());
  }
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// Test that when a fetch consumer returns BLOCKED from object(), the read loop
// pauses and co_awaits the consumer's awaitReadyToConsume() future, then
// resumes delivering remaining objects.
CO_TEST_P_X(MoQSessionTest, FetchConsumerBlocked) {
  co_await setupMoQSession();
  expectFetch([](Fetch fetch, auto fetchPub) -> TaskFetchResult {
    EXPECT_EQ(fetch.fullTrackName, kTestTrackName);
    fetchPub->object(
        /*groupID=*/0,
        /*subgroupID=*/0,
        /*objectID=*/0,
        moxygen::test::makeBuf(10),
        noExtensions(),
        /*finFetch=*/false);
    fetchPub->object(
        /*groupID=*/0,
        /*subgroupID=*/0,
        /*objectID=*/1,
        moxygen::test::makeBuf(10),
        noExtensions(),
        /*finFetch=*/true);
    co_return makeFetchOkResult(fetch, AbsoluteLocation{100, 100});
  });

  // First object returns BLOCKED
  folly::Promise<uint64_t> readyPromise;
  folly::coro::Baton blockedBaton;
  EXPECT_CALL(
      *fetchCallback_, object(0, 0, 0, HasChainDataLengthOf(10), _, false, _))
      .WillOnce([&] {
        return folly::makeUnexpected(
            MoQPublishError(MoQPublishError::BLOCKED, "test blocked"));
      });
  // The read loop should call awaitReadyToConsume() when BLOCKED
  EXPECT_CALL(*fetchCallback_, awaitReadyToConsume()).WillOnce([&] {
    auto [promise, future] = folly::makePromiseContract<uint64_t>();
    readyPromise = std::move(promise);
    blockedBaton.post();
    return std::move(future);
  });
  // After unblock, the codec re-enters and delivers the second object.
  // The first object was already consumed (BLOCKED means "slow down after
  // this").
  folly::coro::Baton baton;
  EXPECT_CALL(
      *fetchCallback_, object(0, 0, 1, HasChainDataLengthOf(10), _, true, _))
      .WillOnce([&] {
        baton.post();
        return folly::unit;
      });

  expectFetchSuccess();
  EXPECT_CALL(*clientSubscriberStatsCallback_, recordFetchLatency(_));
  auto res =
      co_await clientSession_->fetch(getFetch({0, 0}, {0, 2}), fetchCallback_);
  EXPECT_FALSE(res.hasError());

  // Wait for the read loop to hit BLOCKED and call awaitReadyToConsume
  co_await blockedBaton;

  // Unblock the consumer — read loop should resume
  readyPromise.setValue(0);
  co_await baton;
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// Test that when a fetch consumer returns BLOCKED and then the session is
// closed, the await is cancelled and reset() is delivered.
CO_TEST_P_X(MoQSessionTest, FetchConsumerBlockedThenSessionClose) {
  co_await setupMoQSession();
  std::shared_ptr<FetchConsumer> fetchPub;
  expectFetch([&fetchPub](Fetch fetch, auto inFetchPub) -> TaskFetchResult {
    EXPECT_EQ(fetch.fullTrackName, kTestTrackName);
    fetchPub = std::move(inFetchPub);
    co_return makeFetchOkResult(fetch, AbsoluteLocation{100, 100});
  });

  // First object returns BLOCKED
  folly::Promise<uint64_t> readyPromise;
  folly::coro::Baton blockedBaton;
  EXPECT_CALL(
      *fetchCallback_, object(0, 0, 0, HasChainDataLengthOf(10), _, false, _))
      .WillOnce([&] {
        return folly::makeUnexpected(
            MoQPublishError(MoQPublishError::BLOCKED, "test blocked"));
      });
  EXPECT_CALL(*fetchCallback_, awaitReadyToConsume()).WillOnce([&] {
    auto [promise, future] = folly::makePromiseContract<uint64_t>();
    readyPromise = std::move(promise);
    blockedBaton.post();
    return std::move(future);
  });
  expectFetchSuccess();
  EXPECT_CALL(*clientSubscriberStatsCallback_, recordFetchLatency(_));
  auto res =
      co_await clientSession_->fetch(getFetch({0, 0}, {0, 2}), fetchCallback_);
  EXPECT_FALSE(res.hasError());
  XCHECK(fetchPub);

  // Server sends first object
  fetchPub->object(
      /*groupID=*/0,
      /*subgroupID=*/0,
      /*objectID=*/0,
      moxygen::test::makeBuf(10),
      noExtensions(),
      /*finFetch=*/false);

  // Wait for the read loop to hit BLOCKED and call awaitReadyToConsume
  co_await blockedBaton;

  // Close the session — this cancels the cancellationSource_ token which
  // is part of the mergedToken, cancelling the fetch await
  folly::coro::Baton resetBaton;
  EXPECT_CALL(*fetchCallback_, reset(ResetStreamErrorCode::SESSION_CLOSED))
      .WillOnce([&] { resetBaton.post(); });
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
  co_await resetBaton;
}

// Test that closing the session ends a read loop that is waiting on a fetch
// consumer's readiness future, even if that future never completes.
CO_TEST_P_X(MoQSessionTest, FetchConsumerBlockedSessionCloseExitsReadLoop) {
  co_await setupMoQSession();
  EXPECT_CALL(*serverPublisherStatsCallback_, onFetchBegin()).Times(1);
  EXPECT_CALL(*serverPublisherStatsCallback_, onFetchEnd()).Times(1);
  EXPECT_CALL(*clientSubscriberStatsCallback_, onFetchBegin()).Times(1);
  EXPECT_CALL(*clientSubscriberStatsCallback_, onFetchEnd()).Times(1);
  std::shared_ptr<FetchConsumer> fetchPub;
  expectFetch([&fetchPub](Fetch fetch, auto inFetchPub) -> TaskFetchResult {
    fetchPub = std::move(inFetchPub);
    co_return makeFetchOkResult(fetch, AbsoluteLocation{100, 100});
  });

  folly::Promise<uint64_t> readyPromise;
  folly::coro::Baton blockedBaton;
  EXPECT_CALL(
      *fetchCallback_, object(0, 0, 0, HasChainDataLengthOf(10), _, false, _))
      .WillOnce([&] {
        return folly::makeUnexpected(
            MoQPublishError(MoQPublishError::BLOCKED, "test blocked"));
      });
  EXPECT_CALL(*fetchCallback_, awaitReadyToConsume()).WillOnce([&] {
    auto [promise, future] = folly::makePromiseContract<uint64_t>();
    readyPromise = std::move(promise);
    blockedBaton.post();
    return std::move(future);
  });
  expectFetchSuccess();
  EXPECT_CALL(*clientSubscriberStatsCallback_, recordFetchLatency(_));
  auto res =
      co_await clientSession_->fetch(getFetch({0, 0}, {0, 2}), fetchCallback_);
  EXPECT_FALSE(res.hasError());
  XCHECK(fetchPub);

  fetchPub->object(
      /*groupID=*/0,
      /*subgroupID=*/0,
      /*objectID=*/0,
      moxygen::test::makeBuf(10),
      noExtensions(),
      /*finFetch=*/false);
  co_await blockedBaton;

  EXPECT_CALL(*fetchCallback_, reset(ResetStreamErrorCode::SESSION_CLOSED));
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
  for (int i = 0; i < 5; ++i) {
    co_await folly::coro::co_reschedule_on_current_executor;
  }
  // The fetch handle and the read loop each hold a session reference.
  res.value().reset();
  EXPECT_EQ(clientSession_.use_count(), 1);
  EXPECT_FALSE(readyPromise.isFulfilled());
}

// Test that when a fetch consumer returns BLOCKED and awaitReadyToConsume()
// returns an error, the stream is terminated.
CO_TEST_P_X(MoQSessionTest, FetchConsumerBlockedAwaitError) {
  co_await setupMoQSession();
  expectFetch([](Fetch fetch, auto fetchPub) -> TaskFetchResult {
    EXPECT_EQ(fetch.fullTrackName, kTestTrackName);
    fetchPub->object(
        /*groupID=*/0,
        /*subgroupID=*/0,
        /*objectID=*/0,
        moxygen::test::makeBuf(10),
        noExtensions(),
        /*finFetch=*/false);
    fetchPub->object(
        /*groupID=*/0,
        /*subgroupID=*/0,
        /*objectID=*/1,
        moxygen::test::makeBuf(10),
        noExtensions(),
        /*finFetch=*/true);
    co_return makeFetchOkResult(fetch, AbsoluteLocation{100, 100});
  });

  // First object returns BLOCKED
  EXPECT_CALL(
      *fetchCallback_, object(0, 0, 0, HasChainDataLengthOf(10), _, false, _))
      .WillOnce([&] {
        return folly::makeUnexpected(
            MoQPublishError(MoQPublishError::BLOCKED, "test blocked"));
      });
  EXPECT_CALL(*fetchCallback_, awaitReadyToConsume()).WillOnce([] {
    return folly::makeUnexpected(
        MoQPublishError(MoQPublishError::CANCELLED, "cancelled"));
  });

  // The read loop exits on the failed await and resets the consumer.
  folly::coro::Baton resetBaton;
  EXPECT_CALL(*fetchCallback_, reset(ResetStreamErrorCode::CANCELLED))
      .WillOnce([&] { resetBaton.post(); });

  expectFetchSuccess();
  EXPECT_CALL(*clientSubscriberStatsCallback_, recordFetchLatency(_));
  auto res =
      co_await clientSession_->fetch(getFetch({0, 0}, {0, 2}), fetchCallback_);
  EXPECT_FALSE(res.hasError());

  co_await resetBaton;
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// Test that when the transport returns FCState::BLOCKED on a fetch stream,
// writeToStream propagates MoQPublishError::BLOCKED to the publisher, and
// awaitReadyToConsume() returns a future that resolves when unblocked.
CO_TEST_P_X(MoQSessionTest, FetchWriteBlocked) {
  co_await setupMoQSession();
  std::shared_ptr<FetchConsumer> fetchPub;
  expectFetch([&fetchPub](Fetch fetch, auto inFetchPub) -> TaskFetchResult {
    EXPECT_EQ(fetch.fullTrackName, kTestTrackName);
    fetchPub = std::move(inFetchPub);
    co_return makeFetchOkResult(fetch, AbsoluteLocation{100, 100});
  });

  expectFetchSuccess();
  auto res =
      co_await clientSession_->fetch(getFetch({0, 0}, {0, 3}), fetchCallback_);
  EXPECT_FALSE(res.hasError());
  XCHECK(fetchPub);

  // First object — succeeds, creates the write handle
  auto res1 = fetchPub->object(
      /*groupID=*/0,
      /*subgroupID=*/0,
      /*objectID=*/0,
      moxygen::test::makeBuf(10),
      noExtensions(),
      /*finFetch=*/false);
  EXPECT_TRUE(res1.hasValue());

  // Find the fetch stream write handle and block it
  EXPECT_FALSE(serverWt_->writeHandles.empty());
  auto lastHandle = serverWt_->writeHandles.rbegin()->second;
  lastHandle->setWriteBlocked(true);

  // Second object — transport returns BLOCKED, publisher gets BLOCKED error
  auto res2 = fetchPub->object(
      /*groupID=*/0,
      /*subgroupID=*/0,
      /*objectID=*/1,
      moxygen::test::makeBuf(10),
      noExtensions(),
      /*finFetch=*/false);
  EXPECT_TRUE(res2.hasError());
  EXPECT_EQ(res2.error().code, MoQPublishError::BLOCKED);

  // awaitReadyToConsume should return a pending future
  auto awaitRes = fetchPub->awaitReadyToConsume();
  EXPECT_TRUE(awaitRes.hasValue());
  auto writableFuture = std::move(awaitRes.value());
  EXPECT_FALSE(writableFuture.isReady());

  // Unblock the write
  lastHandle->unblockWrite();
  EXPECT_TRUE(writableFuture.isReady());

  // Third object — should succeed now
  auto res3 = fetchPub->object(
      /*groupID=*/0,
      /*subgroupID=*/0,
      /*objectID=*/2,
      moxygen::test::makeBuf(10),
      noExtensions(),
      /*finFetch=*/true);
  EXPECT_TRUE(res3.hasValue());

  // Wait for objects to be delivered to the client
  folly::coro::Baton baton;
  EXPECT_CALL(
      *fetchCallback_, object(0, 0, 0, HasChainDataLengthOf(10), _, false, _))
      .WillOnce(testing::Return(folly::unit));
  EXPECT_CALL(
      *fetchCallback_, object(0, 0, 1, HasChainDataLengthOf(10), _, false, _))
      .WillOnce(testing::Return(folly::unit));
  EXPECT_CALL(
      *fetchCallback_, object(0, 0, 2, HasChainDataLengthOf(10), _, true, _))
      .WillOnce([&] {
        baton.post();
        return folly::unit;
      });
  co_await baton;
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}

// A blocked write on the object that FINs the fetch must still report success.
// The stream is complete at that point, so there is nothing to pace and no
// write handle left to await on -- returning BLOCKED here would send the
// publisher (e.g. MoQCache) into awaitReadyToConsume(), which fails with
// CANCELLED and resets a fetch that actually completed.
CO_TEST_P_X(MoQSessionTest, FetchWriteBlockedOnFin) {
  co_await setupMoQSession();
  std::shared_ptr<FetchConsumer> fetchPub;
  expectFetch([&fetchPub](Fetch fetch, auto inFetchPub) -> TaskFetchResult {
    EXPECT_EQ(fetch.fullTrackName, kTestTrackName);
    fetchPub = std::move(inFetchPub);
    co_return makeFetchOkResult(fetch, AbsoluteLocation{100, 100});
  });

  expectFetchSuccess();
  auto res =
      co_await clientSession_->fetch(getFetch({0, 0}, {0, 2}), fetchCallback_);
  EXPECT_FALSE(res.hasError());
  XCHECK(fetchPub);

  // First object opens the stream.
  EXPECT_TRUE(fetchPub
                  ->object(
                      /*groupID=*/0,
                      /*subgroupID=*/0,
                      /*objectID=*/0,
                      moxygen::test::makeBuf(10),
                      noExtensions(),
                      /*finFetch=*/false)
                  .hasValue());

  EXPECT_FALSE(serverWt_->writeHandles.empty());
  serverWt_->writeHandles.rbegin()->second->setWriteBlocked(true);

  folly::coro::Baton baton;
  EXPECT_CALL(
      *fetchCallback_, object(0, 0, 0, HasChainDataLengthOf(10), _, false, _))
      .WillOnce(testing::Return(folly::unit));
  EXPECT_CALL(
      *fetchCallback_, object(0, 0, 1, HasChainDataLengthOf(10), _, true, _))
      .WillOnce([&] {
        baton.post();
        return folly::unit;
      });

  // The transport is blocked, but this object FINs the fetch.
  EXPECT_TRUE(fetchPub
                  ->object(
                      /*groupID=*/0,
                      /*subgroupID=*/0,
                      /*objectID=*/1,
                      moxygen::test::makeBuf(10),
                      noExtensions(),
                      /*finFetch=*/true)
                  .hasValue());

  serverWt_->writeHandles.rbegin()->second->unblockWrite();
  co_await baton;
  clientSession_->close(SessionCloseErrorCode::NO_ERROR);
}
