/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <folly/CancellationToken.h>
#include <folly/coro/Baton.h>
#include <folly/coro/Collect.h>
#include <folly/coro/Error.h>
#include <folly/coro/GtestHelpers.h>
#include <folly/coro/Promise.h>
#include <folly/coro/ViaIfAsync.h>
#include <folly/coro/WithCancellation.h>
#include <folly/io/async/EventBase.h>
#include <folly/io/async/ScopedEventBaseThread.h>
#include <folly/logging/xlog.h>
#include <folly/portability/GMock.h>
#include <folly/portability/GTest.h>
#include <moxygen/relay/MoQCache.h>
#include <moxygen/test/Mocks.h>
#include <moxygen/test/TestUtils.h>

using namespace testing;
namespace moxygen::test {

const FullTrackName kTestTrackName{TrackNamespace{{"foo"}}, "bar"};

// Matcher for chain data length
MATCHER_P(HasChainDataLengthOf, n, "") {
  return arg->computeChainDataLength() == uint64_t(n);
}

MATCHER_P(HasPayload, expected, "") {
  return arg->template to<std::string>() == expected;
}

// Helper to create extensions with Prior Object ID Gap
Extensions makeObjectGapExtensions(uint64_t gap) {
  Extensions ext;
  ext.insertImmutableExtension(Extension{kPriorObjectIdGapExtensionType, gap});
  return ext;
}

// Helper to create extensions with Prior Group ID Gap
Extensions makeGroupGapExtensions(uint64_t gap) {
  Extensions ext;
  ext.insertImmutableExtension(Extension{kPriorGroupIdGapExtensionType, gap});
  return ext;
}

Fetch getFetch(
    AbsoluteLocation start,
    AbsoluteLocation end,
    GroupOrder order = GroupOrder::OldestFirst) {
  return Fetch{0, kTestTrackName, start, end, kDefaultPriority, order};
}

Fetch getFetch(
    const FullTrackName& ftn,
    AbsoluteLocation start,
    AbsoluteLocation end,
    GroupOrder order = GroupOrder::OldestFirst) {
  return Fetch{0, ftn, start, end, kDefaultPriority, order};
}

// Wrapper that tracks terminal events and verifies exactly one occurs per fetch
class TerminalTrackingFetchConsumer : public FetchConsumer {
 public:
  explicit TerminalTrackingFetchConsumer(std::shared_ptr<FetchConsumer> inner)
      : inner_(std::move(inner)) {}

  void verify() {
    if (streamOpened_) {
      EXPECT_EQ(terminalCount_, 1)
          << "Expected exactly one terminal event (finFetch=true, endOfFetch, "
             "endOfTrackAndGroup, or reset), got "
          << terminalCount_;
    }
    // Reset for next fetch
    streamOpened_ = false;
    terminalCount_ = 0;
  }

 private:
  void markStreamOpened() {
    if (!streamOpened_) {
      // New fetch starting - verify previous fetch completed properly
      if (terminalCount_ > 0) {
        // Had a previous fetch that terminated, verify and reset
        verify();
      }
      streamOpened_ = true;
    }
  }

 public:
  folly::Expected<folly::Unit, MoQPublishError> object(
      uint64_t groupID,
      uint64_t subgroupID,
      uint64_t objectID,
      Payload payload,
      Extensions extensions = noExtensions(),
      bool finFetch = false,
      bool forwardingPreferenceIsDatagram = false,
      std::optional<uint8_t> priority = std::nullopt) override {
    markStreamOpened();
    if (finFetch) {
      terminalCount_++;
      streamOpened_ = false; // Mark stream closed so next fetch triggers verify
    }
    return inner_->object(
        groupID,
        subgroupID,
        objectID,
        std::move(payload),
        std::move(extensions),
        finFetch,
        forwardingPreferenceIsDatagram,
        priority);
  }

  void checkpoint() override {
    markStreamOpened();
    inner_->checkpoint();
  }

  folly::Expected<folly::Unit, MoQPublishError> beginObject(
      uint64_t groupID,
      uint64_t subgroupID,
      uint64_t objectID,
      uint64_t length,
      Payload initialPayload,
      Extensions extensions = noExtensions(),
      std::optional<uint8_t> priority = std::nullopt) override {
    markStreamOpened();
    return inner_->beginObject(
        groupID,
        subgroupID,
        objectID,
        length,
        std::move(initialPayload),
        std::move(extensions),
        priority);
  }

  folly::Expected<ObjectPublishStatus, MoQPublishError> objectPayload(
      Payload payload,
      bool finFetch = false) override {
    markStreamOpened();
    if (finFetch) {
      terminalCount_++;
      streamOpened_ = false; // Mark stream closed so next fetch triggers verify
    }
    return inner_->objectPayload(std::move(payload), finFetch);
  }

  folly::Expected<folly::Unit, MoQPublishError> endOfGroup(
      uint64_t groupID,
      uint64_t subgroupID,
      uint64_t objectID,
      bool finFetch = false) override {
    markStreamOpened();
    if (finFetch) {
      terminalCount_++;
      streamOpened_ = false; // Mark stream closed so next fetch triggers verify
    }
    return inner_->endOfGroup(groupID, subgroupID, objectID, finFetch);
  }

  folly::Expected<folly::Unit, MoQPublishError> endOfTrackAndGroup(
      uint64_t groupID,
      uint64_t subgroupID,
      uint64_t objectID) override {
    markStreamOpened();
    terminalCount_++;
    streamOpened_ = false; // Mark stream closed so next fetch triggers verify
    return inner_->endOfTrackAndGroup(groupID, subgroupID, objectID);
  }

  folly::Expected<folly::Unit, MoQPublishError> endOfFetch() override {
    terminalCount_++;
    streamOpened_ = false; // Mark stream closed so next fetch triggers verify
    return inner_->endOfFetch();
  }

  void reset(ResetStreamErrorCode error) override {
    terminalCount_++;
    streamOpened_ = false; // Mark stream closed so next fetch triggers verify
    inner_->reset(error);
  }

  folly::Expected<folly::SemiFuture<uint64_t>, MoQPublishError>
  awaitReadyToConsume() override {
    return inner_->awaitReadyToConsume();
  }

 private:
  std::shared_ptr<FetchConsumer> inner_;
  bool streamOpened_ = false;
  int terminalCount_ = 0;
};

class MoQCacheTest : public ::testing::Test {
 protected:
  void SetUp() override {
    // Code to set up test environment, if needed
    ON_CALL(*trackConsumer_, setTrackAlias(_))
        .WillByDefault(Return(folly::unit));
    ON_CALL(*trackConsumer_, datagram(_, _, _))
        .WillByDefault(Return(folly::unit));
    ON_CALL(*trackConsumer_, objectStream(_, _, _))
        .WillByDefault(Return(folly::unit));
    ON_CALL(*trackConsumer_, publishDone(_)).WillByDefault(Return(folly::unit));
    ON_CALL(*trackConsumer_, beginSubgroup(_, _, _, _))
        .WillByDefault(Return(makeSubgroupConsumer()));
    cache_.clear();

    // Make cache unbounded by default for all tests
    // Individual tests can override these limits as needed
    cache_.setMaxCachedTracks(0);
    cache_.setMaxCachedGroupsPerTrack(0);
    cache_.setMaxCachedBytes(0);
    cache_.setMinEvictionBytes(0);

    // Set up test timeout (5 seconds)
    setupTestTimeout();
    trackingConsumer_ =
        std::make_shared<TerminalTrackingFetchConsumer>(consumer_);
  }

  void setupTestTimeout() {
    timeoutThread_ = std::make_unique<folly::ScopedEventBaseThread>();
    auto testName =
        ::testing::UnitTest::GetInstance()->current_test_info()->name();
    testCompleted_ = std::make_shared<std::atomic<bool>>(false);

    folly::Baton<> baton;
    timeoutThread_->getEventBaseKeepAlive()->runInEventBaseThread(
        [this, testName, testCompleted = testCompleted_, &baton]() {
          timeoutThread_->getEventBase()->timer().scheduleTimeoutFn(
              [testName, testCompleted]() {
                if (!testCompleted->load()) {
                  testCompleted->store(true);

                  XLOG(FATAL)
                      << "Test " << testName << " timed out after 5 seconds!";
                }
              },
              std::chrono::seconds(5));
          baton.post();
        });
    baton.wait();
  }

  std::shared_ptr<MockSubgroupConsumer> makeSubgroupConsumer() {
    auto subgroupConsumer = std::make_shared<NiceMock<MockSubgroupConsumer>>();
    ON_CALL(*subgroupConsumer, object(_, _, _, _))
        .WillByDefault(Return(folly::unit));
    ON_CALL(*subgroupConsumer, endOfSubgroup())
        .WillByDefault(Return(folly::unit));
    ON_CALL(*subgroupConsumer, checkpoint()).WillByDefault(Return());
    ON_CALL(*subgroupConsumer, beginObject(_, _, _, _))
        .WillByDefault(Return(folly::unit));
    ON_CALL(*subgroupConsumer, objectPayload(_, _))
        .WillByDefault(Return(ObjectPublishStatus{}));
    ON_CALL(*subgroupConsumer, endOfGroup(_))
        .WillByDefault(Return(folly::unit));
    ON_CALL(*subgroupConsumer, endOfTrackAndGroup(_))
        .WillByDefault(Return(folly::unit));
    ON_CALL(*subgroupConsumer, reset(_)).WillByDefault(Return());
    return subgroupConsumer;
  }

  void TearDown() override {
    // Mark as not timed out to prevent FATAL during cleanup
    if (testCompleted_) {
      testCompleted_->store(true);
    }
    // Cancel timeout by destroying the thread
    timeoutThread_.reset();
    if (trackingConsumer_) {
      trackingConsumer_->verify();
    }
  }

  folly::SemiFuture<std::shared_ptr<FetchConsumer>> expectUpstreamFetch(
      AbsoluteLocation start,
      AbsoluteLocation end,
      bool endOfTrack,
      AbsoluteLocation largest,
      GroupOrder order = GroupOrder::OldestFirst) {
    auto [p, future] =
        folly::makePromiseContract<std::shared_ptr<FetchConsumer>>();
    EXPECT_CALL(*upstream_, fetch(_, _))
        .WillOnce(
            [start,
             end,
             endOfTrack,
             largest,
             order,
             promise = std::move(p),
             this](
                Fetch fetch, std::shared_ptr<FetchConsumer> consumer) mutable {
              auto [standalone, joining] = fetchType(fetch);
              EXPECT_EQ(standalone->start, start);
              EXPECT_EQ(standalone->end, end);
              upstreamFetchConsumer_ = std::move(consumer);
              promise.setValue(upstreamFetchConsumer_);
              upstreamFetchHandle_ = std::make_shared<moxygen::MockFetchHandle>(
                  FetchOk{0, order, endOfTrack, largest});
              return folly::coro::makeTask<Publisher::FetchResult>(
                  upstreamFetchHandle_);
            })
        .RetiresOnSaturation();
    // @lint-ignore ASTGREP std::move required — SemiFuture copy ctor is deleted
    return std::move(future);
  }

  void expectUpstreamFetch(const FetchError& err) {
    EXPECT_CALL(*upstream_, fetch(_, _))
        .WillOnce([err](Fetch, std::shared_ptr<FetchConsumer>) {
          return folly::coro::makeTask<Publisher::FetchResult>(
              folly::makeUnexpected(err));
        });
  }

  // Like MoQSession, the upstream resets the consumer of a fetch cancelled
  // before its reply, then fails with OperationCancelled.
  void expectUpstreamFetchUntilCancelled(folly::coro::Baton& entered) {
    EXPECT_CALL(*upstream_, fetch(_, _))
        .WillOnce(
            [this, &entered](Fetch, std::shared_ptr<FetchConsumer> consumer)
                -> folly::coro::movable_task<Publisher::FetchResult> {
              upstreamFetchConsumer_ = consumer;
              entered.post();
              auto [neverReplied, reply] =
                  folly::coro::makePromiseContract<void>();
              (void)co_await folly::coro::co_awaitTry(std::move(reply));
              consumer->reset(ResetStreamErrorCode::CANCELLED);
              co_yield folly::coro::co_stopped_may_throw;
            });
  }

  void expectUpstreamFetch(const FetchOk& ok) {
    EXPECT_CALL(*upstream_, fetch(_, _))
        .WillOnce([ok, this](Fetch, std::shared_ptr<FetchConsumer> consumer) {
          upstreamFetchConsumer_ = std::move(consumer);
          upstreamFetchConsumer_->endOfFetch();
          upstreamFetchHandle_ = std::make_shared<moxygen::MockFetchHandle>(ok);
          return folly::coro::makeTask<Publisher::FetchResult>(
              upstreamFetchHandle_);
        });
  }

  void populateCacheRange(
      AbsoluteLocation start,
      AbsoluteLocation end,
      uint64_t objectsPerGroup = 10,
      uint64_t objectIncrement = 1,
      uint64_t groupIncrement = 1,
      bool endOfGroup = false) {
    auto writeback =
        cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);
    while (start < end) {
      if (start.object >= objectsPerGroup * objectIncrement) {
        if (endOfGroup) {
          writeback->datagram(
              ObjectHeader(
                  start.group, 0, start.object, 0, ObjectStatus::END_OF_GROUP),
              nullptr);
        }
        start.group += groupIncrement;
        start.object = 0;
      } else {
        writeback->datagram(
            ObjectHeader(start.group, 0, start.object, 0, 100), makeBuf(100));
        start.object += objectIncrement;
      }
    }
  }

  void serveCacheRangeFromUpstream(
      AbsoluteLocation start,
      AbsoluteLocation end,
      uint64_t objectsPerGroup = 10,
      uint64_t objectIncrement = 1,
      uint64_t groupIncrement = 1,
      bool endOfGroup = false,
      bool endOfFetch = true) {
    while (start < end) {
      if (start.object >= objectsPerGroup * objectIncrement) {
        if (endOfGroup) {
          upstreamFetchConsumer_->endOfGroup(start.group, 0, start.object);
        }
        start.group += groupIncrement;
        start.object = 0;
      } else {
        upstreamFetchConsumer_->object(
            start.group, 0, start.object, makeBuf(100));
        start.object += objectIncrement;
      }
    }
    if (endOfFetch) {
      upstreamFetchConsumer_->endOfFetch();
    }
  }

  void serveCacheRangeFromUpstreamDescending(
      AbsoluteLocation end,
      AbsoluteLocation start,
      uint64_t objectsPerGroup = 10,
      uint64_t objectIncrement = 1,
      uint64_t groupDecrement = 1,
      bool endOfGroup = false,
      bool endOfFetch = true) {
    // For descending groups, we start from the highest group (start.group)
    // and work down to the lowest group (end.group)
    AbsoluteLocation current = start;
    current.object = 0; // Always start from object 0 in each group

    while (current.group >= end.group) {
      // Check if we've served all objects in the current group
      if (current.object >= objectsPerGroup * objectIncrement ||
          current == start) {
        // Send endOfGroup if requested (but not for the first group)
        if (endOfGroup && current.group != start.group) {
          upstreamFetchConsumer_->endOfGroup(current.group, 0, current.object);
        }

        // Check if we're at the final group before decrementing
        if (current.group == end.group) {
          // Exit after processing all objects in the final group
          break;
        }

        // Move to the next lower group
        current.group -= groupDecrement;
        if (current.group == end.group) {
          current.object = end.object;
        } else {
          current.object = 0; // Reset to object 0 for the new group
        }
      } else {
        // Serve the current object
        upstreamFetchConsumer_->object(
            current.group, 0, current.object, makeBuf(100));
        current.object += objectIncrement;
      }
    }

    // Send endOfFetch if requested
    if (endOfFetch) {
      upstreamFetchConsumer_->endOfFetch();
    }
  }

  void expectFetchObjectsDescending(
      AbsoluteLocation end,
      AbsoluteLocation start,
      bool endOfFetch,
      uint64_t objectsPerGroup = 10,
      uint64_t objectIncrement = 1,
      int64_t groupDecrement = 1,
      bool endOfGroup = false,
      std::shared_ptr<moxygen::MockFetchConsumer> consumerIn = nullptr) {
    auto consumer = consumerIn ? std::move(consumerIn) : consumer_;
    testing::InSequence enforceOrder;

    // For descending groups, process each group from start.group down to
    // end.group Within each group, always start from object 0 and go ascending
    AbsoluteLocation current = start;
    current.object = 0; // Always start from object 0 in each group

    while (current.group >= end.group) {
      if (current.object >= objectsPerGroup * objectIncrement) {
        if (endOfGroup && current.group != start.group) {
          EXPECT_CALL(*consumer_, endOfGroup(_, _, _, _))
              .WillOnce([current](auto group, auto, auto object, auto) {
                EXPECT_EQ(group, current.group);
                EXPECT_EQ(object, current.object);
                return folly::unit;
              })
              .RetiresOnSaturation();
        }

        // Check if we're at the final group before decrementing
        if (current.group == end.group) {
          // Exit after processing all objects in the final group
          break;
        }
        current.group -= groupDecrement;
        if (current.group == end.group) {
          current.object = end.object;
        } else {
          current.object = 0; // Reset to object 0 for the new group
        }
      } else {
        if (current < start) {
          EXPECT_CALL(*consumer, object(_, _, _, _, _, _, _))
              .WillOnce([current](
                            auto group,
                            auto,
                            auto object,
                            auto,
                            const auto&,
                            auto,
                            auto) {
                EXPECT_EQ(group, current.group);
                EXPECT_EQ(object, current.object);
                return folly::unit;
              })
              .RetiresOnSaturation();
          current.object += objectIncrement;
        } else {
          current.object = 0;
          current.group -= groupDecrement;
        }
      }
    }
    if (endOfFetch) {
      EXPECT_CALL(*consumer, endOfFetch()).WillOnce(Return(folly::unit));
    }
  }

  void expectFetchObjects(
      AbsoluteLocation start,
      AbsoluteLocation end,
      bool endOfFetch,
      uint64_t objectsPerGroup = 10,
      uint64_t objectIncrement = 1,
      uint64_t groupIncrement = 1,
      bool endOfGroup = false,
      std::shared_ptr<moxygen::MockFetchConsumer> consumerIn = nullptr) {
    auto consumer = consumerIn ? std::move(consumerIn) : consumer_;
    testing::InSequence enforceOrder;
    while (start < end) {
      if (start.object >= objectsPerGroup * objectIncrement) {
        if (endOfGroup) {
          EXPECT_CALL(*consumer_, endOfGroup(_, _, _, _))
              .WillOnce([start](auto group, auto, auto object, auto) {
                EXPECT_EQ(group, start.group);
                EXPECT_EQ(object, start.object);
                return folly::unit;
              })
              .RetiresOnSaturation();
        }
        start.group += groupIncrement;
        start.object = 0;
      } else {
        EXPECT_CALL(*consumer, object(_, _, _, _, _, _, _))
            .WillOnce([start](
                          auto group,
                          auto,
                          auto object,
                          auto,
                          const auto&,
                          auto,
                          auto) {
              EXPECT_EQ(group, start.group);
              EXPECT_EQ(object, start.object);
              return folly::unit;
            })
            .RetiresOnSaturation();
        start.object += objectIncrement;
      }
    }
    if (endOfFetch) {
      EXPECT_CALL(*consumer, endOfFetch()).WillOnce(Return(folly::unit));
    }
  }

  MoQCache cache_;
  std::shared_ptr<StrictMock<MockPublisher>> upstream_{
      std::make_shared<StrictMock<MockPublisher>>()};
  std::shared_ptr<moxygen::MockFetchHandle> upstreamFetchHandle_;
  std::shared_ptr<moxygen::FetchConsumer> upstreamFetchConsumer_;
  std::shared_ptr<moxygen::MockFetchConsumer> consumer_{
      std::make_shared<StrictMock<moxygen::MockFetchConsumer>>()};
  std::shared_ptr<TerminalTrackingFetchConsumer> trackingConsumer_;
  std::shared_ptr<NiceMock<moxygen::MockTrackConsumer>> trackConsumer_{
      std::make_shared<NiceMock<moxygen::MockTrackConsumer>>()};
  std::unique_ptr<folly::ScopedEventBaseThread> timeoutThread_;
  std::shared_ptr<std::atomic<bool>> testCompleted_;
};

CO_TEST_F(MoQCacheTest, TestFetchAllHit) {
  populateCacheRange({0, 0}, {0, 10});
  expectFetchObjects({0, 0}, {0, 10}, false);
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {0, 10}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  EXPECT_EQ(res.value()->fetchOk().endLocation, (AbsoluteLocation{0, 10}));
}
CO_TEST_F(MoQCacheTest, TestFetchAllHitEOG) {
  populateCacheRange({0, 0}, {0, 11}, 10, 1, 1, true);
  expectFetchObjects({0, 0}, {0, 11}, false, 10, 1, 1, true);
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {0, 0}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  // An end object of 0 asks for all of group 0, which the cache covers as far
  // as the end of group marker at {0,10}.
  EXPECT_EQ(res.value()->fetchOk().endLocation, (AbsoluteLocation{1, 0}));
}

// A subgroup marked as last in its group ends the group at its final object,
// so a FETCH across the group boundary is served from the cache alone. The
// FIN can arrive with the final object or after it.
CO_TEST_F(MoQCacheTest, LastInGroupSubgroupEndsGroup) {
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);
  auto group0 =
      writeback->beginSubgroup(0, 0, 0, {.containsLastInGroup = true});
  CO_ASSERT_TRUE(group0.hasValue());
  (*group0)->object(0, makeBuf(100), noExtensions(), false);
  (*group0)->object(1, makeBuf(100), noExtensions(), true);
  auto group1 =
      writeback->beginSubgroup(1, 0, 0, {.containsLastInGroup = true});
  CO_ASSERT_TRUE(group1.hasValue());
  (*group1)->object(0, makeBuf(100), noExtensions(), false);
  (*group1)->object(1, makeBuf(100), noExtensions(), false);
  (*group1)->endOfSubgroup();

  expectFetchObjects({0, 0}, {2, 0}, false, /*objectsPerGroup=*/2);
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {2, 0}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
}

// A datagram marked as last in its group ends the group the same way.
CO_TEST_F(MoQCacheTest, LastInGroupDatagramEndsGroup) {
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);
  for (uint64_t group = 0; group < 2; group++) {
    writeback->datagram(ObjectHeader(group, 0, 0, 0, 100), makeBuf(100));
    writeback->datagram(
        ObjectHeader(group, 0, 1, 0, 100), makeBuf(100), /*lastInGroup=*/true);
  }

  expectFetchObjects({0, 0}, {2, 0}, false, /*objectsPerGroup=*/2);
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {2, 0}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
}

// Objects served from the cache keep the priority they arrived with, whether
// from their subgroup or from a datagram's header.
CO_TEST_F(MoQCacheTest, CachedObjectsKeepSubscribedPriority) {
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);
  auto subgroup = writeback->beginSubgroup(
      0, 0, /*priority=*/3, {.containsLastInGroup = true});
  CO_ASSERT_TRUE(subgroup.hasValue());
  (*subgroup)->object(0, makeBuf(100), noExtensions(), false);
  (*subgroup)->beginObject(1, 100, makeBuf(50), noExtensions());
  (*subgroup)->objectPayload(makeBuf(50), /*finSubgroup=*/true);
  writeback->datagram(
      ObjectHeader(1, 0, 0, /*priorityIn=*/9, 100), makeBuf(100));

  expectFetchObjects({0, 0}, {1, 1}, false, /*objectsPerGroup=*/2);
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {1, 1}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  // On a live track, fetch() returns before it serves the cached objects.
  co_await folly::coro::co_reschedule_on_current_executor;
  EXPECT_EQ(
      consumer_->priorities, (std::vector<std::optional<uint8_t>>{3, 3, 9}));
}

// Upstream FETCH object priorities are forwarded, and served from the cache
// afterward.
CO_TEST_F(MoQCacheTest, FetchWritebackKeepsUpstreamPriority) {
  expectUpstreamFetch({0, 0}, {0, 2}, false, AbsoluteLocation{1, 0});
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {0, 2}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  expectFetchObjects({0, 0}, {0, 2}, true);
  upstreamFetchConsumer_->object(
      0, 0, 0, makeBuf(100), noExtensions(), false, false, /*priority=*/5);
  upstreamFetchConsumer_->object(
      0, 0, 1, makeBuf(100), noExtensions(), false, false, /*priority=*/6);
  upstreamFetchConsumer_->endOfFetch();
  co_await folly::coro::co_reschedule_on_current_executor;

  expectFetchObjects({0, 0}, {0, 2}, false);
  res = co_await cache_.fetch(
      getFetch({0, 0}, {0, 2}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  co_await folly::coro::co_reschedule_on_current_executor;
  EXPECT_EQ(
      consumer_->priorities, (std::vector<std::optional<uint8_t>>{5, 6, 5, 6}));
}

// A subgroup flagged as last in its group that ends below an object already
// cached is malformed. Downstream gets a reset, not the FIN, whether the FIN
// comes with the final object or after it. The cache keeps the earlier end, so
// that a FETCH still serves the higher object.
CO_TEST_F(MoQCacheTest, LastInGroupBeforeCachedObjectResets) {
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);
  for (uint64_t group = 0; group < 2; group++) {
    auto last =
        writeback->beginSubgroup(group, 1, 0, {.containsLastInGroup = true});
    CO_ASSERT_TRUE(last.hasValue());
    (*last)->object(1, makeBuf(100), noExtensions(), true);
  }

  // The FIN comes with the final object, which is not forwarded.
  auto downstream0 = makeSubgroupConsumer();
  EXPECT_CALL(*trackConsumer_, beginSubgroup(0, 0, _, _))
      .WillOnce(Return(downstream0));
  EXPECT_CALL(*downstream0, object(_, _, _, _)).Times(0);
  EXPECT_CALL(*downstream0, reset(ResetStreamErrorCode::MALFORMED_TRACK));
  auto early0 =
      writeback->beginSubgroup(0, 0, 0, {.containsLastInGroup = true});
  CO_ASSERT_TRUE(early0.hasValue());
  auto res0 = (*early0)->object(0, makeBuf(100), noExtensions(), true);
  CO_ASSERT_TRUE(res0.hasError());
  EXPECT_EQ(res0.error().code, MoQPublishError::MALFORMED_TRACK);

  // The FIN comes after the final object, which is already forwarded.
  auto downstream1 = makeSubgroupConsumer();
  EXPECT_CALL(*trackConsumer_, beginSubgroup(1, 0, _, _))
      .WillOnce(Return(downstream1));
  EXPECT_CALL(*downstream1, object(0, _, _, false));
  EXPECT_CALL(*downstream1, endOfSubgroup()).Times(0);
  EXPECT_CALL(*downstream1, reset(ResetStreamErrorCode::MALFORMED_TRACK));
  auto early1 =
      writeback->beginSubgroup(1, 0, 0, {.containsLastInGroup = true});
  CO_ASSERT_TRUE(early1.hasValue());
  (*early1)->object(0, makeBuf(100), noExtensions(), false);
  auto res1 = (*early1)->endOfSubgroup();
  CO_ASSERT_TRUE(res1.hasError());
  EXPECT_EQ(res1.error().code, MoQPublishError::MALFORMED_TRACK);

  expectFetchObjects({0, 0}, {2, 0}, false, /*objectsPerGroup=*/2);
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {2, 0}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
}

TEST_F(MoQCacheTest, EndOfGroupBeforeCachedObjectIsMalformed) {
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);
  auto later = writeback->beginSubgroup(0, 1, 0);
  ASSERT_TRUE(later.hasValue());
  (*later)->object(3, makeBuf(100), noExtensions(), false);
  auto earlier = writeback->beginSubgroup(0, 0, 0);
  ASSERT_TRUE(earlier.hasValue());
  auto res = (*earlier)->endOfGroup(2);
  ASSERT_TRUE(res.hasError());
  EXPECT_EQ(res.error().code, MoQPublishError::MALFORMED_TRACK);
}

// A zero-length object arrives from the codec with a null payload. FETCH
// objects carry no Object Status, so this is the ordinary encoding for an
// empty object rather than something only a misbehaving peer sends.
CO_TEST_F(MoQCacheTest, TestFetchZeroLengthObjectFromUpstream) {
  expectUpstreamFetch({0, 0}, {0, 1}, 0, AbsoluteLocation{0, 1});
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {0, 1}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());

  EXPECT_CALL(*consumer_, object(0, 0, 0, _, _, _, _))
      .WillOnce(Return(folly::unit));
  EXPECT_CALL(*consumer_, endOfFetch()).WillOnce(Return(folly::unit));
  upstreamFetchConsumer_->object(0, 0, 0, nullptr);
  upstreamFetchConsumer_->endOfFetch();
}

CO_TEST_F(MoQCacheTest, TestFetchMissUpstreamError) {
  // Test case for fetch with complete cache miss when no track is present
  expectUpstreamFetch(
      FetchError{0, FetchErrorCode::DOES_NOT_EXIST, "not exist"});
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {0, 10}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasError());
}

namespace {
// The shape of a fill's fetch: a range behind Largest Object, with the
// subscription's authorization.
Fetch getFillFetch(AbsoluteLocation start, AbsoluteLocation end) {
  auto fetch = getFetch(start, end);
  fetch.params.insertParam(Parameter(
      folly::to_underlying(TrackRequestParamKey::AUTHORIZATION_TOKEN),
      AuthToken{0, "secret", true}));
  return fetch;
}
} // namespace

// A fill over a range the cache has never seen goes upstream in full.
CO_TEST_F(MoQCacheTest, TestFillColdCacheGoesUpstream) {
  expectUpstreamFetch({2, 0}, {4, 10}, 0, AbsoluteLocation{9, 0});
  auto res = co_await cache_.fetch(
      getFillFetch({2, 0}, {4, 10}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  expectFetchObjects({2, 0}, {4, 10}, true, 10, 1, 1, true);
  serveCacheRangeFromUpstream({2, 0}, {4, 10}, 10, 1, 1, true);
}

// A repeated fill is served entirely from the cache.
CO_TEST_F(MoQCacheTest, TestFillWarmCacheServesWithoutUpstream) {
  populateCacheRange({2, 0}, {4, 10}, 10, 1, 1, true);
  EXPECT_CALL(*upstream_, fetch(_, _)).Times(0);
  expectFetchObjects({2, 0}, {4, 10}, false, 10, 1, 1, true);
  auto res = co_await cache_.fetch(
      getFillFetch({2, 0}, {4, 10}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
}

// A fill reaching further back than the cache fetches only the gap upstream.
CO_TEST_F(MoQCacheTest, TestFillPartialRangeFetchesOnlyTheGap) {
  populateCacheRange({3, 5}, {4, 10}, 10, 1, 1, true);
  expectFetchObjects({2, 0}, {4, 10}, false, 10, 1, 1, true);
  expectUpstreamFetch({2, 0}, {3, 5}, 0, AbsoluteLocation{4, 10});
  auto res = co_await cache_.fetch(
      getFillFetch({2, 0}, {4, 10}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  co_await folly::coro::co_reschedule_on_current_executor;
  serveCacheRangeFromUpstream({2, 0}, {3, 5}, 10, 1, 1, true);
}

// On a cold cache, a failure returns a FetchError, which the session turns
// into the fill's reset.
CO_TEST_F(MoQCacheTest, TestFillColdCacheUpstreamErrorOpensNoStream) {
  expectUpstreamFetch(
      FetchError{0, FetchErrorCode::DOES_NOT_EXIST, "no track"});
  EXPECT_CALL(*consumer_, reset(_)).Times(0);
  auto res = co_await cache_.fetch(
      getFillFetch({2, 0}, {4, 10}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasError());
}

// The cache's mark can trail the forwarder's Largest Object, so a fill opened
// against the forwarder can narrow to an empty stream.
// TODO: resolve the stream and the range against one Largest Object.
CO_TEST_F(MoQCacheTest, TestFillAboveLaggingCacheMarkNarrowsToEmpty) {
  // A live writeback keeps the answer on the cache's own mark.
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);
  populateCacheRange({2, 0}, {2, 5});
  EXPECT_CALL(*upstream_, fetch(_, _)).Times(0);
  // Only the FIN.
  EXPECT_CALL(*consumer_, object(_, _, _, _, _, _, _)).Times(0);
  EXPECT_CALL(*consumer_, endOfFetch())
      .WillOnce(Return(folly::makeExpected<MoQPublishError>(folly::unit)));

  auto res = co_await cache_.fetch(
      getFillFetch({4, 0}, {4, 10}), trackingConsumer_, upstream_);
  CO_ASSERT_TRUE(res.hasValue());
  // Narrowed to the start: the whole fill range is past what the cache holds.
  EXPECT_EQ(res.value()->fetchOk().endLocation, (AbsoluteLocation{4, 0}));
}

// After the cached head is sent, a failure on the tail resets the stream.
CO_TEST_F(MoQCacheTest, TestFillPartialRangeUpstreamErrorResetsStream) {
  populateCacheRange({2, 0}, {2, 1});
  expectUpstreamFetch(
      FetchError{0, FetchErrorCode::DOES_NOT_EXIST, "no track"});
  expectFetchObjects({2, 0}, {2, 1}, false);
  EXPECT_CALL(*consumer_, reset(_));
  auto res = co_await cache_.fetch(
      getFillFetch({2, 0}, {4, 10}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasError());
}

CO_TEST_F(MoQCacheTest, TestFetchMissTailUpstreamError) {
  // Test case for fetch with complete cache miss when no track is present
  populateCacheRange({0, 0}, {0, 1});
  expectUpstreamFetch(
      FetchError{0, FetchErrorCode::DOES_NOT_EXIST, "not exist"});
  expectFetchObjects({0, 0}, {0, 1}, false);
  EXPECT_CALL(*consumer_, reset(_));
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {0, 10}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasError());
}

CO_TEST_F(MoQCacheTest, TestFetchMissNoTrackUpstreamCompleteHit) {
  // Test case for fetch when no track is present, full range served by upstream
  expectUpstreamFetch({0, 0}, {0, 10}, 0, AbsoluteLocation{1, 0});
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {0, 10}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  expectFetchObjects({0, 0}, {0, 10}, true);
  serveCacheRangeFromUpstream({0, 0}, {0, 10});
}

// An end object of 0 asks for all of the end group.  The cached path folds
// that in, and the miss path has to agree or its range iterator runs out a
// group early and the writeback keeps retiring an already-retired entry.
CO_TEST_F(MoQCacheTest, TestFetchMissWholeEndGroup) {
  expectUpstreamFetch({0, 0}, {2, 0}, 0, AbsoluteLocation{2, 10});
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {2, 0}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  // Groups 0, 1 and 2 in full -- group 2 is inside the range, not past it.
  expectFetchObjects({0, 0}, {3, 0}, true);
  serveCacheRangeFromUpstream({0, 0}, {3, 0});
}

// A fetch stream that FINs short proves non-existence only up to the FETCH_OK
// End Location (MoQT, Fetch Handling). The rest of the range stays unknown.
CO_TEST_F(MoQCacheTest, TestFetchMissEmptyPastUpstreamEndStaysUnknown) {
  expectUpstreamFetch({0, 0}, {2, 0}, 0, AbsoluteLocation{0, 5});
  auto res =
      co_await cache_.fetch(getFetch({0, 0}, {2, 0}), consumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  EXPECT_CALL(*consumer_, endOfFetch()).WillOnce(Return(folly::unit));
  upstreamFetchConsumer_->endOfFetch();
  co_await folly::coro::co_reschedule_on_current_executor;

  auto consumer2 = std::make_shared<StrictMock<moxygen::MockFetchConsumer>>();
  expectUpstreamFetch({1, 0}, {1, 10}, 0, AbsoluteLocation{1, 10});
  res = co_await cache_.fetch(getFetch({1, 0}, {1, 10}), consumer2, upstream_);
  EXPECT_TRUE(res.hasValue());
}

// Same, with the FIN arriving ahead of FETCH_OK.
CO_TEST_F(MoQCacheTest, TestFetchMissEmptyBeforeFetchOkStaysUnknown) {
  EXPECT_CALL(*consumer_, endOfFetch()).WillOnce(Return(folly::unit));
  expectUpstreamFetch(
      FetchOk{0, GroupOrder::OldestFirst, 0, AbsoluteLocation{0, 5}, {}});
  auto res =
      co_await cache_.fetch(getFetch({0, 0}, {2, 0}), consumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  co_await folly::coro::co_reschedule_on_current_executor;

  auto consumer2 = std::make_shared<StrictMock<moxygen::MockFetchConsumer>>();
  expectUpstreamFetch({1, 0}, {1, 10}, 0, AbsoluteLocation{1, 10});
  res = co_await cache_.fetch(getFetch({1, 0}, {1, 10}), consumer2, upstream_);
  EXPECT_TRUE(res.hasValue());
}

// Same, where the cache holds the head of the range.
CO_TEST_F(MoQCacheTest, TestFetchPartialHitEmptyPastUpstreamEndStaysUnknown) {
  populateCacheRange({0, 0}, {0, 1});
  expectFetchObjects({0, 0}, {0, 1}, false);
  expectUpstreamFetch({0, 1}, {2, 0}, 0, AbsoluteLocation{0, 5});
  auto res =
      co_await cache_.fetch(getFetch({0, 0}, {2, 0}), consumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  EXPECT_CALL(*consumer_, endOfFetch()).WillOnce(Return(folly::unit));
  upstreamFetchConsumer_->endOfFetch();
  co_await folly::coro::co_reschedule_on_current_executor;

  auto consumer2 = std::make_shared<StrictMock<moxygen::MockFetchConsumer>>();
  expectUpstreamFetch({1, 0}, {1, 10}, 0, AbsoluteLocation{1, 10});
  res = co_await cache_.fetch(getFetch({1, 0}, {1, 10}), consumer2, upstream_);
  EXPECT_TRUE(res.hasValue());
}

// Descending order delivers the range past the upstream end first. The first
// object must not mark it as a gap.
CO_TEST_F(MoQCacheTest, TestFetchMissDescPastUpstreamEndStaysUnknown) {
  expectUpstreamFetch(
      {0, 0}, {2, 0}, 0, AbsoluteLocation{1, 5}, GroupOrder::NewestFirst);
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {2, 0}, GroupOrder::NewestFirst), consumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  {
    InSequence enforceOrder;
    EXPECT_CALL(*consumer_, object(1, 0, 0, _, _, _, _))
        .WillOnce(Return(folly::unit));
    EXPECT_CALL(*consumer_, object(0, 0, 0, _, _, _, _))
        .WillOnce(Return(folly::unit));
    EXPECT_CALL(*consumer_, endOfFetch()).WillOnce(Return(folly::unit));
  }
  upstreamFetchConsumer_->object(1, 0, 0, makeBuf(100));
  upstreamFetchConsumer_->object(0, 0, 0, makeBuf(100));
  upstreamFetchConsumer_->endOfFetch();
  co_await folly::coro::co_reschedule_on_current_executor;

  auto consumer2 = std::make_shared<StrictMock<moxygen::MockFetchConsumer>>();
  expectUpstreamFetch({2, 0}, {2, 10}, 0, AbsoluteLocation{2, 10});
  res = co_await cache_.fetch(getFetch({2, 0}, {2, 10}), consumer2, upstream_);
  EXPECT_TRUE(res.hasValue());
}

// A publisher that sends past the range it was given is misbehaving.  Reject
// the overrun rather than caching it, forwarding it to a consumer that never
// asked for it, or walking the writeback's bookkeeping off the end of the
// range.
CO_TEST_F(MoQCacheTest, TestFetchMissUpstreamOverrunsRange) {
  expectUpstreamFetch({0, 0}, {1, 0}, 0, AbsoluteLocation{1, 10});
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {1, 0}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());

  // {1, 0} on the wire asks for all of group 1, so groups 0 and 1 are in
  // range.  Hold back the endOfFetch so the overrun lands on a live fetch.
  expectFetchObjects({0, 0}, {2, 0}, false);
  serveCacheRangeFromUpstream(
      {0, 0}, {2, 0}, 10, 1, 1, /*endOfGroup=*/false, /*endOfFetch=*/false);

  // consumer_ is a StrictMock with no expectation for a group 2 object, so
  // this also asserts the overrun is not forwarded downstream.
  auto overrun = upstreamFetchConsumer_->object(2, 0, 0, makeBuf(100));
  EXPECT_TRUE(overrun.hasError());
  if (overrun.hasError()) {
    EXPECT_EQ(overrun.error().code, MoQPublishError::MALFORMED_TRACK);
  }
  EXPECT_FALSE(cache_.hasCachedObject(kTestTrackName, AbsoluteLocation{2, 0}));

  // A session tears the fetch stream down on that error.
  EXPECT_CALL(*consumer_, reset(_));
  upstreamFetchConsumer_->reset(ResetStreamErrorCode::MALFORMED_TRACK);
}

CO_TEST_F(MoQCacheTest, TestFetchMissUpstreamCompleteHit) {
  // Test case for fetch when track is present, but no overlap
  populateCacheRange({0, 0}, {0, 1});
  expectUpstreamFetch({0, 1}, {0, 10}, 0, AbsoluteLocation{1, 0});
  auto res = co_await cache_.fetch(
      getFetch({0, 1}, {0, 10}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  expectFetchObjects({0, 1}, {0, 10}, true);
  serveCacheRangeFromUpstream({0, 1}, {0, 10});
}

CO_TEST_F(MoQCacheTest, TestFetchPartialHitBeginning) {
  populateCacheRange({0, 0}, {0, 5});
  expectFetchObjects({0, 0}, {0, 10}, true);
  expectUpstreamFetch({0, 5}, {0, 10}, 0, AbsoluteLocation{0, 10});
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {0, 10}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  EXPECT_EQ(res.value()->fetchOk().endLocation, (AbsoluteLocation{0, 10}));
  serveCacheRangeFromUpstream({0, 5}, {0, 10});
}

CO_TEST_F(MoQCacheTest, TestFetchPartialHitEnd) {
  populateCacheRange({0, 5}, {0, 10});
  expectFetchObjects({0, 0}, {0, 10}, false);
  expectUpstreamFetch({0, 0}, {0, 5}, 0, AbsoluteLocation{0, 9});
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {0, 10}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  EXPECT_EQ(res.value()->fetchOk().endLocation, (AbsoluteLocation{0, 10}));
  co_await folly::coro::co_reschedule_on_current_executor;
  serveCacheRangeFromUpstream({0, 0}, {0, 5});
}

CO_TEST_F(MoQCacheTest, TestFetchPartialHitBeginningEnd) {
  populateCacheRange({0, 0}, {0, 2});
  populateCacheRange({0, 6}, {0, 8});
  populateCacheRange({0, 9}, {0, 10});
  expectFetchObjects({0, 0}, {0, 10}, false);
  expectUpstreamFetch({0, 2}, {0, 6}, 0, AbsoluteLocation{0, 6});
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {0, 10}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  EXPECT_EQ(res.value()->fetchOk().endLocation, (AbsoluteLocation{0, 10}));
  co_await folly::coro::co_reschedule_on_current_executor;
  expectUpstreamFetch({0, 8}, {0, 9}, 0, AbsoluteLocation{0, 9});
  serveCacheRangeFromUpstream({0, 2}, {0, 6});

  co_await folly::coro::co_reschedule_on_current_executor;
  serveCacheRangeFromUpstream({0, 8}, {0, 9});
}

CO_TEST_F(MoQCacheTest, TestFetchPartialHitBeginningWholeGroup) {
  populateCacheRange({0, 0}, {0, 10});
  expectFetchObjects({0, 0}, {0, 11}, true, 10, 1, 1, true);
  expectUpstreamFetch({0, 10}, {0, 0}, 0, AbsoluteLocation{0, 10});
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {0, 0}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  EXPECT_EQ(res.value()->fetchOk().endLocation, (AbsoluteLocation{0, 10}));
  serveCacheRangeFromUpstream({0, 10}, {0, 11}, 10, 1, 1, true);
}

CO_TEST_F(MoQCacheTest, TestFetchWriteback) {
  // Test case for fetch + writeback

  expectUpstreamFetch({0, 0}, {0, 10}, 0, AbsoluteLocation{1, 0});
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {0, 10}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  expectFetchObjects({0, 0}, {0, 10}, true);
  serveCacheRangeFromUpstream({0, 0}, {0, 10});

  co_await folly::coro::co_reschedule_on_current_executor;

  expectFetchObjects({0, 0}, {0, 10}, false);
  res = co_await cache_.fetch(
      getFetch({0, 0}, {0, 10}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
}

CO_TEST_F(MoQCacheTest, TestFetchPopulatesNotExist) {
  // Test case for fetch populating OBJECT_NOT_EXIST, GROUP_NOT_EXIST
  expectUpstreamFetch({0, 0}, {2, 10}, 0, AbsoluteLocation{2, 10});
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {2, 10}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  expectFetchObjects({0, 0}, {2, 10}, true, 10, 2, 2);
  serveCacheRangeFromUpstream({0, 0}, {2, 10}, 10, 2, 2);

  co_await folly::coro::co_reschedule_on_current_executor;

  expectFetchObjects({0, 0}, {2, 10}, false, 10, 2, 2);
  res = co_await cache_.fetch(
      getFetch({0, 0}, {2, 10}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  co_return;
}

CO_TEST_F(MoQCacheTest, TestFetchOnLiveTrackNoObjects) {
  // Test case for fetch when track is live with no objects
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);

  expectUpstreamFetch({0, 0}, {0, 10}, 0, AbsoluteLocation{1, 0});
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {0, 10}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  expectFetchObjects({0, 0}, {0, 10}, true);
  serveCacheRangeFromUpstream({0, 0}, {0, 10});
}

CO_TEST_F(MoQCacheTest, TestFetchOnLiveTrackPastLargest) {
  // Test case for fetch when track is live with objects
  // Fetch 0,0-10, largest seen object on live is 0,0
  // FETCH_OK largest = 0,0, receive object 0,0
  populateCacheRange({0, 0}, {0, 1});
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);

  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {0, 10}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  EXPECT_EQ(res.value()->fetchOk().endLocation, (AbsoluteLocation{0, 1}));
  expectFetchObjects({0, 0}, {0, 1}, false);
}

// With upstream's Largest applied, a live fetch runs to it instead of the
// stale cached mark, and fetches the uncached part upstream.
CO_TEST_F(MoQCacheTest, TestLiveFetchRunsToUpstreamLargest) {
  populateCacheRange({0, 0}, {0, 5});
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);
  cache_.setTrackState(kTestTrackName, AbsoluteLocation{1, 4}, noExtensions());

  expectUpstreamFetch({0, 5}, {1, 5}, 0, AbsoluteLocation{1, 5});
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {1, 5}), trackingConsumer_, upstream_);
  CO_ASSERT_TRUE(res.hasValue());
  EXPECT_EQ(res.value()->fetchOk().endLocation, (AbsoluteLocation{1, 5}));
  expectFetchObjects({0, 0}, {1, 5}, true);
  co_await folly::coro::co_reschedule_on_current_executor;
  serveCacheRangeFromUpstream({0, 5}, {1, 5});
}

CO_TEST_F(MoQCacheTest, TestFetchEndBeyondEndOfTrack) {
  // Test case for fetch end beyond the end of track
  populateCacheRange({0, 0}, {0, 5});
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);
  writeback->datagram(
      ObjectHeader(0, 0, 5, 0, ObjectStatus::END_OF_TRACK), nullptr);
  writeback.reset();
  expectFetchObjects({0, 0}, {0, 5}, false);
  EXPECT_CALL(*consumer_, endOfTrackAndGroup(0, 0, 5))
      .WillOnce(Return(folly::unit));

  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {0, 10}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  EXPECT_TRUE(res.value()->fetchOk().endOfTrack);
  // One past the END_OF_TRACK object at {0,5}.
  EXPECT_EQ(res.value()->fetchOk().endLocation, (AbsoluteLocation{0, 6}));
}

// An end object of 0 asks for all of the end group, and End Location is an
// exclusive range end, so it stays at the group boundary.  Everything is
// cached here, so FETCH_OK goes out before any object is served.
CO_TEST_F(MoQCacheTest, TestFetchWholeEndGroupInsideCachedRangeEndLocation) {
  // Groups 0, 1 and 2, so a fetch for all of group 1 ends before the largest.
  populateCacheRange({0, 0}, {3, 0}, 10, 1, 1, true);
  expectFetchObjects({0, 0}, {2, 0}, false, 10, 1, 1, true);
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {1, 0}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  EXPECT_EQ(res.value()->fetchOk().endLocation, (AbsoluteLocation{2, 0}));
  EXPECT_FALSE(res.value()->fetchOk().endOfTrack);
  co_await folly::coro::co_reschedule_on_current_executor;
}

// A fetch running past the end of track stops at the last object and says so,
// rather than reporting the requested end.
CO_TEST_F(MoQCacheTest, TestFetchWholeEndGroupPastEndOfTrack) {
  populateCacheRange({0, 0}, {0, 5});
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);
  writeback->datagram(
      ObjectHeader(0, 0, 5, 0, ObjectStatus::END_OF_TRACK), nullptr);
  writeback.reset();

  expectFetchObjects({0, 0}, {0, 5}, false);
  EXPECT_CALL(*consumer_, endOfTrackAndGroup(0, 0, 5))
      .WillOnce(Return(folly::unit));
  // All of group 0, which runs past the end of track at {0,5}.
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {0, 0}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  EXPECT_TRUE(res.value()->fetchOk().endOfTrack);
  EXPECT_EQ(res.value()->fetchOk().endLocation, (AbsoluteLocation{0, 6}));
}

// An End Location below the fetch start is a PROTOCOL_VIOLATION at the
// receiver, so clamping to the largest object cannot take it below the start.
CO_TEST_F(MoQCacheTest, TestFetchStartsPastLargestEndLocation) {
  populateCacheRange({0, 0}, {0, 5});
  // A live track answers from what it has rather than going upstream.
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);

  EXPECT_CALL(*consumer_, endOfFetch()).WillOnce(Return(folly::unit));
  auto res = co_await cache_.fetch(
      getFetch({5, 0}, {6, 0}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  EXPECT_EQ(res.value()->fetchOk().endLocation, (AbsoluteLocation{5, 0}));
  EXPECT_FALSE(res.value()->fetchOk().endOfTrack);
  co_await folly::coro::co_reschedule_on_current_executor;
}

// A FETCH that starts past the end of track is refused without serving
// anything or going upstream.
CO_TEST_F(MoQCacheTest, TestFetchStartsPastEndOfTrack) {
  populateCacheRange({0, 0}, {0, 5});
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);
  writeback->datagram(
      ObjectHeader(0, 0, 5, 0, ObjectStatus::END_OF_TRACK), nullptr);
  writeback.reset();

  auto res = co_await cache_.fetch(
      getFetch({1, 0}, {2, 0}), trackingConsumer_, upstream_);
  CO_ASSERT_TRUE(res.hasError());
  EXPECT_EQ(res.error().errorCode, FetchErrorCode::INVALID_RANGE);
}

CO_TEST_F(MoQCacheTest, TestFetchWaitsForFetchInProgress) {
  // Test case for fetch waiting for a fetch in progress
  expectUpstreamFetch({0, 0}, {0, 10}, 0, AbsoluteLocation{1, 0})
      .via(co_await folly::coro::co_current_executor)
      .thenTry([this](auto) { serveCacheRangeFromUpstream({0, 0}, {0, 10}); });
  auto consumer2{std::make_shared<moxygen::MockFetchConsumer>()};
  expectFetchObjects({0, 0}, {0, 10}, true);
  expectFetchObjects({0, 0}, {0, 10}, false, 10, 1, 1, false, consumer2);

  auto [res1, res2] = co_await folly::coro::collectAll(
      cache_.fetch(getFetch({0, 0}, {0, 10}), trackingConsumer_, upstream_),
      cache_.fetch(getFetch({0, 0}, {0, 10}), consumer2, upstream_));
  EXPECT_TRUE(res1.hasValue());
  EXPECT_TRUE(res2.hasValue());
}

CO_TEST_F(MoQCacheTest, TestFetchWaitsForFetchInProgressMultiple) {
  // Test case for fetch waiting for a fetch in progress
  populateCacheRange({0, 1}, {0, 2});
  {
    auto exec = co_await folly::coro::co_current_executor;
    InSequence enforceOrder;
    expectUpstreamFetch({0, 0}, {0, 1}, 0, AbsoluteLocation{1, 0})
        .via(exec)
        .thenTry([this](const auto&) {
          serveCacheRangeFromUpstream({0, 0}, {0, 1});
        });
    expectUpstreamFetch({0, 2}, {0, 10}, 0, AbsoluteLocation{1, 0})
        .via(exec)
        .thenTry([this, exec](const auto&) {
          upstreamFetchConsumer_->object(0, 0, 2, makeBuf(100));
          exec->add([this] { serveCacheRangeFromUpstream({0, 3}, {0, 10}); });
        });
  }
  auto consumer2{std::make_shared<moxygen::MockFetchConsumer>()};
  expectFetchObjects({0, 0}, {0, 10}, false);
  expectFetchObjects({0, 0}, {0, 10}, true, 10, 1, 1, false, consumer2);

  auto [res1, res2] = co_await folly::coro::collectAll(
      cache_.fetch(getFetch({0, 0}, {0, 10}), trackingConsumer_, upstream_),
      cache_.fetch(getFetch({0, 0}, {0, 10}), consumer2, upstream_));
  EXPECT_TRUE(res1.hasValue());
  EXPECT_TRUE(res2.hasValue());
  //
}

CO_TEST_F(MoQCacheTest, TestFetchWaitsForFetchInProgressMiddle) {
  // Test case for fetch waiting for a fetch in progress in the middle
  auto exec = co_await folly::coro::co_current_executor;
  expectUpstreamFetch({0, 0}, {0, 10}, 0, AbsoluteLocation{1, 0})
      .via(co_await folly::coro::co_current_executor)
      .thenTry([this, exec](const auto&) {
        serveCacheRangeFromUpstream({0, 0}, {0, 6}, 10, 1, 1, false, false);
        exec->add([this] { serveCacheRangeFromUpstream({0, 6}, {0, 10}); });
      });
  auto consumer2{std::make_shared<moxygen::MockFetchConsumer>()};
  expectFetchObjects({0, 0}, {0, 10}, true);
  expectFetchObjects({0, 5}, {0, 6}, false, 10, 1, 1, false, consumer2);

  auto [res1, res2] = co_await folly::coro::collectAll(
      cache_.fetch(getFetch({0, 0}, {0, 10}), trackingConsumer_, upstream_),
      cache_.fetch(getFetch({0, 5}, {0, 6}), consumer2, upstream_));
  EXPECT_TRUE(res1.hasValue());
  EXPECT_TRUE(res2.hasValue());
}

CO_TEST_F(MoQCacheTest, TestFetchWaitsForFetchInProgressError) {
  // Test case for fetch waiting for a fetch in progress.  The fetcher
  // receives a reset and the waiter gets a miss and goes upstream.
  // FETCH_OK is sent immediately.
  populateCacheRange({0, 9}, {0, 10});
  {
    InSequence enforceOrder;
    expectUpstreamFetch({0, 0}, {0, 9}, 0, AbsoluteLocation{0, 9})
        .via(co_await folly::coro::co_current_executor)
        .thenTry([this](auto) {
          upstreamFetchConsumer_->reset(ResetStreamErrorCode::INTERNAL_ERROR);
        });
    expectUpstreamFetch(
        FetchError{0, FetchErrorCode::INTERNAL_ERROR, "borked"});
  }
  auto consumer2{std::make_shared<StrictMock<moxygen::MockFetchConsumer>>()};
  EXPECT_CALL(*consumer_, reset(_));
  EXPECT_CALL(*consumer2, reset(_));
  auto [res1, res2] = co_await folly::coro::collectAll(
      cache_.fetch(getFetch({0, 0}, {0, 10}), trackingConsumer_, upstream_),
      cache_.fetch(getFetch({0, 0}, {0, 10}), consumer2, upstream_));
  EXPECT_TRUE(res1.hasValue());
  EXPECT_TRUE(res2.hasValue());
}

CO_TEST_F(MoQCacheTest, TestFetchWaitsForFetchInProgressErrorNeedsFetchOK) {
  // Test case for fetch waiting for a fetch in progress.  The fetcher
  // receives a reset and the waiter gets a miss and goes upstream
  // FETCH_OK has not been sent
  populateCacheRange({0, 1}, {0, 2});
  {
    InSequence enforceOrder;
    expectUpstreamFetch({0, 0}, {0, 1}, 0, AbsoluteLocation{1, 0})
        .via(co_await folly::coro::co_current_executor)
        .thenTry([this](auto) {
          upstreamFetchConsumer_->reset(ResetStreamErrorCode::INTERNAL_ERROR);
        });
    expectUpstreamFetch(
        FetchError{0, FetchErrorCode::INTERNAL_ERROR, "borked"});
  }
  auto consumer2{std::make_shared<StrictMock<moxygen::MockFetchConsumer>>()};
  EXPECT_CALL(*consumer_, reset(_));
  EXPECT_CALL(*consumer2, reset(_));
  auto [res1, res2] = co_await folly::coro::collectAll(
      cache_.fetch(getFetch({0, 0}, {0, 10}), trackingConsumer_, upstream_),
      cache_.fetch(getFetch({0, 0}, {0, 10}), consumer2, upstream_));
  EXPECT_TRUE(res1.hasError());
  EXPECT_TRUE(res2.hasError());
}

CO_TEST_F(MoQCacheTest, TestUpstreamResetStream) {
  // Test case for upstream resetting the stream
  co_return;
}

CO_TEST_F(MoQCacheTest, TestConsumerObjectBlocked) {
  // Test case for consumer->object BLOCKED
  populateCacheRange({0, 0}, {0, 2});
  {
    InSequence enforceOrder;
    EXPECT_CALL(*consumer_, object(0, 0, 0, _, _, _, _))
        .WillOnce([](auto, auto, auto, auto, const auto&, auto, auto) {
          return folly::makeUnexpected(
              MoQPublishError(MoQPublishError::BLOCKED));
        });
    EXPECT_CALL(*consumer_, awaitReadyToConsume()).WillOnce([] {
      return folly::makeSemiFuture<uint64_t>(0);
    });
    expectFetchObjects({0, 1}, {0, 2}, false);
  }
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {0, 2}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  EXPECT_EQ(res.value()->fetchOk().endLocation, (AbsoluteLocation{0, 2}));
}

CO_TEST_F(MoQCacheTest, TestAwaitFails) {
  // Test case for consumer->object BLOCKED, but await fails.  This results
  // in FETCH_ERROR
  populateCacheRange({0, 0}, {0, 1});
  EXPECT_CALL(*consumer_, object(0, 0, 0, _, _, _, _))
      .WillOnce([](auto, auto, auto, auto, const auto&, auto, auto) {
        return folly::makeUnexpected(MoQPublishError(MoQPublishError::BLOCKED));
      });
  EXPECT_CALL(*consumer_, awaitReadyToConsume()).WillOnce([] {
    return folly::makeUnexpected(MoQPublishError(MoQPublishError::CANCELLED));
  });
  EXPECT_CALL(*consumer_, reset(_));
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {0, 2}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasError());
}

CO_TEST_F(MoQCacheTest, TestConsumerObjectFailsForAnotherReason) {
  // Test case for consumer->object fails for another reason (e.g., cancel)
  populateCacheRange({0, 0}, {0, 1});
  EXPECT_CALL(*consumer_, object(0, 0, 0, _, _, _, _))
      .WillOnce([](auto, auto, auto, auto, const auto&, auto, auto) {
        return folly::makeUnexpected(
            MoQPublishError(MoQPublishError::CANCELLED));
      });
  EXPECT_CALL(*consumer_, reset(_));
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {0, 2}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasError());
}

CO_TEST_F(MoQCacheTest, TestFetchCancel) {
  // Test case for invoking fetchCancel on FetchHandle
  populateCacheRange({0, 0}, {0, 1});
  auto exec = co_await folly::coro::co_current_executor;
  expectUpstreamFetch({0, 1}, {0, 10}, 0, AbsoluteLocation{1, 0})
      .via(exec)
      .thenTry([this, exec](const auto&) {
        // Simulate a delay before serving the range
        EXPECT_CALL(*upstreamFetchHandle_, fetchCancel(testing::_))
            .WillOnce([this] {
              upstreamFetchConsumer_->reset(ResetStreamErrorCode::CANCELLED);
              upstreamFetchConsumer_.reset();
            });
        exec->add([this] {
          EXPECT_EQ(upstreamFetchConsumer_, nullptr);
          // serveCacheRangeFromUpstream({0, 1}, {0, 2}, 10, 1, 1, false,
          // false);
        });
      });

  expectFetchObjects({0, 0}, {0, 1}, false);
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {0, 10}), trackingConsumer_, upstream_);

  EXPECT_CALL(*consumer_, reset(_));
  co_await folly::coro::co_reschedule_on_current_executor;
  if (res.hasValue()) {
    auto fetchHandle = res.value();
    fetchHandle->fetchCancel(); // Invoke fetchCancel on the FetchHandle
  }

  EXPECT_TRUE(res.hasValue());
  EXPECT_EQ(res.value()->fetchOk().endLocation, (AbsoluteLocation{1, 0}));
}

// A fetch cancelled while the cache waits on upstream must reset its consumer
// exactly once, although the cancelled upstream also resets the writeback.
CO_TEST_F(MoQCacheTest, FetchCancelledDuringUpstreamFetchResetsOnce) {
  populateCacheRange({0, 0}, {0, 1});
  folly::coro::Baton upstreamEntered;
  expectUpstreamFetchUntilCancelled(upstreamEntered);
  expectFetchObjects({0, 0}, {0, 1}, false);
  EXPECT_CALL(*consumer_, reset(ResetStreamErrorCode::CANCELLED)).Times(1);

  folly::CancellationSource cancelSource;
  auto fetchFut =
      folly::coro::co_withExecutor(
          co_await folly::coro::co_current_executor,
          folly::coro::co_withCancellation(
              cancelSource.getToken(),
              cache_.fetch(
                  getFetch({0, 0}, {0, 10}), trackingConsumer_, upstream_)))
          .start();
  co_await upstreamEntered;
  cancelSource.requestCancellation();
  auto res = co_await folly::coro::co_awaitTry(std::move(fetchFut));
  EXPECT_TRUE(res.hasException<folly::OperationCancelled>());
  co_await folly::coro::co_reschedule_on_current_executor;
}

// fetchCancel() on the cache's handle while an upstream interval is streaming
// must reset the consumer exactly once, although the upstream handle's cancel
// also resets the writeback.
CO_TEST_F(MoQCacheTest, FetchHandleCancelDuringUpstreamIntervalResetsOnce) {
  populateCacheRange({0, 0}, {0, 1});
  populateCacheRange({0, 5}, {0, 6});
  auto exec = co_await folly::coro::co_current_executor;
  folly::coro::Baton upstreamStreaming;
  expectUpstreamFetch({0, 1}, {0, 5}, false, AbsoluteLocation{0, 5})
      .via(exec)
      .thenTry([this, &upstreamStreaming](const auto&) {
        EXPECT_CALL(*upstreamFetchHandle_, fetchCancel(testing::_))
            .WillOnce([this] {
              upstreamFetchConsumer_->reset(ResetStreamErrorCode::CANCELLED);
            });
        upstreamStreaming.post();
      });
  expectFetchObjects({0, 0}, {0, 1}, false);
  EXPECT_CALL(*consumer_, reset(ResetStreamErrorCode::CANCELLED)).Times(1);

  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {0, 6}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  co_await upstreamStreaming;
  co_await folly::coro::co_reschedule_on_current_executor;
  if (res.hasValue()) {
    res.value()->fetchCancel();
  }
  co_await folly::coro::co_reschedule_on_current_executor;
  co_await folly::coro::co_reschedule_on_current_executor;
}

// A fetch cancelled while it waits on another fetch's writeback must stop
// there: no second upstream fetch and no endOfFetch() after its reset.
CO_TEST_F(MoQCacheTest, FetchCancelledWhileWaitingForWritebackStops) {
  auto exec = co_await folly::coro::co_current_executor;
  folly::coro::Baton firstEntered;
  expectUpstreamFetchUntilCancelled(firstEntered);
  folly::CancellationSource firstCancel;
  auto first =
      folly::coro::co_withExecutor(
          exec,
          folly::coro::co_withCancellation(
              firstCancel.getToken(),
              cache_.fetch(
                  getFetch({0, 0}, {0, 10}), trackingConsumer_, upstream_)))
          .start();
  co_await firstEntered;

  auto consumer2 = std::make_shared<StrictMock<MockFetchConsumer>>();
  EXPECT_CALL(*consumer2, reset(ResetStreamErrorCode::CANCELLED)).Times(1);
  folly::CancellationSource secondCancel;
  auto second =
      folly::coro::co_withExecutor(
          exec,
          folly::coro::co_withCancellation(
              secondCancel.getToken(),
              cache_.fetch(getFetch({0, 0}, {0, 10}), consumer2, upstream_)))
          .start();
  co_await folly::coro::co_reschedule_on_current_executor;
  secondCancel.requestCancellation();

  EXPECT_CALL(*consumer_, reset(ResetStreamErrorCode::CANCELLED)).Times(1);
  firstCancel.requestCancellation();
  (void)co_await folly::coro::co_awaitTry(std::move(first));
  (void)co_await folly::coro::co_awaitTry(std::move(second));
}

CO_TEST_F(MoQCacheTest, TestFetchPopulatesNotExistObjectsAndGroups) {
  // Test case for fetch populating OBJECT_NOT_EXIST via Prior Object ID Gap
  // extension, and GROUP_NOT_EXIST via Prior Group ID Gap extension
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);

  // Send object 1 with Prior Object ID Gap = 1 to indicate object 0 doesn't
  // exist
  ObjectHeader header1(0, 0, 1, 0, ObjectStatus::END_OF_GROUP);
  header1.extensions = makeObjectGapExtensions(1);
  writeback->objectStream(header1, nullptr);

  // Send object 0 in group 2 with Prior Group ID Gap = 1 to indicate group 1
  // doesn't exist. This also marks the end of track.
  ObjectHeader header2(2, 0, 0, 0, ObjectStatus::END_OF_TRACK);
  header2.extensions = makeGroupGapExtensions(1);
  writeback->objectStream(header2, nullptr);
  writeback.reset();

  // With gap skipping in next(), the last object gets fin=true
  EXPECT_CALL(*consumer_, endOfGroup(0, 0, 1, true))
      .WillOnce(Return(folly::unit));
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {1, 0}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  // Group 1 does not exist, so the requested end is inside the track.
  EXPECT_EQ(res.value()->fetchOk().endLocation, (AbsoluteLocation{2, 0}));
}

TEST_F(MoQCacheTest, TestInvalidCacheUpdateFails) {
  // Populate the cache with OBJECT_NOT_EXIST for groups 0-4 (object 0 in each)
  // using Prior Group ID Gap extension: send object in group 5 with gap=5.
  // Group gaps are recorded as OBJECT_NOT_EXIST for object 0 in each group.
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);
  ObjectHeader header5(5, 0, 0, 0, 10);
  header5.extensions = makeGroupGapExtensions(5);
  writeback->objectStream(header5, makeBuf(10));
  // leave an unknown gap at 6, we use it later to test other APIs
  writeback->objectStream(
      ObjectHeader(7, 0, 0, 0, ObjectStatus::END_OF_TRACK), nullptr);

  writeback.reset();

  // Attempt to overwrite the objects with normal objects using datagram
  writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);

  // Attempt to overwrite missing objects with normal objects using objectStream
  auto result =
      writeback->objectStream(ObjectHeader(0, 0, 0, 0, 100), makeBuf(100));
  EXPECT_TRUE(result.hasError());
  EXPECT_EQ(result.error().code, MoQPublishError::MALFORMED_TRACK);

  result = writeback->datagram(ObjectHeader(1, 0, 0, 0, 100), makeBuf(100));
  EXPECT_TRUE(result.hasError());
  EXPECT_EQ(result.error().code, MoQPublishError::MALFORMED_TRACK);

  result = writeback->objectStream(
      ObjectHeader(2, 0, 0, 0, ObjectStatus::END_OF_GROUP), nullptr);
  EXPECT_TRUE(result.hasError());
  EXPECT_EQ(result.error().code, MoQPublishError::MALFORMED_TRACK);

  result = writeback->objectStream(ObjectHeader(3, 0, 0, 0, 100), makeBuf(100));
  EXPECT_TRUE(result.hasError());
  EXPECT_EQ(result.error().code, MoQPublishError::MALFORMED_TRACK);

  result = writeback->objectStream(
      ObjectHeader(4, 0, 0, 0, ObjectStatus::END_OF_TRACK), nullptr);
  EXPECT_TRUE(result.hasError());
  EXPECT_EQ(result.error().code, MoQPublishError::MALFORMED_TRACK);

  // Payload size changed
  result = writeback->objectStream(ObjectHeader(5, 0, 0, 0, 20), makeBuf(20));
  EXPECT_TRUE(result.hasError());
  EXPECT_EQ(result.error().code, MoQPublishError::MALFORMED_TRACK);

  // Beyond End of track
  result = writeback->objectStream(ObjectHeader(8, 0, 0, 0, 20), makeBuf(20));
  EXPECT_TRUE(result.hasError());
  EXPECT_EQ(result.error().code, MoQPublishError::MALFORMED_TRACK);

  // End of track not largest
  result = writeback->objectStream(
      ObjectHeader(5, 0, 1, 0, ObjectStatus::END_OF_TRACK), makeBuf(20));
  EXPECT_TRUE(result.hasError());
  EXPECT_EQ(result.error().code, MoQPublishError::MALFORMED_TRACK);

  // Test the rest of the writeback APIs while we're here
  result = writeback->beginSubgroup(5, 0, 0).value()->endOfSubgroup();
  EXPECT_FALSE(result.hasError());

  writeback->beginSubgroup(6, 0, 0).value()->checkpoint();
  writeback->beginSubgroup(6, 0, 0).value()->reset(
      ResetStreamErrorCode::CANCELLED);
  writeback->publishDone(
      {RequestID(0), PublishDoneStatusCode::SUBSCRIPTION_ENDED, 0, ""});

  writeback.reset();
}

CO_TEST_F(MoQCacheTest, TestUpstreamFetchPartialWriteAndReset) {
  // Initiate an upstream fetch for one object
  expectUpstreamFetch({0, 0}, {0, 1}, 0, AbsoluteLocation{0, 0})
      .via(co_await folly::coro::co_current_executor)
      .thenTry([this](auto) {
        // Partially write the object using beginObject
        upstreamFetchConsumer_->beginObject(0, 0, 0, 100, makeBuf(50));
        // Followed by a reset
        upstreamFetchConsumer_->reset(ResetStreamErrorCode::CANCELLED);
      });

  // Expect the consumer to reset
  EXPECT_CALL(*consumer_, beginObject(0, 0, 0, 100, _, _))
      .WillOnce(Return(folly::unit));
  EXPECT_CALL(*consumer_, reset(_));

  // Perform the fetch
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {0, 1}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());

  co_await folly::coro::co_reschedule_on_current_executor;

  // A subsequent fetch for the same object goes upstream and succeeds
  expectUpstreamFetch({0, 0}, {0, 1}, 0, AbsoluteLocation{0, 1});
  expectFetchObjects({0, 0}, {0, 1}, true);

  res = co_await cache_.fetch(
      getFetch({0, 0}, {0, 1}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  EXPECT_EQ(res.value()->fetchOk().endLocation, (AbsoluteLocation{0, 1}));

  co_await folly::coro::co_reschedule_on_current_executor;
  serveCacheRangeFromUpstream({0, 0}, {0, 1});
}

CO_TEST_F(MoQCacheTest, TestUpstreamServesObjectWithGap) {
  // Test case for upstream serving an object with a gap before it.
  // When fetching objects 1-3 and upstream serves object 2, the cache
  // should automatically mark object 1 as not existing (implicit gap).
  populateCacheRange({0, 0}, {0, 1});

  // Expect upstream fetch to be called starting from object 1
  // Upstream sends object 2 (skipping object 1) - implicit gap handling
  // marks object 1 as not existing
  expectUpstreamFetch({0, 1}, {0, 3}, 0, AbsoluteLocation{0, 2})
      .via(co_await folly::coro::co_current_executor)
      .thenTry([this](auto) {
        // Serve object 2 directly with a gap extension (which is technically
        // redundant)
        upstreamFetchConsumer_->object(
            0, 0, 2, makeBuf(100), makeObjectGapExtensions(1), true);
      });

  EXPECT_CALL(
      *consumer_, object(0, 0, 2, HasChainDataLengthOf(100), _, true, _))
      .WillOnce(Return(folly::unit));
  // Perform the fetch
  auto res = co_await cache_.fetch(
      getFetch({0, 1}, {0, 3}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  EXPECT_EQ(res.value()->fetchOk().endLocation, (AbsoluteLocation{0, 2}));
}

CO_TEST_F(MoQCacheTest, TestUpstreamServesGroupWithGap) {
  // Test case for upstream serving an object in a group with gaps before it.
  // When fetching from group 1 and upstream serves group 2, the cache
  // should automatically mark group 1 as not existing (implicit gap).
  populateCacheRange({0, 0}, {0, 1});

  // Expect upstream fetch to be called starting from group 1
  // Upstream sends object in group 2 (skipping group 1) - implicit gap
  // handling marks group 1 as not existing
  expectUpstreamFetch({1, 0}, {2, 1}, 0, AbsoluteLocation{2, 0})
      .via(co_await folly::coro::co_current_executor)
      .thenTry([this](auto) {
        // Serve object in group 2 - has a gap extension which is technically
        // redundant
        upstreamFetchConsumer_->object(
            2, 0, 0, makeBuf(100), makeGroupGapExtensions(1), true);
      });

  EXPECT_CALL(
      *consumer_, object(2, 0, 0, HasChainDataLengthOf(100), _, true, _))
      .WillOnce(Return(folly::unit));
  // Perform the fetch
  auto res = co_await cache_.fetch(
      getFetch({1, 0}, {2, 1}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  EXPECT_EQ(res.value()->fetchOk().endLocation, (AbsoluteLocation{2, 0}));
}

// A FETCH response has no END_OF_TRACK object, so the FETCH_OK flag is the
// only way the cache learns the track ended inside the range.  The replay
// below has to answer from cache and carry the flag forward.
CO_TEST_F(MoQCacheTest, TestUpstreamFetchOkEndOfTrackIsCached) {
  expectUpstreamFetch({0, 0}, {0, 5}, /*endOfTrack=*/1, AbsoluteLocation{0, 5});
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {0, 5}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  expectFetchObjects({0, 0}, {0, 5}, true);
  serveCacheRangeFromUpstream({0, 0}, {0, 5});

  co_await folly::coro::co_reschedule_on_current_executor;

  // A range running past the end of track is answered entirely from cache.
  expectFetchObjects({0, 0}, {0, 5}, false);
  auto res2 = co_await cache_.fetch(
      getFetch({0, 0}, {0, 10}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res2.hasValue());
  EXPECT_TRUE(res2.value()->fetchOk().endOfTrack);
  EXPECT_EQ(res2.value()->fetchOk().endLocation, (AbsoluteLocation{0, 5}));
}

CO_TEST_F(MoQCacheTest, TestUpstreamServesEndOfTrack) {
  // Test case for upstream serving END_OF_TRACK

  // Expect upstream fetch to be called with the specified range
  expectUpstreamFetch({0, 0}, {2, 1}, 0, AbsoluteLocation{2, 0})
      .via(co_await folly::coro::co_current_executor)
      .thenTry([this](auto) {
        // Include a checkpoint before endOfTrackAndGroup for coverage
        // group 0 and 1 implicitly do not exist
        upstreamFetchConsumer_->checkpoint();
        // Send endOfTrackAndGroup at group 2, object 0
        upstreamFetchConsumer_->endOfTrackAndGroup(2, 0, 0);
      });

  // Expect the consumer to handle the served statuses
  EXPECT_CALL(*consumer_, checkpoint());
  EXPECT_CALL(*consumer_, endOfTrackAndGroup(2, 0, 0))
      .WillOnce(Return(folly::unit));
  // Perform the fetch
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {2, 1}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  EXPECT_EQ(res.value()->fetchOk().endLocation, (AbsoluteLocation{2, 0}));
}

CO_TEST_F(MoQCacheTest, TestPopulateObjectUsingBeginObjectAndObjectPayload) {
  // Test case for populating an object using beginObject and objectPayload

  // Create a writeback for the test track
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);

  // Begin an object with a specific size
  auto subgroupConsumer = writeback->beginSubgroup(0, 0, 0).value();
  subgroupConsumer->beginObject(0, 100, makeBuf(50));

  // Provide the payload for the object
  auto status = subgroupConsumer->objectPayload(makeBuf(50), false);
  EXPECT_FALSE(status.hasError());

  // End the object and the subgroup
  subgroupConsumer->endOfTrackAndGroup(0);
  writeback.reset();

  // Verify that the object was populated correctly
  expectFetchObjects({0, 0}, {0, 1}, false);
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {0, 1}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  EXPECT_EQ(res.value()->fetchOk().endLocation, (AbsoluteLocation{0, 1}));
}

// An object large enough to span reads is re-delivered a chunk at a time, so
// the first chunk is shorter than the copy already in cache.  That is not a
// payload mismatch, and treating it as one resets the upstream subgroup.
CO_TEST_F(MoQCacheTest, TestRecacheStreamedObjectWithPartialFirstChunk) {
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);
  writeback->objectStream(ObjectHeader(0, 0, 0, 0, 200), makeBuf(200));
  writeback.reset();

  writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);
  auto subgroupConsumer = writeback->beginSubgroup(0, 0, 0).value();
  auto res = subgroupConsumer->beginObject(0, 200, makeBuf(50));
  EXPECT_FALSE(res.hasError());
  auto status = subgroupConsumer->objectPayload(makeBuf(150), false);
  EXPECT_FALSE(status.hasError());
  writeback.reset();

  // The re-delivered object is whole again, not truncated to the first chunk.
  EXPECT_CALL(*consumer_, object(0, 0, 0, HasChainDataLengthOf(200), _, _, _))
      .WillOnce(Return(folly::unit));
  auto fetchRes = co_await cache_.fetch(
      getFetch({0, 0}, {0, 1}), trackingConsumer_, upstream_);
  EXPECT_TRUE(fetchRes.hasValue());
  co_await folly::coro::co_reschedule_on_current_executor;
}

// A streamed object's chunks are cached in arrival order.
CO_TEST_F(MoQCacheTest, TestStreamedObjectChunksCachedInOrder) {
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);
  auto subgroupConsumer = writeback->beginSubgroup(0, 0, 0).value();
  EXPECT_FALSE(
      subgroupConsumer->beginObject(0, 9, folly::IOBuf::copyBuffer("aaa"))
          .hasError());
  EXPECT_FALSE(
      subgroupConsumer->objectPayload(folly::IOBuf::copyBuffer("bbb"), false)
          .hasError());
  EXPECT_FALSE(
      subgroupConsumer->objectPayload(folly::IOBuf::copyBuffer("ccc"), false)
          .hasError());
  writeback.reset();

  EXPECT_CALL(*consumer_, object(0, 0, 0, HasPayload("aaabbbccc"), _, _, _))
      .WillOnce(Return(folly::unit));
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {0, 1}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  co_await folly::coro::co_reschedule_on_current_executor;
}

CO_TEST_F(MoQCacheTest, TestUpstreamFetchedObjectChunksCachedInOrder) {
  expectUpstreamFetch({0, 0}, {0, 1}, 0, AbsoluteLocation{0, 0})
      .via(co_await folly::coro::co_current_executor)
      .thenTry([this](auto) {
        upstreamFetchConsumer_->beginObject(
            0, 0, 0, 9, folly::IOBuf::copyBuffer("aaa"));
        upstreamFetchConsumer_->objectPayload(
            folly::IOBuf::copyBuffer("bbb"), false);
        upstreamFetchConsumer_->objectPayload(
            folly::IOBuf::copyBuffer("ccc"), true);
      });
  EXPECT_CALL(*consumer_, beginObject(0, 0, 0, 9, _, _))
      .WillOnce(Return(folly::unit));
  EXPECT_CALL(*consumer_, objectPayload(_, _))
      .Times(2)
      .WillRepeatedly(Return(ObjectPublishStatus::IN_PROGRESS));
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {0, 1}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());

  EXPECT_CALL(*consumer_, object(0, 0, 0, HasPayload("aaabbbccc"), _, _, _))
      .WillOnce(Return(folly::unit));
  res = co_await cache_.fetch(
      getFetch({0, 0}, {0, 1}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  co_await folly::coro::co_reschedule_on_current_executor;
}

// Re-delivery leaves the cached copy incomplete until its last chunk lands.
// A fetch in that window has to treat the object as a miss and move past it;
// cachedContent still advertising the location stalls the fetch loop.
CO_TEST_F(MoQCacheTest, TestFetchWhileCachedObjectIsBeingRecached) {
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);
  writeback->objectStream(ObjectHeader(0, 0, 0, 0, 200), makeBuf(200));
  writeback.reset();

  // Start re-delivering the same object and stop before the last chunk.
  writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);
  auto subgroupConsumer = writeback->beginSubgroup(0, 0, 0).value();
  EXPECT_FALSE(subgroupConsumer->beginObject(0, 200, makeBuf(50)).hasError());

  // Reaching upstream at all is the point: the object is a miss, and the
  // fetch has to get past it to the end of the range.
  expectUpstreamFetch(FetchError{0, FetchErrorCode::DOES_NOT_EXIST, "gone"});
  EXPECT_CALL(*consumer_, reset(_));
  // The track is live, so FETCH_OK goes out up front and the objects are
  // served on a detached task.
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {0, 1}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  co_await folly::coro::co_reschedule_on_current_executor;
}

CO_TEST_F(MoQCacheTest, TestUpstreamFetchUsingBeginObjectAndObjectPayload) {
  // Test case for upstream fetch using beginObject and objectPayload

  // Expect upstream fetch to be called with the specified range.  Two objects
  // are served below, so the range has to cover both.
  expectUpstreamFetch({0, 0}, {0, 2}, 0, AbsoluteLocation{0, 0})
      .via(co_await folly::coro::co_current_executor)
      .thenTry([this](auto) {
        // Begin an object with a specific size
        upstreamFetchConsumer_->beginObject(0, 0, 0, 100, makeBuf(50));
        auto status = upstreamFetchConsumer_->objectPayload(makeBuf(50), false);
        EXPECT_FALSE(status.hasError());
        upstreamFetchConsumer_->beginObject(0, 0, 1, 100, nullptr);
        status = upstreamFetchConsumer_->objectPayload(makeBuf(100), true);
        EXPECT_FALSE(status.hasError());
      });

  // Expect the consumer to handle the served object
  EXPECT_CALL(*consumer_, beginObject(0, 0, 0, 100, _, _))
      .WillOnce(Return(folly::unit));
  EXPECT_CALL(*consumer_, objectPayload(_, false))
      .WillOnce(Return(ObjectPublishStatus::DONE));
  EXPECT_CALL(*consumer_, beginObject(0, 0, 1, 100, _, _))
      .WillOnce(Return(folly::unit));
  EXPECT_CALL(*consumer_, objectPayload(_, true))
      .WillOnce(Return(ObjectPublishStatus::DONE));
  // Perform the fetch
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {0, 2}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  EXPECT_EQ(res.value()->fetchOk().endLocation, (AbsoluteLocation{0, 0}));
}

CO_TEST_F(MoQCacheTest, TestSplitObjectNotMarkedNonexistentByNextObject) {
  expectUpstreamFetch({0, 0}, {0, 2}, 0, AbsoluteLocation{0, 1})
      .via(co_await folly::coro::co_current_executor)
      .thenTry([this](const auto&) {
        upstreamFetchConsumer_->beginObject(0, 0, 0, 100, makeBuf(50));
        upstreamFetchConsumer_->objectPayload(makeBuf(50), false);
        upstreamFetchConsumer_->object(
            0, 0, 1, makeBuf(100), noExtensions(), true);
      });
  EXPECT_CALL(*consumer_, beginObject(0, 0, 0, 100, _, _))
      .WillOnce(Return(folly::unit));
  EXPECT_CALL(*consumer_, objectPayload(_, false))
      .WillOnce(Return(ObjectPublishStatus::DONE));
  EXPECT_CALL(*consumer_, object(0, _, 1, _, _, true, _))
      .WillOnce(Return(folly::unit))
      .RetiresOnSaturation();
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {0, 2}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  co_await folly::coro::co_reschedule_on_current_executor;

  // Replayed from cache, the split object must come back as itself.
  EXPECT_CALL(*consumer_, object(0, _, 0, _, _, false, _))
      .WillOnce(Return(folly::unit));
  EXPECT_CALL(*consumer_, object(0, _, 1, _, _, true, _))
      .WillOnce(Return(folly::unit));
  auto res2 = co_await cache_.fetch(
      getFetch({0, 0}, {0, 2}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res2.hasValue());
}

CO_TEST_F(MoQCacheTest, TestObjectPayloadMarksRemainingAsNonexistent) {
  // Fetch for [0,0] - [0,2] exclusive (objects 0 and 1)
  // Upstream returns only object 0 via beginObject + objectPayload with
  // finFetch=true Object 1 should be marked as nonexistent
  expectUpstreamFetch({0, 0}, {0, 2}, 0, AbsoluteLocation{0, 2})
      .via(co_await folly::coro::co_current_executor)
      .thenTry([this](const auto&) {
        // Send only object 0, then finish the fetch
        upstreamFetchConsumer_->beginObject(0, 0, 0, 100, makeBuf(50));
        auto status = upstreamFetchConsumer_->objectPayload(
            makeBuf(50), /*finSubgroup=*/true);
        EXPECT_FALSE(status.hasError());
      });

  // Expect the consumer to receive object 0
  EXPECT_CALL(*consumer_, beginObject(0, 0, 0, 100, _, _))
      .WillOnce(Return(folly::unit));
  EXPECT_CALL(*consumer_, objectPayload(_, true))
      .WillOnce(Return(ObjectPublishStatus::DONE));

  // Perform the fetch
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {0, 2}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  EXPECT_EQ(res.value()->fetchOk().endLocation, (AbsoluteLocation{0, 2}));

  // Subsequent fetch for [0,1] - [0,2] should return cached non-existence
  // (no upstream call, just endOfFetch)
  EXPECT_CALL(*consumer_, endOfFetch()).WillOnce(Return(folly::unit));

  auto res2 = co_await cache_.fetch(
      getFetch({0, 1}, {0, 2}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res2.hasValue());
  // Nothing was served, so the response ends where it started.
  EXPECT_EQ(res2.value()->fetchOk().endLocation, (AbsoluteLocation{0, 1}));
}

CO_TEST_F(MoQCacheTest, TestPopulateCacheWithBeginSubgroupAndFetch) {
  // Create a writeback for the test track
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);

  // Use beginSubgroup to populate cache with objects 0 and 1, then END_OF_TRACK
  auto subgroupConsumer = writeback->beginSubgroup(0, 0, 0).value();
  subgroupConsumer->object(1, makeBuf(100), makeObjectGapExtensions(1));
  subgroupConsumer->endOfSubgroup();
  writeback.reset();

  // Verify that the objects were populated correctly
  expectFetchObjects({0, 1}, {0, 2}, false);
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {0, 2}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  EXPECT_EQ(res.value()->fetchOk().endLocation, (AbsoluteLocation{0, 2}));
}

CO_TEST_F(MoQCacheTest, TestPartialCacheMissBeginningNoObjectsUpstream) {
  populateCacheRange({0, 6}, {0, 9});

  // Expect upstream fetch for the cache miss portion, returns empty stream
  auto upstreamFetchOk = FetchOk{0, GroupOrder::OldestFirst, false, {0, 6}};
  expectUpstreamFetch(upstreamFetchOk);

  // Expect consumer to receive objects 6, 7, 8 from cache
  expectFetchObjects({0, 6}, {0, 9}, false);

  // Perform the first fetch
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {0, 9}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  EXPECT_EQ(res.value()->fetchOk().endLocation, (AbsoluteLocation{0, 9}));

  // Second fetch: fetch only {0,0} to {0,5} - no upstream call, no objects
  EXPECT_CALL(*consumer_, endOfFetch()).WillOnce(Return(folly::unit));

  auto res2 = co_await cache_.fetch(
      getFetch({0, 0}, {0, 5}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res2.hasValue());
  EXPECT_EQ(res2.value()->fetchOk().endLocation, (AbsoluteLocation{0, 5}));
}

CO_TEST_F(MoQCacheTest, TestUpstreamReturnsNoObjectsTail) {
  // Cache has objects 0-9 in group 0
  populateCacheRange({0, 0}, {0, 10});

  // Expect upstream fetch for the cache miss portion, returns empty stream
  auto upstreamFetchOk = FetchOk{0, GroupOrder::OldestFirst, false, {2, 5}};
  expectUpstreamFetch(upstreamFetchOk);

  // Expect consumer to receive objects 0-9 from cache, then endOfFetch
  expectFetchObjects({0, 0}, {0, 10}, true);

  // Perform the first fetch
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {2, 5}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  EXPECT_EQ(res.value()->fetchOk().endLocation, (AbsoluteLocation{2, 5}));

  // Second fetch: fetch only the tail {1,0} to {2,5} - all NOT_EXIST
  // No upstream call, no objects served
  EXPECT_CALL(*consumer_, endOfFetch()).WillOnce(Return(folly::unit));

  auto res2 = co_await cache_.fetch(
      getFetch({1, 0}, {2, 5}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res2.hasValue());
  // Nothing was served, so the response ends where it started.
  EXPECT_EQ(res2.value()->fetchOk().endLocation, (AbsoluteLocation{1, 0}));
}

CO_TEST_F(MoQCacheTest, TestFullCacheMissNoObjectsUpstream) {
  // No objects in cache - full cache miss
  // Upstream returns FetchOk with empty stream (no objects exist)
  auto upstreamFetchOk = FetchOk{0, GroupOrder::OldestFirst, false, {0, 5}};
  expectUpstreamFetch(upstreamFetchOk);

  // Consumer should receive endOfFetch (empty stream)
  EXPECT_CALL(*consumer_, endOfFetch()).WillOnce(Return(folly::unit));

  // Perform the fetch - should return FetchOk (not error)
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {0, 5}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  EXPECT_EQ(res.value()->fetchOk().endLocation, (AbsoluteLocation{0, 5}));

  // Second fetch: same range should be served from cache (all NOT_EXIST)
  EXPECT_CALL(*consumer_, endOfFetch()).WillOnce(Return(folly::unit));

  auto res2 = co_await cache_.fetch(
      getFetch({0, 0}, {0, 5}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res2.hasValue());
  // The track has no largest object to clamp against, so End Location is the
  // requested end even though the range turned out to be empty.
  EXPECT_EQ(res2.value()->fetchOk().endLocation, (AbsoluteLocation{0, 5}));
}

// Repeating a FETCH has to report the End Location the first one did.  The
// cache knows the largest object it holds, which is not the track's Largest,
// so it must not clamp the requested end down to it.
CO_TEST_F(MoQCacheTest, TestFetchOkEndLocationPastLargestCachedObject) {
  // Group 2 carries objects 0-9.  Both fetches ask for object 10 as well, and
  // upstream leaves it out of the response.
  expectUpstreamFetch({2, 0}, {2, 11}, false, AbsoluteLocation{2, 11});
  auto res = co_await cache_.fetch(
      getFetch({2, 0}, {2, 11}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  EXPECT_EQ(res.value()->fetchOk().endLocation, (AbsoluteLocation{2, 11}));
  expectFetchObjects({2, 0}, {2, 10}, true);
  serveCacheRangeFromUpstream({2, 0}, {2, 10});

  // Served from cache, so the last object carries the fin instead.
  expectFetchObjects({2, 0}, {2, 10}, false);
  auto res2 = co_await cache_.fetch(
      getFetch({2, 0}, {2, 11}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res2.hasValue());
  EXPECT_EQ(res2.value()->fetchOk().endLocation, (AbsoluteLocation{2, 11}));
}

// Unit tests for cache hits, cache miss, and partial hits/misses spanning
// groups

CO_TEST_F(MoQCacheTest, TestFetchAllHitAcrossGroups) {
  // Populate two groups fully in cache: group 0 [0,0-0,10), group 1 [1,0-1,10)
  populateCacheRange({0, 0}, {2, 10}, 10, 1, 1, true);
  // Expect all objects to be served from cache, no upstream
  expectFetchObjects({0, 0}, {2, 10}, false, 10, 1, 1, true);
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {2, 10}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  EXPECT_EQ(res.value()->fetchOk().endLocation, (AbsoluteLocation{2, 10}));
}

CO_TEST_F(MoQCacheTest, TestFetchAllMissAcrossGroups) {
  // Test case for fetch when track is present, but no overlap
  // populateCacheRange({0, 0}, {0, 1});
  expectUpstreamFetch({0, 0}, {2, 10}, 0, AbsoluteLocation{2, 10});
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {2, 10}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  expectFetchObjects({0, 0}, {2, 10}, true, 10, 1, 1, true);
  serveCacheRangeFromUpstream({0, 0}, {2, 10}, 10, 1, 1, true);
}

CO_TEST_F(MoQCacheTest, TestFetchPartialHitBeginningAcrossGroups) {
  populateCacheRange({0, 0}, {1, 5}, 10, 1, 1, true);
  expectUpstreamFetch({1, 5}, {2, 6}, 0, AbsoluteLocation{2, 6});
  expectFetchObjects({0, 0}, {1, 5}, false, 10, 1, 1, true);
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {2, 6}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  EXPECT_EQ(res.value()->fetchOk().endLocation, (AbsoluteLocation{2, 6}));
  expectFetchObjects({1, 5}, {2, 6}, true, 10, 1, 1, true);
  serveCacheRangeFromUpstream({1, 5}, {2, 6}, 10, 1, 1, true);
}

CO_TEST_F(MoQCacheTest, TestFetchPartialHitEndAcrossGroups) {
  populateCacheRange({1, 5}, {2, 10}, 10, 1, 1, true);
  expectFetchObjects({0, 0}, {2, 10}, false, 10, 1, 1, true);
  expectUpstreamFetch({0, 0}, {1, 5}, 0, AbsoluteLocation{2, 9});
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {2, 10}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  EXPECT_EQ(res.value()->fetchOk().endLocation, (AbsoluteLocation{2, 10}));
  co_await folly::coro::co_reschedule_on_current_executor;
  serveCacheRangeFromUpstream({0, 0}, {1, 5}, 10, 1, 1, true);
}

CO_TEST_F(MoQCacheTest, TestFetchPartialHitMiddleAcrossGroups) {
  // Cache: group 0 [0,0-0,10), group 2 [2,0-2,5)
  populateCacheRange({0, 0}, {0, 8});
  populateCacheRange({2, 2}, {2, 5});
  // Upstream needed for [0,10-2,0)
  expectFetchObjects({0, 0}, {2, 5}, false, 10, 1, 1, true);
  expectUpstreamFetch({0, 8}, {2, 2}, 0, AbsoluteLocation{2, 2});
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {2, 5}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  EXPECT_EQ(res.value()->fetchOk().endLocation, (AbsoluteLocation{2, 5}));
  co_await folly::coro::co_reschedule_on_current_executor;
  serveCacheRangeFromUpstream({0, 8}, {2, 2}, 10, 1, 1, true);
}

CO_TEST_F(MoQCacheTest, TestFetchMissSingleGroupBoundary) {
  // Cache: group 0 [0,0-0,5)
  populateCacheRange({0, 0}, {0, 5});
  // Upstream needed for [0,5-1,3)
  expectFetchObjects({0, 0}, {1, 3}, true);
  expectUpstreamFetch({0, 5}, {1, 3}, 0, AbsoluteLocation{1, 3});
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {1, 3}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  EXPECT_EQ(res.value()->fetchOk().endLocation, (AbsoluteLocation{1, 3}));
  serveCacheRangeFromUpstream({0, 5}, {1, 3});
}

CO_TEST_F(MoQCacheTest, TestFetchPartialHitBeginningEndAcrossGroups) {
  // Cache: group 0 [0,0-0,2), group 1 [1,6-1,8), group 2 [2,9-2,10)
  populateCacheRange({0, 0}, {0, 2});
  populateCacheRange({1, 6}, {1, 8});
  populateCacheRange({2, 9}, {2, 10});
  expectFetchObjects({0, 0}, {2, 10}, false, 10, 1, 1, true);
  expectUpstreamFetch({0, 2}, {1, 6}, 0, AbsoluteLocation{1, 6});
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {2, 10}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  EXPECT_EQ(res.value()->fetchOk().endLocation, (AbsoluteLocation{2, 10}));
  co_await folly::coro::co_reschedule_on_current_executor;
  expectUpstreamFetch({1, 8}, {2, 9}, 0, AbsoluteLocation{2, 9});
  serveCacheRangeFromUpstream({0, 2}, {1, 6}, 10, 1, 1, true);

  co_await folly::coro::co_reschedule_on_current_executor;
  serveCacheRangeFromUpstream({1, 8}, {2, 9}, 10, 1, 1, true);
}

CO_TEST_F(MoQCacheTest, TestFetchPartialHitBeginningWholeGroupAcrossGroups) {
  // Cache: group 0 [0,0-0,10), group 1 [1,0-1,10)
  populateCacheRange({0, 0}, {1, 10}, 10, 1, 1, true);
  expectFetchObjects({0, 0}, {2, 0}, true, 10, 1, 1, true);
  expectUpstreamFetch({1, 10}, {2, 0}, 0, AbsoluteLocation{1, 10});
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {2, 0}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  EXPECT_EQ(res.value()->fetchOk().endLocation, (AbsoluteLocation{1, 10}));
  serveCacheRangeFromUpstream({1, 10}, {2, 0}, 10, 1, 1, true);
}

CO_TEST_F(MoQCacheTest, TestFetchMissNoTrackUpstreamCompleteHitAcrossGroups) {
  // Test case for fetch when no track is present, full range served by upstream
  // across groups
  expectUpstreamFetch({0, 0}, {2, 10}, 0, AbsoluteLocation{2, 10});
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {2, 10}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  expectFetchObjects({0, 0}, {2, 10}, true, 10, 1, 1, true);
  serveCacheRangeFromUpstream({0, 0}, {2, 10}, 10, 1, 1, true);
}

CO_TEST_F(MoQCacheTest, TestFetchAllHitEOGAcrossGroups) {
  // Test case for fetch all hit with end of group across multiple groups
  populateCacheRange({0, 0}, {2, 11}, 10, 1, 1, true);
  expectFetchObjects({0, 0}, {2, 11}, false, 10, 1, 1, true);
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {2, 0}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  // An end object of 0 asks for all of group 2, which the cache covers as far
  // as the end of group marker at {2,10}.
  EXPECT_EQ(res.value()->fetchOk().endLocation, (AbsoluteLocation{3, 0}));
}

CO_TEST_F(MoQCacheTest, TestFetchWritebackAcrossGroups) {
  // Test case for fetch + writeback across groups
  expectUpstreamFetch({0, 0}, {2, 10}, 0, AbsoluteLocation{2, 10});
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {2, 10}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  expectFetchObjects({0, 0}, {2, 10}, true, 10, 1, 1, true);
  serveCacheRangeFromUpstream({0, 0}, {2, 10}, 10, 1, 1, true);

  co_await folly::coro::co_reschedule_on_current_executor;

  expectFetchObjects({0, 0}, {2, 10}, false, 10, 1, 1, true);
  res = co_await cache_.fetch(
      getFetch({0, 0}, {2, 10}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
}

CO_TEST_F(MoQCacheTest, TestFetchRangeExactlyAtGroupBoundary) {
  // Test fetch ranges ending exactly at group boundaries like [0,0-1,0)
  populateCacheRange({0, 0}, {2, 0}, 10, 1, 1, true);

  expectFetchObjects({0, 0}, {2, 0}, false, 10, 1, 1, true);
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {1, 0}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  // An end object of 0 asks for all of group 1, which the cache covers as far
  // as the end of group marker at {1,10}.
  EXPECT_EQ(res.value()->fetchOk().endLocation, (AbsoluteLocation{2, 0}));
}

CO_TEST_F(MoQCacheTest, TestFetchAllMissAcrossGroupsDesc) {
  expectUpstreamFetch(
      {0, 0}, {2, 10}, 0, AbsoluteLocation{2, 10}, GroupOrder::NewestFirst);
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {2, 10}, GroupOrder::NewestFirst),
      trackingConsumer_,
      upstream_);
  EXPECT_TRUE(res.hasValue());
  expectFetchObjectsDescending({0, 0}, {2, 10}, true, 10, 1, 1, true);
  serveCacheRangeFromUpstreamDescending({0, 0}, {2, 10}, 10, 1, 1, true);
}

CO_TEST_F(MoQCacheTest, TestFetchPartialHitBeginningAcrossGroupsDesc) {
  populateCacheRange({0, 0}, {1, 5}, 10, 1, 1, true);
  auto exec = co_await folly::coro::co_current_executor;
  expectUpstreamFetch(
      {2, 0}, {2, 6}, 0, AbsoluteLocation{2, 6}, GroupOrder::NewestFirst)
      .via(exec)
      .thenTry([this, exec](const auto&) {
        expectFetchObjectsDescending({1, 0}, {2, 6}, false, 10, 1, 1, true);
        serveCacheRangeFromUpstream({2, 0}, {2, 6}, 10, 1, 1, false);

        expectUpstreamFetch(
            {1, 5}, {1, 0}, 0, AbsoluteLocation{1, 0}, GroupOrder::NewestFirst)
            .via(exec)
            .thenTry([this](const auto&) {
              serveCacheRangeFromUpstream({1, 5}, {2, 0}, 10, 1, 1, true);
              expectFetchObjects({0, 0}, {1, 0}, false, 10, 1, 1, true);
            });
      });
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {2, 6}, GroupOrder::NewestFirst),
      trackingConsumer_,
      upstream_);
  EXPECT_TRUE(res.hasValue());
  EXPECT_EQ(res.value()->fetchOk().endLocation, (AbsoluteLocation{2, 6}));
}

CO_TEST_F(MoQCacheTest, TestFetchPartialHitBeginningGroupBoundaryDesc) {
  populateCacheRange({0, 0}, {1, 0}, 10, 1, 1, true);
  auto exec = co_await folly::coro::co_current_executor;
  expectUpstreamFetch(
      {1, 0}, {2, 6}, 0, AbsoluteLocation{2, 6}, GroupOrder::NewestFirst)
      .via(exec)
      .thenTry([this](const auto&) {
        expectFetchObjectsDescending({1, 0}, {2, 6}, false, 10, 1, 1, true);
        serveCacheRangeFromUpstreamDescending({1, 0}, {2, 6}, 10, 1, 1, true);
        expectFetchObjects({0, 0}, {1, 0}, false, 10, 1, 1, true);
      });
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {2, 6}, GroupOrder::NewestFirst),
      trackingConsumer_,
      upstream_);
  EXPECT_TRUE(res.hasValue());
  EXPECT_EQ(res.value()->fetchOk().endLocation, (AbsoluteLocation{2, 6}));
}

CO_TEST_F(MoQCacheTest, TestFetchMissTailGroupDesc) {
  populateCacheRange({3, 0}, {3, 5}, 10, 1, 1, false);
  auto exec = co_await folly::coro::co_current_executor;
  expectUpstreamFetch(
      {1, 0}, {2, 0}, 0, AbsoluteLocation{2, 0}, GroupOrder::NewestFirst)
      .via(exec)
      .thenTry([this](const auto&) {
        expectFetchObjectsDescending({1, 0}, {3, 0}, true, 10, 1, 1, true);
        serveCacheRangeFromUpstreamDescending({1, 0}, {3, 0}, 10, 1, 1, true);
      });
  expectFetchObjects({3, 0}, {3, 5}, false, 10, 1, 1, true);
  auto res = co_await cache_.fetch(
      getFetch({1, 0}, {3, 5}, GroupOrder::NewestFirst),
      trackingConsumer_,
      upstream_);
  EXPECT_TRUE(res.hasValue());
  EXPECT_EQ(res.value()->fetchOk().endLocation, (AbsoluteLocation{3, 5}));
}

CO_TEST_F(MoQCacheTest, TestFetchMissTailObjectsDesc) {
  populateCacheRange({3, 0}, {3, 5});
  populateCacheRange({1, 0}, {1, 5});
  auto exec = co_await folly::coro::co_current_executor;
  expectUpstreamFetch(
      {2, 0}, {2, 0}, 0, AbsoluteLocation{2, 0}, GroupOrder::NewestFirst)
      .via(exec)
      .thenTry([this, exec](const auto&) {
        expectFetchObjectsDescending({2, 0}, {3, 0}, false, 10, 1, 1, true);
        serveCacheRangeFromUpstreamDescending({2, 0}, {3, 0}, 10, 1, 1, true);

        expectFetchObjects({1, 0}, {1, 5}, false, 10, 1, 1, false);
        expectUpstreamFetch(
            {1, 5}, {1, 0}, 0, AbsoluteLocation{1, 0}, GroupOrder::NewestFirst)
            .via(exec)
            .thenTry([this](const auto&) {
              expectFetchObjects({1, 5}, {2, 0}, true, 10, 1, 1, true);
              serveCacheRangeFromUpstream({1, 5}, {2, 0}, 10, 1, 1, true);
            });
      });
  expectFetchObjects({3, 0}, {3, 5}, false, 10, 1, 1, false);
  auto res = co_await cache_.fetch(
      getFetch({1, 0}, {3, 5}, GroupOrder::NewestFirst),
      trackingConsumer_,
      upstream_);
  EXPECT_TRUE(res.hasValue());
  EXPECT_EQ(res.value()->fetchOk().endLocation, (AbsoluteLocation{3, 5}));
}

CO_TEST_F(MoQCacheTest, TestFetchPartialMissTailObjectsDesc) {
  populateCacheRange({3, 0}, {3, 5});
  populateCacheRange({1, 0}, {1, 5});
  populateCacheRange({1, 9}, {2, 0}, 10, 1, 1, true);
  auto exec = co_await folly::coro::co_current_executor;
  expectUpstreamFetch(
      {2, 0}, {2, 0}, 0, AbsoluteLocation{2, 0}, GroupOrder::NewestFirst)
      .via(exec)
      .thenTry([this, exec](const auto&) {
        expectFetchObjectsDescending({2, 0}, {3, 0}, false, 10, 1, 1, true);
        serveCacheRangeFromUpstreamDescending({2, 0}, {3, 0}, 10, 1, 1, true);

        expectFetchObjects({1, 0}, {1, 5}, false, 10, 1, 1, false);
        expectUpstreamFetch(
            {1, 5}, {1, 9}, 0, AbsoluteLocation{1, 9}, GroupOrder::NewestFirst)
            .via(exec)
            .thenTry([this](const auto&) {
              expectFetchObjects({1, 5}, {1, 9}, false, 10, 1, 1, false);
              serveCacheRangeFromUpstream({1, 5}, {1, 9}, 10, 1, 1, false);
              expectFetchObjects({1, 9}, {2, 0}, false, 10, 1, 1, true);
            });
      });
  expectFetchObjects({3, 0}, {3, 5}, false, 10, 1, 1, false);
  auto res = co_await cache_.fetch(
      getFetch({1, 0}, {3, 5}, GroupOrder::NewestFirst),
      trackingConsumer_,
      upstream_);
  EXPECT_TRUE(res.hasValue());
  EXPECT_EQ(res.value()->fetchOk().endLocation, (AbsoluteLocation{3, 5}));
}

CO_TEST_F(MoQCacheTest, TestSkipUncachedDescCrossGroupInterval) {
  // Cache objects {2, MAX} and {3, 0}. These are adjacent in
  // LocationIntervalSet, so cachedContent merges them into a single
  // cross-group interval {2,MAX}-{3,0}. Also cache group 5.
  // Descending fetch from {1,0} to {5,1}: after serving group 5,
  // group 4 is a miss. skipUncached must find cached content at group 3
  // (the high end of the cross-group interval), not group 2.
  constexpr auto kMax = kEightByteLimit;

  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);
  writeback->datagram(ObjectHeader(2, 0, kMax, 0, 100), makeBuf(100));
  writeback->datagram(ObjectHeader(3, 0, 0, 0, 100), makeBuf(100));
  writeback->datagram(ObjectHeader(5, 0, 0, 0, 100), makeBuf(100));
  writeback.reset();

  auto exec = co_await folly::coro::co_current_executor;

  {
    InSequence fetchOrder;
    // First upstream: group 4 (miss between groups 5 and 3)
    expectUpstreamFetch(
        {4, 0}, {4, 0}, false, AbsoluteLocation{4, 0}, GroupOrder::NewestFirst)
        .via(exec)
        .thenTry([this, exec](const auto&) {
          upstreamFetchConsumer_->object(4, 0, 0, makeBuf(100));
          upstreamFetchConsumer_->endOfFetch();
          // Second upstream: rest of group 3 (objects after cached {3,0})
          expectUpstreamFetch(
              {3, 1},
              {3, 0},
              false,
              AbsoluteLocation{4, 0},
              GroupOrder::NewestFirst)
              .via(exec)
              .thenTry([this, exec](const auto&) {
                upstreamFetchConsumer_->endOfFetch();
                // Third upstream: group 2 objects before cached {2,MAX}
                expectUpstreamFetch(
                    {2, 0},
                    {2, kMax},
                    false,
                    AbsoluteLocation{4, 0},
                    GroupOrder::NewestFirst)
                    .via(exec)
                    .thenTry([this, exec](const auto&) {
                      upstreamFetchConsumer_->endOfFetch();
                      // Fourth upstream: tail fetch for group 1
                      expectUpstreamFetch(
                          {1, 0},
                          {1, 0},
                          false,
                          AbsoluteLocation{4, 0},
                          GroupOrder::NewestFirst)
                          .via(exec)
                          .thenTry([this](const auto&) {
                            upstreamFetchConsumer_->endOfFetch();
                          });
                    });
              });
        });
  }

  {
    InSequence seq;
    // Group 5 from cache
    EXPECT_CALL(*consumer_, object(5, _, 0, _, _, _, _))
        .WillOnce(Return(folly::unit));
    // Group 4 from upstream
    EXPECT_CALL(*consumer_, object(4, _, 0, _, _, _, _))
        .WillOnce(Return(folly::unit));
    // Group 3 from cache (cross-group interval high end)
    EXPECT_CALL(*consumer_, object(3, _, 0, _, _, _, _))
        .WillOnce(Return(folly::unit));
    // Group 2 object MAX from cache (cross-group interval low end)
    EXPECT_CALL(*consumer_, object(2, _, kMax, _, _, _, _))
        .WillOnce(Return(folly::unit));
    EXPECT_CALL(*consumer_, endOfFetch()).WillOnce(Return(folly::unit));
  }

  auto res = co_await cache_.fetch(
      getFetch({1, 0}, {5, 1}, GroupOrder::NewestFirst), consumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
}

CO_TEST_F(MoQCacheTest, TestSkipUncachedDescThreeGroupSpan) {
  // cachedContent has a single interval spanning 3 groups: priorGroupGap=2
  // on {3,0} marks groups 1-2 as gap, which merges with the {3,0} hit
  // into one cachedContent interval (1,0)-(3,0). A separate hit at {5,0}
  // sits above the spanning interval.
  //
  // Desc fetch {1,0}-{5,1} exercises:
  //   - findPrevGroupCachedPosition jumping from group-4 miss into the
  //     spanning interval at its high end ({3,0}), correctly clamped via
  //     min(prev->second.group, prevGE->group) (would otherwise revisit
  //     group 3 incorrectly).
  //   - second descent landing on the gap portion of the spanning
  //     interval ({2,0}) and gap-fence-flushing the group-3 tail.
  ObjectHeader gapHeader(3, 0, 0, 0, 100);
  gapHeader.extensions = makeGroupGapExtensions(2);

  auto wb = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);
  wb->datagram(gapHeader, makeBuf(100));
  wb->datagram(ObjectHeader(5, 0, 0, 0, 100), makeBuf(100));
  wb.reset();

  auto exec = co_await folly::coro::co_current_executor;

  {
    InSequence fetchOrder;
    // 1) group 4 entirely (miss between {5,0} and the spanning interval)
    expectUpstreamFetch(
        {4, 0}, {4, 0}, false, AbsoluteLocation{4, 0}, GroupOrder::NewestFirst)
        .via(exec)
        .thenTry([this, exec](const auto&) {
          upstreamFetchConsumer_->endOfFetch();
          // 2) group 3 tail above {3,0}, gap-fenced at the gap portion
          //    of the spanning interval
          expectUpstreamFetch(
              {3, 1},
              {3, 0},
              false,
              AbsoluteLocation{4, 0},
              GroupOrder::NewestFirst)
              .via(exec)
              .thenTry([this](const auto&) {
                upstreamFetchConsumer_->endOfFetch();
              });
        });
  }

  {
    InSequence seq;
    EXPECT_CALL(*consumer_, object(5, _, 0, _, _, _, _))
        .WillOnce(Return(folly::unit));
    EXPECT_CALL(*consumer_, object(3, _, 0, _, _, _, _))
        .WillOnce(Return(folly::unit));
    EXPECT_CALL(*consumer_, endOfFetch()).WillOnce(Return(folly::unit));
  }

  auto res = co_await cache_.fetch(
      getFetch({1, 0}, {5, 1}, GroupOrder::NewestFirst), consumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
}

CO_TEST_F(MoQCacheTest, TestSkipUncachedDescMinLocationMidGroup) {
  // Regression test for findPrevGroupCachedPosition: minLocation has a
  // non-zero object and the only cached content in minLocation.group lies
  // entirely below minLocation. Without the prev->second < minLocation
  // early return, the function would clamp target to minLocation, fail
  // contains(target), and XCHECK because findNextInterval(target) returns
  // nullopt (the only interval in the group is below minLocation).
  auto wb = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);
  // (3, 5) — only cached content in group 3, and below minLocation (3, 7).
  wb->datagram(ObjectHeader(3, 0, 5, 0, 100), makeBuf(100));
  // (5, 0) — separate hit at the top of the fetch range.
  wb->datagram(ObjectHeader(5, 0, 0, 0, 100), makeBuf(100));
  wb.reset();

  // Tail upstream MUST be clamped to minLocation {3,7}. Without the
  // clamp, the upstream range extends down to group 1, which causes
  // FetchWriteback's markNonExistentTo to scribble gaps over the cached
  // (3,5) object — a heap corruption that only crashes under macOS's
  // strict allocator (silently survives on Linux glibc malloc).
  auto exec = co_await folly::coro::co_current_executor;
  expectUpstreamFetch(
      {3, 7}, {4, 0}, false, AbsoluteLocation{5, 0}, GroupOrder::NewestFirst)
      .via(exec)
      .thenTry([](auto&& tryConsumer) { tryConsumer.value()->endOfFetch(); });

  EXPECT_CALL(*consumer_, object(5, _, 0, _, _, _, _))
      .WillOnce(Return(folly::unit));
  EXPECT_CALL(*consumer_, endOfFetch()).WillOnce(Return(folly::unit));

  auto res = co_await cache_.fetch(
      getFetch({3, 7}, {5, 1}, GroupOrder::NewestFirst), consumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
}

CO_TEST_F(MoQCacheTest, TestFetchPartialMissThreeUpstreamFetchesDesc) {
  populateCacheRange({5, 0}, {5, 5});
  populateCacheRange({1, 7}, {2, 0}, 10, 1, 1, true);
  auto exec = co_await folly::coro::co_current_executor;
  expectUpstreamFetch(
      {5, 5}, {5, 8}, 0, AbsoluteLocation{5, 8}, GroupOrder::NewestFirst)
      .via(exec)
      .thenTry([this, exec](const auto&) {
        expectFetchObjects({5, 5}, {5, 8}, false, 10, 1, 1, false);
        serveCacheRangeFromUpstream({5, 5}, {5, 8}, 10, 1, 1, false);

        expectUpstreamFetch(
            {2, 0}, {4, 0}, 0, AbsoluteLocation{4, 0}, GroupOrder::NewestFirst)
            .via(exec)
            .thenTry([this, exec](const auto&) {
              expectFetchObjectsDescending(
                  {2, 0}, {5, 0}, false, 10, 1, 1, true);
              serveCacheRangeFromUpstreamDescending(
                  {2, 0}, {5, 0}, 10, 1, 1, true);

              expectUpstreamFetch(
                  {1, 3},
                  {1, 7},
                  0,
                  AbsoluteLocation{1, 7},
                  GroupOrder::NewestFirst)
                  .via(exec)
                  .thenTry([this](const auto&) {
                    expectFetchObjects({1, 3}, {1, 7}, false, 10, 1, 1, false);
                    serveCacheRangeFromUpstream(
                        {1, 3}, {1, 7}, 10, 1, 1, false);
                    expectFetchObjects({1, 7}, {2, 0}, false, 10, 1, 1, true);
                  });
            });
      });
  expectFetchObjects({5, 0}, {5, 5}, false, 10, 1, 1, false);
  auto res = co_await cache_.fetch(
      getFetch({1, 3}, {5, 8}, GroupOrder::NewestFirst),
      trackingConsumer_,
      upstream_);
  EXPECT_TRUE(res.hasValue());
  EXPECT_EQ(res.value()->fetchOk().endLocation, (AbsoluteLocation{5, 8}));
}

CO_TEST_F(MoQCacheTest, TestFetchPartialMissTwoUpstreamFetchesTailDesc) {
  populateCacheRange({4, 0}, {4, 3});
  auto exec = co_await folly::coro::co_current_executor;
  expectUpstreamFetch(
      {4, 3}, {4, 8}, 0, AbsoluteLocation{4, 8}, GroupOrder::NewestFirst)
      .via(exec)
      .thenTry([this, exec](const auto&) {
        expectFetchObjects({4, 4}, {4, 8}, false, 10, 1, 1, false);
        serveCacheRangeFromUpstream({4, 4}, {4, 8}, 10, 1, 1, false);

        expectUpstreamFetch(
            {1, 3}, {3, 0}, 0, AbsoluteLocation{3, 0}, GroupOrder::NewestFirst)
            .via(exec)
            .thenTry([this, exec](const auto&) {
              expectFetchObjectsDescending(
                  {1, 3}, {4, 0}, true, 10, 1, 1, true);
              serveCacheRangeFromUpstreamDescending(
                  {1, 3}, {4, 0}, 10, 1, 1, true);
            });
      });
  expectFetchObjects({4, 0}, {4, 3}, false, 10, 1, 1, false);
  auto res = co_await cache_.fetch(
      getFetch({1, 3}, {4, 8}, GroupOrder::NewestFirst),
      trackingConsumer_,
      upstream_);
  EXPECT_TRUE(res.hasValue());
  EXPECT_EQ(res.value()->fetchOk().endLocation, (AbsoluteLocation{4, 8}));
}

CO_TEST_F(MoQCacheTest, TestFetchPartialMissTwoUpstreamFetchesTail) {
  populateCacheRange({0, 5}, {0, 7});
  auto exec = co_await folly::coro::co_current_executor;
  expectUpstreamFetch({0, 0}, {0, 5}, 0, AbsoluteLocation{0, 5})
      .via(exec)
      .thenTry([this, exec](const auto&) {
        expectFetchObjects({0, 0}, {0, 5}, false, 10, 1, 1, false);
        serveCacheRangeFromUpstream({0, 0}, {0, 5}, 10, 1, 1, false);
        expectFetchObjects({0, 5}, {0, 7}, false, 10, 1, 1, false);
        expectUpstreamFetch({0, 7}, {0, 9}, 0, AbsoluteLocation{0, 9})
            .via(exec)
            .thenTry([this, exec](const auto&) {
              expectFetchObjects({0, 7}, {0, 9}, true, 10, 1, 1, true);
              serveCacheRangeFromUpstream({0, 7}, {0, 9}, 10, 1, 1, true);
            });
      });
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {0, 9}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  EXPECT_EQ(res.value()->fetchOk().endLocation, (AbsoluteLocation{0, 9}));
}

// Tests for Prior Object/Group ID Gap extension error cases

TEST_F(MoQCacheTest, TestPriorObjectIdGapLargerThanObjectId) {
  // Test that Prior Object ID Gap larger than Object ID returns error
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);

  // Send object 2 with Prior Object ID Gap = 5 (larger than objectId 2)
  ObjectHeader header(0, 0, 2, 0, 100);
  header.extensions = makeObjectGapExtensions(5);
  auto result = writeback->objectStream(header, makeBuf(100));

  EXPECT_TRUE(result.hasError());
  EXPECT_EQ(result.error().code, MoQPublishError::MALFORMED_TRACK);
}

TEST_F(MoQCacheTest, TestPriorGroupIdGapLargerThanGroupId) {
  // Test that Prior Group ID Gap larger than Group ID returns error
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);

  // Send object in group 2 with Prior Group ID Gap = 5 (larger than groupId 2)
  ObjectHeader header(2, 0, 0, 0, 100);
  header.extensions = makeGroupGapExtensions(5);
  auto result = writeback->objectStream(header, makeBuf(100));

  EXPECT_TRUE(result.hasError());
  EXPECT_EQ(result.error().code, MoQPublishError::MALFORMED_TRACK);
}

TEST_F(MoQCacheTest, TestPriorObjectIdGapCoversExistingObject) {
  // Test that Prior Object ID Gap covering an existing object returns error
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);

  // First, cache object 3
  writeback->objectStream(ObjectHeader(0, 0, 3, 0, 100), makeBuf(100));

  // Now send object 5 with Prior Object ID Gap = 3, which covers objects 2-4
  // Object 3 already exists, so this should fail
  ObjectHeader header(0, 0, 5, 0, 100);
  header.extensions = makeObjectGapExtensions(3);
  auto result = writeback->objectStream(header, makeBuf(100));

  EXPECT_TRUE(result.hasError());
  EXPECT_EQ(result.error().code, MoQPublishError::MALFORMED_TRACK);
}

TEST_F(MoQCacheTest, TestPriorGroupIdGapCoversExistingGroup) {
  // Test that Prior Group ID Gap covering an existing group returns error
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);

  // First, cache an object in group 3
  writeback->objectStream(ObjectHeader(3, 0, 0, 0, 100), makeBuf(100));

  // Now send object in group 5 with Prior Group ID Gap = 3, covering groups 2-4
  // Group 3 has an object, so this should fail
  ObjectHeader header(5, 0, 0, 0, 100);
  header.extensions = makeGroupGapExtensions(3);
  auto result = writeback->objectStream(header, makeBuf(100));

  EXPECT_TRUE(result.hasError());
  EXPECT_EQ(result.error().code, MoQPublishError::MALFORMED_TRACK);
}

TEST_F(MoQCacheTest, TestPriorObjectIdGapWithDatagram) {
  // Test Prior Object ID Gap extension with datagram
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);

  // Send object 5 with Prior Object ID Gap = 3 (objects 2-4 don't exist)
  ObjectHeader header(0, 0, 5, 0, 100);
  header.extensions = makeObjectGapExtensions(3);
  auto result = writeback->datagram(header, makeBuf(100));

  EXPECT_TRUE(result.hasValue());
}

TEST_F(MoQCacheTest, TestPriorGroupIdGapWithDatagram) {
  // Test Prior Group ID Gap extension with datagram
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);

  // Send object in group 5 with Prior Group ID Gap = 3 (groups 2-4 don't exist)
  ObjectHeader header(5, 0, 0, 0, 100);
  header.extensions = makeGroupGapExtensions(3);
  auto result = writeback->datagram(header, makeBuf(100));

  EXPECT_TRUE(result.hasValue());
}

TEST_F(MoQCacheTest, TestPriorGroupIdGapSameValueMultipleObjects) {
  // Test that multiple objects in a group with the same Prior Group ID Gap
  // value succeeds (redundant but valid)
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);

  // Send first object in group 5 with Prior Group ID Gap = 2
  ObjectHeader header1(5, 0, 0, 0, 100);
  header1.extensions = makeGroupGapExtensions(2);
  auto result1 = writeback->objectStream(header1, makeBuf(100));
  EXPECT_TRUE(result1.hasValue());

  // Send second object in same group with same gap value - should succeed
  ObjectHeader header2(5, 0, 1, 0, 100);
  header2.extensions = makeGroupGapExtensions(2);
  auto result2 = writeback->objectStream(header2, makeBuf(100));
  EXPECT_TRUE(result2.hasValue());
}

TEST_F(MoQCacheTest, TestPriorGroupIdGapDifferentValuesInGroup) {
  // Test that objects in the same group with different Prior Group ID Gap
  // values returns error
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);

  // Send first object in group 5 with Prior Group ID Gap = 2
  ObjectHeader header1(5, 0, 0, 0, 100);
  header1.extensions = makeGroupGapExtensions(2);
  auto result1 = writeback->objectStream(header1, makeBuf(100));
  EXPECT_TRUE(result1.hasValue());

  // Send second object in same group with different gap value - should fail
  ObjectHeader header2(5, 0, 1, 0, 100);
  header2.extensions = makeGroupGapExtensions(3);
  auto result2 = writeback->objectStream(header2, makeBuf(100));
  EXPECT_TRUE(result2.hasError());
  EXPECT_EQ(result2.error().code, MoQPublishError::MALFORMED_TRACK);
}

TEST_F(MoQCacheTest, TestPriorObjectIdGapOverlappingRanges) {
  // Test that a Prior Object ID Gap covering an object that already has data
  // returns an error
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);

  // Send object 5 with Prior Object ID Gap = 3 (objects 2-4 don't exist)
  ObjectHeader header1(0, 0, 5, 0, 100);
  header1.extensions = makeObjectGapExtensions(3);
  auto result1 = writeback->objectStream(header1, makeBuf(100));
  EXPECT_TRUE(result1.hasValue());

  // Send object 6 with Prior Object ID Gap = 2 (objects 4-5 don't exist)
  // Object 5 already has data, so this should fail
  ObjectHeader header2(0, 0, 6, 0, 100);
  header2.extensions = makeObjectGapExtensions(2);
  auto result2 = writeback->objectStream(header2, makeBuf(100));
  EXPECT_TRUE(result2.hasError());
  EXPECT_EQ(result2.error().code, MoQPublishError::MALFORMED_TRACK);
}

TEST_F(MoQCacheTest, TestPriorObjectIdGapOverlappingWithData) {
  // Test that a gap covering an object with data fails, even if some
  // objects in the gap are already OBJECT_NOT_EXIST
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);

  // Send object 5 with Prior Object ID Gap = 3 (objects 2-4 don't exist)
  ObjectHeader header1(0, 0, 5, 0, 100);
  header1.extensions = makeObjectGapExtensions(3);
  auto result1 = writeback->datagram(header1, makeBuf(100));
  EXPECT_TRUE(result1.hasValue());

  // Send object 6 with Prior Object ID Gap = 2 (objects 4-5 don't exist)
  // Object 4 is OBJECT_NOT_EXIST (would skip), but object 5 has data - should
  // fail
  ObjectHeader header2(0, 0, 6, 0, 100);
  header2.extensions = makeObjectGapExtensions(2);
  auto result2 = writeback->datagram(header2, makeBuf(100));
  EXPECT_TRUE(result2.hasError());
  EXPECT_EQ(result2.error().code, MoQPublishError::MALFORMED_TRACK);
}

TEST_F(MoQCacheTest, TestPriorObjectIdGapOverlappingNotExistOnly) {
  // Test that overlapping gaps only overlap on objects already marked as
  // OBJECT_NOT_EXIST. When trying to send data for an object that was
  // previously marked as NOT_EXIST, the current implementation rejects it.
  //
  // NOTE: There's an open issue in the MoQ spec about this behavior.
  // For datagrams specifically, we may want to allow overwriting NOT_EXIST
  // with actual data, because datagrams may arrive out-of-order (the object
  // may have transitioned from not existing to existing). This would require
  // implementation changes to cacheObject to check the delivery method.
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);

  // Send object 10 with Prior Object ID Gap = 2 (objects 8-9 don't exist)
  ObjectHeader header1(0, 0, 10, 0, 100);
  header1.extensions = makeObjectGapExtensions(2);
  auto result1 = writeback->datagram(header1, makeBuf(100));
  EXPECT_TRUE(result1.hasValue());

  // Send object 9 with Prior Object ID Gap = 2 (objects 7-8 don't exist)
  // Object 8 is already OBJECT_NOT_EXIST, gap handling should skip it.
  // Object 9 was marked OBJECT_NOT_EXIST by the first gap. Currently,
  // cacheObject rejects overwriting NOT_EXIST with data.
  ObjectHeader header2(0, 0, 9, 0, 100);
  header2.extensions = makeObjectGapExtensions(2);
  auto result2 = writeback->datagram(header2, makeBuf(100));
  // Currently fails - see open spec issue about out-of-order datagram delivery
  EXPECT_TRUE(result2.hasError());
  EXPECT_EQ(result2.error().code, MoQPublishError::MALFORMED_TRACK);
}

CO_TEST_F(MoQCacheTest, TestLargeGroupGap) {
  // Test that caching/fetching with a large group gap (2^60) is O(1),
  // not O(groups). This verifies IntervalSet range operations are used.
  constexpr uint64_t kLargeGroup = 1ULL << 60;

  // Cache object at {0, 0}
  populateCacheRange({0, 0}, {0, 1});

  // Cache object at {kLargeGroup, 0} with group gap extension
  // Gap value is kLargeGroup - 1 (groups 1 through kLargeGroup-1 don't exist)
  // This should mark groups 1 through kLargeGroup-1 as nonexistent in O(1)
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);
  ObjectHeader header(kLargeGroup, 0, 0, 0, 100);
  header.extensions = makeGroupGapExtensions(kLargeGroup - 1);
  auto result = writeback->datagram(header, makeBuf(100));
  EXPECT_TRUE(result.hasValue());
  writeback.reset();

  // Fetch {0, 0} - should be a cache hit
  expectFetchObjects({0, 0}, {0, 1}, false);
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {0, 1}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());

  // Fetch a group in the middle of the gap - should return immediately
  // as known nonexistent (no upstream fetch needed)
  auto midGapConsumer = std::make_shared<StrictMock<MockFetchConsumer>>();
  EXPECT_CALL(*midGapConsumer, endOfFetch()).WillOnce(Return(folly::unit));
  res = co_await cache_.fetch(
      getFetch({kLargeGroup / 2, 0}, {kLargeGroup / 2, 1}),
      midGapConsumer,
      upstream_);
  EXPECT_TRUE(res.hasValue());

  // Fetch {kLargeGroup, 0} - should be a cache hit
  auto largeGroupConsumer = std::make_shared<StrictMock<MockFetchConsumer>>();
  EXPECT_CALL(
      *largeGroupConsumer,
      object(kLargeGroup, 0, 0, HasChainDataLengthOf(100), _, true, true))
      .WillOnce(Return(folly::unit));
  // No endOfFetch() expected - object was delivered with fin=true
  res = co_await cache_.fetch(
      getFetch({kLargeGroup, 0}, {kLargeGroup, 1}),
      largeGroupConsumer,
      upstream_);
  EXPECT_TRUE(res.hasValue());

  // Test descending order fetch in the gap - should skip efficiently
  auto descGapConsumer = std::make_shared<StrictMock<MockFetchConsumer>>();
  EXPECT_CALL(*descGapConsumer, endOfFetch()).WillOnce(Return(folly::unit));
  res = co_await cache_.fetch(
      getFetch(
          {kLargeGroup / 2, 0}, {kLargeGroup / 2, 1}, GroupOrder::NewestFirst),
      descGapConsumer,
      upstream_);
  EXPECT_TRUE(res.hasValue());
}

CO_TEST_F(MoQCacheTest, TestFetchInProgressKeyAdvancesOnGroupBoundary) {
  // 1. Send fetch for groups 0-4 (nothing pre-cached, all upstream)
  // 2. Upstream delivers groups 0-3 (group 0 evicted due to limit)
  // 3. Send fetch for group 0 - not blocked, goes straight to upstream
  // 4. First upstream delivers group 4 + endOfFetch (completes)
  cache_.setMaxCachedGroupsPerTrack(3);
  auto exec = co_await folly::coro::co_current_executor;

  {
    InSequence enforceOrder;
    // First upstream fetch covers groups 0-5
    expectUpstreamFetch({0, 0}, {6, 0}, 0, AbsoluteLocation{6, 0})
        .via(exec)
        .thenTry([this, exec](const auto&) {
          // Deliver groups 0-4 synchronously. Group 0 is evicted when
          // group 4 is created (4 > limit 3). The second fetch's waiter
          // can't run until thenTry completes (single thread).
          serveCacheRangeFromUpstream(
              {0, 0}, {5, 0}, 10, 1, 1, true, /*endOfFetch=*/false);
          // Capture first consumer before second upstream overwrites it
          auto firstConsumer = upstreamFetchConsumer_;
          exec->add([firstConsumer] {
            firstConsumer->object(
                5, 0, 0, folly::IOBuf::copyBuffer(std::string(100, 'x')));
            firstConsumer->endOfGroup(5, 0, 1);
            firstConsumer->endOfFetch();
          });
        });
    // Second upstream: group 0 re-fetched after eviction
    expectUpstreamFetch({0, 0}, {0, 1}, 0, AbsoluteLocation{0, 1})
        .via(exec)
        .thenTry([this](const auto&) {
          serveCacheRangeFromUpstream({0, 0}, {0, 1});
        });
  }

  // consumer_ receives all objects from first upstream (groups 0-4)
  EXPECT_CALL(*consumer_, object(_, _, _, _, _, _, _))
      .WillRepeatedly(Return(folly::unit));
  EXPECT_CALL(*consumer_, endOfGroup(_, _, _, _))
      .WillRepeatedly(Return(folly::unit));
  EXPECT_CALL(*consumer_, endOfFetch()).WillOnce(Return(folly::unit));

  // consumer2 receives group 0 from second upstream
  auto consumer2 = std::make_shared<StrictMock<moxygen::MockFetchConsumer>>();
  EXPECT_CALL(*consumer2, object(0, _, 0, _, _, _, _))
      .WillOnce(Return(folly::unit));
  EXPECT_CALL(*consumer2, endOfFetch()).WillOnce(Return(folly::unit));

  auto [res1, res2] = co_await folly::coro::collectAll(
      cache_.fetch(getFetch({0, 0}, {6, 0}), consumer_, upstream_),
      cache_.fetch(getFetch({0, 0}, {0, 1}), consumer2, upstream_));
  EXPECT_TRUE(res1.hasValue());
  EXPECT_TRUE(res2.hasValue());
}

CO_TEST_F(MoQCacheTest, TestFetchInProgressKeyAdvancesWithCachedData) {
  // Same scenario as TestFetchInProgressKeyAdvancesOnGroupBoundary but
  // with pre-cached data so the second fetch enters through the
  // "Live track or known past data" path in fetch().
  cache_.setMaxCachedGroupsPerTrack(3);
  populateCacheRange({5, 0}, {5, 1});
  auto exec = co_await folly::coro::co_current_executor;

  {
    InSequence enforceOrder;
    // First upstream: groups 0-4 (group 5 already cached)
    expectUpstreamFetch({0, 0}, {4, 0}, 0, AbsoluteLocation{4, 0})
        .via(exec)
        .thenTry([this, exec](const auto&) {
          serveCacheRangeFromUpstream(
              {0, 0}, {5, 0}, 10, 1, 1, true, /*endOfFetch=*/false);
          auto firstConsumer = upstreamFetchConsumer_;
          exec->add([firstConsumer] { firstConsumer->endOfFetch(); });
        });
    // Second upstream: group 0 re-fetched after eviction
    expectUpstreamFetch({0, 0}, {0, 1}, 0, AbsoluteLocation{0, 1})
        .via(exec)
        .thenTry([this](const auto&) {
          serveCacheRangeFromUpstream({0, 0}, {0, 1});
        });
  }

  // consumer_ receives groups 0-5 (objects + EOGs from upstream,
  // group 5 from cache with fin=true)
  EXPECT_CALL(*consumer_, object(_, _, _, _, _, _, _))
      .WillRepeatedly(Return(folly::unit));
  EXPECT_CALL(*consumer_, endOfGroup(_, _, _, _))
      .WillRepeatedly(Return(folly::unit));

  // consumer2 receives group 0 from second upstream
  auto consumer2 = std::make_shared<StrictMock<moxygen::MockFetchConsumer>>();
  EXPECT_CALL(*consumer2, object(0, _, 0, _, _, _, _))
      .WillOnce(Return(folly::unit));
  EXPECT_CALL(*consumer2, endOfFetch()).WillOnce(Return(folly::unit));

  auto [res1, res2] = co_await folly::coro::collectAll(
      cache_.fetch(getFetch({0, 0}, {5, 1}), consumer_, upstream_),
      cache_.fetch(getFetch({0, 0}, {0, 1}), consumer2, upstream_));
  EXPECT_TRUE(res1.hasValue());
  EXPECT_TRUE(res2.hasValue());
}

CO_TEST_F(MoQCacheTest, TestFetchInProgressReKeyCollidesWithConcurrentFetch) {
  InSequence enforceOrder;
  auto firstUpstream =
      expectUpstreamFetch({1, 0}, {1, 2}, false, AbsoluteLocation{1, 1});
  auto secondUpstream =
      expectUpstreamFetch({0, 0}, {1, 2}, false, AbsoluteLocation{1, 1});
  auto consumer2 = std::make_shared<NiceMock<moxygen::MockFetchConsumer>>();
  ON_CALL(*consumer2, object(_, _, _, _, _, _, _))
      .WillByDefault(Return(folly::unit));
  ON_CALL(*consumer2, endOfGroup(_, _, _, _))
      .WillByDefault(Return(folly::unit));
  EXPECT_CALL(*consumer_, object(_, _, _, _, _, _, _))
      .WillRepeatedly(Return(folly::unit));

  auto [res1, res2] = co_await folly::coro::collectAll(
      cache_.fetch(getFetch({1, 0}, {1, 2}), consumer_, upstream_),
      cache_.fetch(getFetch({0, 0}, {1, 2}), consumer2, upstream_));
  EXPECT_TRUE(res1.hasValue());
  EXPECT_TRUE(res2.hasValue());
  auto first = co_await std::move(firstUpstream);
  auto second = co_await std::move(secondUpstream);

  // Crossing into group 1 re-keys the second fetch's entry to {1, 0}, the
  // slot the first fetch already holds.
  EXPECT_TRUE(second->object(0, 0, 0, makeBuf(100)).hasValue());
  EXPECT_TRUE(second->endOfGroup(0, 0, 1).hasValue());
  EXPECT_TRUE(second->object(1, 0, 0, makeBuf(100)).hasValue());
  EXPECT_TRUE(first->object(1, 0, 0, makeBuf(100)).hasValue());
  EXPECT_TRUE(cache_.hasCachedObject(kTestTrackName, {1, 0}));
}

CO_TEST_F(MoQCacheTest, TestFetchWritebackHugeGroupRangeBoundedTime) {
  // Regression: the previous per-group FetchIntervalSet inserted one entry
  // per group covered by the upstream fetch. A 2^60-group range hung the
  // FetchWriteback constructor. The map-based design must construct in
  // bounded time.
  constexpr uint64_t kFarGroup = 1ULL << 60;

  expectUpstreamFetch(
      {0, 0}, {kFarGroup, 1}, false, AbsoluteLocation{kFarGroup, 1})
      .via(co_await folly::coro::co_current_executor)
      .thenTry([this](const auto&) { upstreamFetchConsumer_->endOfFetch(); });
  EXPECT_CALL(*consumer_, endOfFetch()).WillOnce(Return(folly::unit));

  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {kFarGroup, 1}), consumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
}

CO_TEST_F(MoQCacheTest, TestSparseCacheSkipUncachedAsc) {
  // Verify that fetching across a sparse cache with no gap info completes
  // in bounded time. Without skipUncached, the miss path would iterate
  // ~2^60 positions one at a time.
  constexpr uint64_t kFarObject = 1ULL << 60;

  // Cache two objects far apart in the same group
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);
  writeback->datagram(ObjectHeader(0, 0, 0, 0, 100), makeBuf(100));
  writeback->datagram(ObjectHeader(0, 0, kFarObject, 0, 100), makeBuf(100));
  writeback.reset();

  // Fetch the entire range. skipUncached should jump from {0,1} to
  // {0, kFarObject} in O(log n).
  {
    testing::InSequence seq;
    EXPECT_CALL(*consumer_, object(0, _, 0, _, _, _, _))
        .WillOnce(Return(folly::unit));
    EXPECT_CALL(*consumer_, object(0, _, kFarObject, _, _, true, _))
        .WillOnce(Return(folly::unit));
  }
  // Upstream fetch covers the miss range — returns no objects
  expectUpstreamFetch(
      FetchOk{0, GroupOrder::OldestFirst, false, {0, kFarObject}});
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {0, kFarObject + 1}), consumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
}

CO_TEST_F(MoQCacheTest, TestSparseCacheSkipUncachedDesc) {
  // Same-group descending test with large object gap. Objects within a
  // group still iterate low-to-high even in descending mode.
  constexpr uint64_t kFarObject = 1ULL << 60;

  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);
  writeback->datagram(ObjectHeader(0, 0, 0, 0, 100), makeBuf(100));
  writeback->datagram(ObjectHeader(0, 0, kFarObject, 0, 100), makeBuf(100));
  writeback.reset();

  {
    testing::InSequence seq;
    EXPECT_CALL(*consumer_, object(0, _, 0, _, _, _, _))
        .WillOnce(Return(folly::unit));
    EXPECT_CALL(*consumer_, object(0, _, kFarObject, _, _, true, _))
        .WillOnce(Return(folly::unit));
  }
  expectUpstreamFetch(
      FetchOk{0, GroupOrder::NewestFirst, false, {0, kFarObject}});
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {0, kFarObject + 1}, GroupOrder::NewestFirst),
      consumer_,
      upstream_);
  EXPECT_TRUE(res.hasValue());
}

CO_TEST_F(MoQCacheTest, TestSkipUncachedAscMultiGroup) {
  // Cache distinct single objects across two groups. Ascending fetch
  // should skipUncached from group 0 to {1,0}, then from {1,1} to {3,0},
  // then end with a tail fetch. Upstream end is decremented when its
  // object is 0 (cache adjusts the upstream fetch end).
  auto wb = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);
  wb->datagram(ObjectHeader(1, 0, 0, 0, 100), makeBuf(100));
  wb->datagram(ObjectHeader(3, 0, 0, 0, 100), makeBuf(100));
  wb.reset();

  auto exec = co_await folly::coro::co_current_executor;

  {
    InSequence fetchOrder;
    // 1) gap before group 1: interval ({0,0},{1,0}) → upstream end {0,0}
    expectUpstreamFetch({0, 0}, {0, 0}, false, AbsoluteLocation{0, 0})
        .via(exec)
        .thenTry([this, exec](const auto&) {
          upstreamFetchConsumer_->endOfFetch();
          // 2) gap between group 1 and group 3: interval ({1,1},{3,0}) →
          //    upstream end {2,0}
          expectUpstreamFetch({1, 1}, {2, 0}, false, AbsoluteLocation{2, 0})
              .via(exec)
              .thenTry([this, exec](const auto&) {
                upstreamFetchConsumer_->endOfFetch();
                // 3) tail past group 3
                expectUpstreamFetch(
                    {3, 1}, {3, 5}, false, AbsoluteLocation{3, 5})
                    .via(exec)
                    .thenTry([this](const auto&) {
                      upstreamFetchConsumer_->endOfFetch();
                    });
              });
        });
  }

  {
    InSequence seq;
    EXPECT_CALL(*consumer_, object(1, _, 0, _, _, _, _))
        .WillOnce(Return(folly::unit));
    EXPECT_CALL(*consumer_, object(3, _, 0, _, _, _, _))
        .WillOnce(Return(folly::unit));
    EXPECT_CALL(*consumer_, endOfFetch()).WillOnce(Return(folly::unit));
  }

  auto res =
      co_await cache_.fetch(getFetch({0, 0}, {3, 5}), consumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
}

CO_TEST_F(MoQCacheTest, TestSkipUncachedGapFenceAsc) {
  // A known gap inside an otherwise-uncached range should split the
  // upstream miss into two fetches that don't span the gap. Cache {0,5}
  // and {3,0}, where {3,0} carries Prior Group ID Gap=2 marking groups
  // 1 and 2 as known-empty. Fetch {0,0}-{3,5} ascending should produce
  // three upstream fetches: leading miss before {0,5}, gap-fenced miss
  // {0,6}-{0,MAX}, then the tail past {3,0}. Without the gap fence the
  // middle fetch would extend through groups 1-2.
  auto wb = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);
  wb->datagram(ObjectHeader(0, 0, 5, 0, 100), makeBuf(100));
  ObjectHeader gapHeader(3, 0, 0, 0, 100);
  gapHeader.extensions = makeGroupGapExtensions(2);
  wb->datagram(gapHeader, makeBuf(100));
  wb.reset();

  auto exec = co_await folly::coro::co_current_executor;

  {
    InSequence fetchOrder;
    // 1) leading miss before {0,5}
    expectUpstreamFetch({0, 0}, {0, 5}, false, AbsoluteLocation{0, 4})
        .via(exec)
        .thenTry([this, exec](const auto&) {
          upstreamFetchConsumer_->endOfFetch();
          // 2) gap-fenced miss: ends at {1,0} → upstream end {0,0}
          expectUpstreamFetch({0, 6}, {0, 0}, false, AbsoluteLocation{0, 0})
              .via(exec)
              .thenTry([this, exec](const auto&) {
                upstreamFetchConsumer_->endOfFetch();
                // 3) tail past group 3
                expectUpstreamFetch(
                    {3, 1}, {3, 5}, false, AbsoluteLocation{3, 5})
                    .via(exec)
                    .thenTry([this](const auto&) {
                      upstreamFetchConsumer_->endOfFetch();
                    });
              });
        });
  }

  {
    InSequence seq;
    EXPECT_CALL(*consumer_, object(0, _, 5, _, _, _, _))
        .WillOnce(Return(folly::unit));
    EXPECT_CALL(*consumer_, object(3, _, 0, _, _, _, _))
        .WillOnce(Return(folly::unit));
    EXPECT_CALL(*consumer_, endOfFetch()).WillOnce(Return(folly::unit));
  }

  auto res =
      co_await cache_.fetch(getFetch({0, 0}, {3, 5}), consumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
}

CO_TEST_F(MoQCacheTest, TestSkipUncachedAfterTTLExpiration) {
  // Cache two objects far apart in the same group, then expire both via TTL.
  // skipUncached must not get stuck on positions that have been removed
  // from cachedContent during expiry; the entire range should reach
  // upstream as one tail fetch.
  constexpr uint64_t kFarObject = 1ULL << 60;

  // Shared_ptr keeps the time alive past the test coroutine; the fetch
  // takes the "live track" fast path and fires fetchImpl asynchronously.
  auto currentTime =
      std::make_shared<MoQCache::TimePoint>(MoQCache::SteadyClock::now());
  cache_.setClockForTesting([currentTime]() { return *currentTime; });
  cache_.setMaxCacheDuration(kTestTrackName, std::chrono::milliseconds(1000));

  auto wb = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);
  wb->datagram(ObjectHeader(0, 0, 0, 0, 100), makeBuf(100));
  wb->datagram(ObjectHeader(0, 0, kFarObject, 0, 100), makeBuf(100));
  wb.reset();

  // Advance past TTL — both objects expire on next access
  *currentTime += std::chrono::milliseconds(1001);

  // Single upstream tail covers the entire range — every position is a miss
  expectUpstreamFetch(
      FetchOk{0, GroupOrder::OldestFirst, false, {0, kFarObject}});
  EXPECT_CALL(*consumer_, endOfFetch()).WillOnce(Return(folly::unit));
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {0, kFarObject + 1}), consumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
}

CO_TEST_F(MoQCacheTest, TestSkipUncachedAfterGroupEviction) {
  // Trigger group eviction; verify skipUncached doesn't get stuck on
  // positions for an evicted group (would infinite-loop if cachedContent
  // retained stale entries — contains() would keep returning true and
  // skipGaps() would not advance).
  cache_.setMaxCachedGroupsPerTrack(2);

  // Cache 3 groups under one writeback — no eviction triggered yet because
  // evictOldestGroupsIfNeeded runs *before* the new group is emplaced.
  auto wb = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);
  wb->datagram(ObjectHeader(10, 0, 0, 0, 100), makeBuf(100));
  wb->datagram(ObjectHeader(20, 0, 0, 0, 100), makeBuf(100));
  wb->datagram(ObjectHeader(30, 0, 0, 0, 100), makeBuf(100));
  wb.reset();

  // A new group in a second writeback triggers eviction of group 10
  // (oldest in LRU).
  wb = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);
  wb->datagram(ObjectHeader(40, 0, 0, 0, 100), makeBuf(100));
  wb.reset();

  EXPECT_FALSE(cache_.hasCachedObject(kTestTrackName, {10, 0}));
  EXPECT_TRUE(cache_.hasCachedObject(kTestTrackName, {20, 0}));

  // Fetch only the evicted group's range. skipUncached must terminate
  // (next cached interval starts at {20,0} which is past end_).
  expectUpstreamFetch(FetchOk{0, GroupOrder::OldestFirst, false, {10, 0}});
  EXPECT_CALL(*consumer_, endOfFetch()).WillOnce(Return(folly::unit));
  auto res =
      co_await cache_.fetch(getFetch({10, 0}, {10, 1}), consumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
}

CO_TEST_F(MoQCacheTest, TestSkipUncachedAfterStreamingCompletion) {
  // BUG REPRODUCER: SubgroupWriteback::objectPayload sets
  // object->complete = true directly when the streamed payload finishes
  // (currentLength_ reaches 0) without inserting into cachedContent.
  // skipUncached then can't see the streamed-complete object and skips
  // past it, sending an over-broad upstream fetch that re-fetches the
  // already-cached data.
  constexpr uint64_t kFarObject = 1ULL << 60;

  auto wb = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);
  // Datagram-complete at {0, 0} — goes through cacheObject and is
  // recorded in cachedContent.
  wb->datagram(ObjectHeader(0, 0, 0, 0, 100), makeBuf(100));
  // Stream-complete at {0, kFar}: beginObject(length=200, payload=100) is
  // incomplete; objectPayload(payload=100) flips complete to true.
  auto sg = wb->beginSubgroup(0, 0, 0).value();
  EXPECT_TRUE(sg->beginObject(kFarObject, 200, makeBuf(100), {}).hasValue());
  EXPECT_TRUE(sg->objectPayload(makeBuf(100), false).hasValue());
  sg.reset();
  wb.reset();

  // Sanity: both objects are in the cache and complete.
  EXPECT_TRUE(cache_.hasCachedObject(kTestTrackName, {0, 0}));
  EXPECT_TRUE(cache_.hasCachedObject(kTestTrackName, {0, kFarObject}));

  // Fetch the full range. With the fix, skipUncached jumps to {0, kFar}
  // and we see two cache hits with one upstream fetch in the gap.
  {
    testing::InSequence seq;
    EXPECT_CALL(*consumer_, object(0, _, 0, _, _, _, _))
        .WillOnce(Return(folly::unit));
    EXPECT_CALL(*consumer_, object(0, _, kFarObject, _, _, true, _))
        .WillOnce(Return(folly::unit));
  }
  expectUpstreamFetch(
      FetchOk{0, GroupOrder::OldestFirst, false, {0, kFarObject}});
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {0, kFarObject + 1}), consumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
}

CO_TEST_F(MoQCacheTest, TestDescendingFetchGapSkipping) {
  // Test that descending fetch correctly skips gaps in O(1)
  // Scenario: gaps at various locations, fetch in descending order

  // Cache objects at groups 0, 5, and 10 (with END_OF_GROUP to mark end)
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);

  // Group 0 with object 0 as END_OF_GROUP
  ObjectHeader header0(0, 0, 0, 0, ObjectStatus::END_OF_GROUP);
  writeback->objectStream(header0, makeBuf(100));

  // Group 5 with object 0 and gap extension for groups 1-4
  ObjectHeader header5(5, 0, 0, 0, ObjectStatus::END_OF_GROUP);
  header5.extensions = makeGroupGapExtensions(4); // Groups 1-4 don't exist
  writeback->objectStream(header5, makeBuf(100));

  // Group 10 with object 0 and gap extension for groups 6-9
  ObjectHeader header10(10, 0, 0, 0, ObjectStatus::END_OF_GROUP);
  header10.extensions = makeGroupGapExtensions(4); // Groups 6-9 don't exist
  writeback->objectStream(header10, makeBuf(100));
  writeback.reset();

  // Descending fetch from {10, 0} to {0, 0} - should hit 10, skip 9-6, hit 5,
  // skip 4-1, hit 0
  auto descConsumer = std::make_shared<StrictMock<MockFetchConsumer>>();
  {
    InSequence seq;
    EXPECT_CALL(*descConsumer, endOfGroup(10, 0, 0, false))
        .WillOnce(Return(folly::unit));
    EXPECT_CALL(*descConsumer, endOfGroup(5, 0, 0, false))
        .WillOnce(Return(folly::unit));
    EXPECT_CALL(*descConsumer, endOfGroup(0, 0, 0, true))
        .WillOnce(Return(folly::unit));
  }
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {10, 1}, GroupOrder::NewestFirst),
      descConsumer,
      upstream_);
  EXPECT_TRUE(res.hasValue());
}

CO_TEST_F(MoQCacheTest, TestGapSpanningGroups) {
  // Test gap that spans multiple groups (both ascending and descending)

  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);

  // Cache object at {0, 0} as END_OF_GROUP
  ObjectHeader header0(0, 0, 0, 0, ObjectStatus::END_OF_GROUP);
  writeback->objectStream(header0, makeBuf(100));

  // Cache object at {100, 0} with gap extension marking groups 1-99
  ObjectHeader header100(100, 0, 0, 0, ObjectStatus::END_OF_GROUP);
  header100.extensions = makeGroupGapExtensions(99); // Groups 1-99 don't exist
  writeback->objectStream(header100, makeBuf(100));
  writeback.reset();

  // Ascending fetch spanning gap - should hit 0, skip 1-99, hit 100
  auto ascConsumer = std::make_shared<StrictMock<MockFetchConsumer>>();
  {
    InSequence seq;
    EXPECT_CALL(*ascConsumer, endOfGroup(0, 0, 0, false))
        .WillOnce(Return(folly::unit));
    EXPECT_CALL(*ascConsumer, endOfGroup(100, 0, 0, true))
        .WillOnce(Return(folly::unit));
  }
  auto res =
      co_await cache_.fetch(getFetch({0, 0}, {100, 1}), ascConsumer, upstream_);
  EXPECT_TRUE(res.hasValue());

  // Descending fetch spanning gap - should hit 100, skip 99-1, hit 0
  auto descConsumer = std::make_shared<StrictMock<MockFetchConsumer>>();
  {
    InSequence seq;
    EXPECT_CALL(*descConsumer, endOfGroup(100, 0, 0, false))
        .WillOnce(Return(folly::unit));
    EXPECT_CALL(*descConsumer, endOfGroup(0, 0, 0, true))
        .WillOnce(Return(folly::unit));
  }
  res = co_await cache_.fetch(
      getFetch({0, 0}, {100, 1}, GroupOrder::NewestFirst),
      descConsumer,
      upstream_);
  EXPECT_TRUE(res.hasValue());
}

CO_TEST_F(MoQCacheTest, TestInGroupObjectGapSkipping) {
  // Test gap within a single group (object-level gaps)
  // The fetch range must exactly cover the known objects to avoid cache misses

  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);

  // Object 0 - normal object (group=0, subgroup=0, id=0)
  ObjectHeader header0(0, 0, 0, 0, ObjectStatus::NORMAL);
  writeback->objectStream(header0, makeBuf(100));

  // Object 50 with gap extension marking objects 1-49 (group=0, subgroup=0,
  // id=50)
  ObjectHeader header50(0, 0, 50, 0, ObjectStatus::NORMAL);
  header50.extensions = makeObjectGapExtensions(49);
  writeback->objectStream(header50, makeBuf(100));

  // Object 100 as END_OF_GROUP with gap extension marking objects 51-99
  ObjectHeader header100(0, 0, 100, 0, ObjectStatus::END_OF_GROUP);
  header100.extensions = makeObjectGapExtensions(49);
  writeback->objectStream(header100, nullptr);
  writeback.reset();

  // Ascending fetch within the group
  auto ascConsumer = std::make_shared<StrictMock<MockFetchConsumer>>();
  {
    InSequence seq;
    EXPECT_CALL(
        *ascConsumer,
        object(0, 0, 0, HasChainDataLengthOf(100), _, false, false))
        .WillOnce(Return(folly::unit));
    EXPECT_CALL(
        *ascConsumer,
        object(0, 0, 50, HasChainDataLengthOf(100), _, false, false))
        .WillOnce(Return(folly::unit));
    EXPECT_CALL(*ascConsumer, endOfGroup(0, 0, 100, true))
        .WillOnce(Return(folly::unit));
  }
  // Fetch from {0, 0} to {0, 101} to cover all objects in group 0
  auto res =
      co_await cache_.fetch(getFetch({0, 0}, {0, 101}), ascConsumer, upstream_);
  EXPECT_TRUE(res.hasValue());
}

CO_TEST_F(MoQCacheTest, TestDescendingSingleIntermediateGroup) {
  // Validates the off-by-one fix in getGapRanges: when there is exactly one
  // intermediate group between start and end in descending order, it must be
  // marked as a gap.

  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);

  // Group 3 with object 0 as END_OF_GROUP
  ObjectHeader header3(3, 0, 0, 0, ObjectStatus::END_OF_GROUP);
  writeback->objectStream(header3, makeBuf(100));

  // Group 5 with object 0 as END_OF_GROUP, gap extension for group 4
  ObjectHeader header5(5, 0, 0, 0, ObjectStatus::END_OF_GROUP);
  header5.extensions = makeGroupGapExtensions(1); // Group 4 doesn't exist
  writeback->objectStream(header5, makeBuf(100));
  writeback.reset();

  // Descending fetch from {5, 0} to {3, 0} - should hit 5, skip 4, hit 3
  auto descConsumer = std::make_shared<StrictMock<MockFetchConsumer>>();
  {
    InSequence seq;
    EXPECT_CALL(*descConsumer, endOfGroup(5, 0, 0, false))
        .WillOnce(Return(folly::unit));
    EXPECT_CALL(*descConsumer, endOfGroup(3, 0, 0, true))
        .WillOnce(Return(folly::unit));
  }
  auto res = co_await cache_.fetch(
      getFetch({3, 0}, {5, 1}, GroupOrder::NewestFirst),
      descConsumer,
      upstream_);
  EXPECT_TRUE(res.hasValue());
}

CO_TEST_F(MoQCacheTest, TestDescendingAdjacentGroups) {
  // Adjacent groups with no intermediate group — verify no gap issues.

  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);

  ObjectHeader header3(3, 0, 0, 0, ObjectStatus::END_OF_GROUP);
  writeback->objectStream(header3, makeBuf(100));

  ObjectHeader header4(4, 0, 0, 0, ObjectStatus::END_OF_GROUP);
  writeback->objectStream(header4, makeBuf(100));
  writeback.reset();

  auto descConsumer = std::make_shared<StrictMock<MockFetchConsumer>>();
  {
    InSequence seq;
    EXPECT_CALL(*descConsumer, endOfGroup(4, 0, 0, false))
        .WillOnce(Return(folly::unit));
    EXPECT_CALL(*descConsumer, endOfGroup(3, 0, 0, true))
        .WillOnce(Return(folly::unit));
  }
  auto res = co_await cache_.fetch(
      getFetch({3, 0}, {4, 1}, GroupOrder::NewestFirst),
      descConsumer,
      upstream_);
  EXPECT_TRUE(res.hasValue());
}

CO_TEST_F(MoQCacheTest, TestDescendingGapNearGroupZero) {
  // Groups 0 and 2 cached, group 1 is a gap, descending fetch.

  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);

  ObjectHeader header0(0, 0, 0, 0, ObjectStatus::END_OF_GROUP);
  writeback->objectStream(header0, makeBuf(100));

  ObjectHeader header2(2, 0, 0, 0, ObjectStatus::END_OF_GROUP);
  header2.extensions = makeGroupGapExtensions(1); // Group 1 doesn't exist
  writeback->objectStream(header2, makeBuf(100));
  writeback.reset();

  auto descConsumer = std::make_shared<StrictMock<MockFetchConsumer>>();
  {
    InSequence seq;
    EXPECT_CALL(*descConsumer, endOfGroup(2, 0, 0, false))
        .WillOnce(Return(folly::unit));
    EXPECT_CALL(*descConsumer, endOfGroup(0, 0, 0, true))
        .WillOnce(Return(folly::unit));
  }
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {2, 1}, GroupOrder::NewestFirst),
      descConsumer,
      upstream_);
  EXPECT_TRUE(res.hasValue());
}

// Regression: DESC getGapRanges range #1 used to extend to {topGroup, MAX}
// instead of clamping to fetchEnd, so a cold DESC fetch could mark positions
// above fetchEnd.object as nonexistent and suppress later upstream fetches.
CO_TEST_F(MoQCacheTest, TestDescendingFetchDoesNotMarkTopGroupTailAsGap) {
  auto firstConsumer = std::make_shared<NiceMock<MockFetchConsumer>>();
  ON_CALL(*firstConsumer, object(_, _, _, _, _, _, _))
      .WillByDefault(Return(folly::unit));
  ON_CALL(*firstConsumer, endOfFetch()).WillByDefault(Return(folly::unit));
  EXPECT_CALL(*upstream_, fetch(_, _))
      .WillOnce([this](Fetch fetch, std::shared_ptr<FetchConsumer> consumer) {
        auto [standalone, joining] = fetchType(fetch);
        EXPECT_EQ(standalone->start, (AbsoluteLocation{3, 3}));
        EXPECT_EQ(standalone->end, (AbsoluteLocation{5, 10}));
        EXPECT_EQ(fetch.groupOrder, GroupOrder::NewestFirst);
        auto res =
            consumer->object(3, 0, 3, makeBuf(100), noExtensions(), true);
        EXPECT_FALSE(res.hasError());
        res = consumer->endOfFetch();
        EXPECT_FALSE(res.hasError());
        upstreamFetchHandle_ =
            std::make_shared<moxygen::MockFetchHandle>(FetchOk{
                0,
                GroupOrder::NewestFirst,
                false,
                AbsoluteLocation{3, 3},
            });
        return folly::coro::makeTask<Publisher::FetchResult>(
            upstreamFetchHandle_);
      })
      .RetiresOnSaturation();

  auto res = co_await cache_.fetch(
      getFetch({3, 3}, {5, 10}, GroupOrder::NewestFirst),
      firstConsumer,
      upstream_);
  EXPECT_TRUE(res.hasValue());

  // {5, 20} was outside the original fetch range; cache must reach upstream.
  auto laterConsumer = std::make_shared<NiceMock<MockFetchConsumer>>();
  ON_CALL(*laterConsumer, endOfFetch()).WillByDefault(Return(folly::unit));
  EXPECT_CALL(*upstream_, fetch(_, _))
      .WillOnce([this](Fetch fetch, std::shared_ptr<FetchConsumer> consumer) {
        auto [standalone, joining] = fetchType(fetch);
        EXPECT_EQ(standalone->start, (AbsoluteLocation{5, 20}));
        EXPECT_EQ(standalone->end, (AbsoluteLocation{5, 21}));
        EXPECT_EQ(fetch.groupOrder, GroupOrder::OldestFirst);
        auto res = consumer->endOfFetch();
        EXPECT_FALSE(res.hasError());
        upstreamFetchHandle_ =
            std::make_shared<moxygen::MockFetchHandle>(FetchOk{
                0,
                GroupOrder::OldestFirst,
                false,
                AbsoluteLocation{5, 20},
            });
        return folly::coro::makeTask<Publisher::FetchResult>(
            upstreamFetchHandle_);
      })
      .RetiresOnSaturation();

  res = co_await cache_.fetch(
      getFetch({5, 20}, {5, 21}, GroupOrder::OldestFirst),
      laterConsumer,
      upstream_);
  EXPECT_TRUE(res.hasValue());
}

// Regression: DESC getGapRanges range #3 used to start at {bottomGroup, 0}
// instead of clamping to fetchStart.object, shadowing positions below the
// requested lower bound.
CO_TEST_F(MoQCacheTest, TestDescendingFetchDoesNotMarkBottomGroupHeadAsGap) {
  auto firstConsumer = std::make_shared<NiceMock<MockFetchConsumer>>();
  ON_CALL(*firstConsumer, object(_, _, _, _, _, _, _))
      .WillByDefault(Return(folly::unit));
  ON_CALL(*firstConsumer, endOfFetch()).WillByDefault(Return(folly::unit));
  EXPECT_CALL(*upstream_, fetch(_, _))
      .WillOnce([this](Fetch fetch, std::shared_ptr<FetchConsumer> consumer) {
        auto [standalone, joining] = fetchType(fetch);
        EXPECT_EQ(standalone->start, (AbsoluteLocation{3, 5}));
        EXPECT_EQ(standalone->end, (AbsoluteLocation{5, 10}));
        EXPECT_EQ(fetch.groupOrder, GroupOrder::NewestFirst);
        auto res =
            consumer->object(3, 0, 5, makeBuf(100), noExtensions(), true);
        EXPECT_FALSE(res.hasError());
        res = consumer->endOfFetch();
        EXPECT_FALSE(res.hasError());
        upstreamFetchHandle_ =
            std::make_shared<moxygen::MockFetchHandle>(FetchOk{
                0,
                GroupOrder::NewestFirst,
                false,
                AbsoluteLocation{3, 5},
            });
        return folly::coro::makeTask<Publisher::FetchResult>(
            upstreamFetchHandle_);
      })
      .RetiresOnSaturation();

  auto res = co_await cache_.fetch(
      getFetch({3, 5}, {5, 10}, GroupOrder::NewestFirst),
      firstConsumer,
      upstream_);
  EXPECT_TRUE(res.hasValue());

  // {3, 1} was below fetchStart.object=5; cache must reach upstream.
  auto laterConsumer = std::make_shared<NiceMock<MockFetchConsumer>>();
  ON_CALL(*laterConsumer, endOfFetch()).WillByDefault(Return(folly::unit));
  EXPECT_CALL(*upstream_, fetch(_, _))
      .WillOnce([this](Fetch fetch, std::shared_ptr<FetchConsumer> consumer) {
        auto [standalone, joining] = fetchType(fetch);
        EXPECT_EQ(standalone->start, (AbsoluteLocation{3, 1}));
        EXPECT_EQ(standalone->end, (AbsoluteLocation{3, 2}));
        auto res = consumer->endOfFetch();
        EXPECT_FALSE(res.hasError());
        upstreamFetchHandle_ =
            std::make_shared<moxygen::MockFetchHandle>(FetchOk{
                0,
                GroupOrder::OldestFirst,
                false,
                AbsoluteLocation{3, 1},
            });
        return folly::coro::makeTask<Publisher::FetchResult>(
            upstreamFetchHandle_);
      })
      .RetiresOnSaturation();

  res = co_await cache_.fetch(
      getFetch({3, 1}, {3, 2}, GroupOrder::OldestFirst),
      laterConsumer,
      upstream_);
  EXPECT_TRUE(res.hasValue());
}

// Regression: DESC finFetch tail-marked against raw end_ (the user's highest
// endpoint) instead of the iterator's order-aware end. Combined with the
// off-by-one in cacheImpl, this could shadow the just-cached object.
CO_TEST_F(MoQCacheTest, TestDescendingFetchDoesNotGapCachedObject) {
  auto firstConsumer = std::make_shared<NiceMock<MockFetchConsumer>>();
  ON_CALL(*firstConsumer, object(_, _, _, _, _, _, _))
      .WillByDefault(Return(folly::unit));
  ON_CALL(*firstConsumer, endOfFetch()).WillByDefault(Return(folly::unit));
  EXPECT_CALL(*upstream_, fetch(_, _))
      .WillOnce([this](Fetch fetch, std::shared_ptr<FetchConsumer> consumer) {
        auto [standalone, joining] = fetchType(fetch);
        EXPECT_EQ(standalone->start, (AbsoluteLocation{3, 3}));
        EXPECT_EQ(standalone->end, (AbsoluteLocation{5, 10}));
        EXPECT_EQ(fetch.groupOrder, GroupOrder::NewestFirst);
        auto res =
            consumer->object(3, 0, 3, makeBuf(100), noExtensions(), true);
        EXPECT_FALSE(res.hasError());
        res = consumer->endOfFetch();
        EXPECT_FALSE(res.hasError());
        upstreamFetchHandle_ =
            std::make_shared<moxygen::MockFetchHandle>(FetchOk{
                0,
                GroupOrder::NewestFirst,
                false,
                AbsoluteLocation{3, 3},
            });
        return folly::coro::makeTask<Publisher::FetchResult>(
            upstreamFetchHandle_);
      })
      .RetiresOnSaturation();

  auto res = co_await cache_.fetch(
      getFetch({3, 3}, {5, 10}, GroupOrder::NewestFirst),
      firstConsumer,
      upstream_);
  EXPECT_TRUE(res.hasValue());

  // The cached object at {3, 3} must remain servable from cache.
  auto serveConsumer = std::make_shared<NiceMock<MockFetchConsumer>>();
  ON_CALL(*serveConsumer, endOfFetch()).WillByDefault(Return(folly::unit));
  EXPECT_CALL(*serveConsumer, object(3, 0, 3, _, _, true, _))
      .WillOnce(Return(folly::unit));
  res = co_await cache_.fetch(
      getFetch({3, 3}, {3, 4}, GroupOrder::OldestFirst),
      serveConsumer,
      upstream_);
  EXPECT_TRUE(res.hasValue());
}

TEST_F(MoQCacheTest, TestForwardingPreferenceMismatchIsMalformedTrack) {
  // If an object is cached with one forwarding preference and we try to cache
  // the same object with a different forwarding preference, it should fail
  // with MALFORMED_TRACK
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);

  // (forwardingPreferenceIsDatagram = false)
  auto result1 =
      writeback->objectStream(ObjectHeader(0, 0, 0, 0, 100), makeBuf(100));
  EXPECT_TRUE(result1.hasValue());

  // (forwardingPreferenceIsDatagram = true)
  auto result2 =
      writeback->datagram(ObjectHeader(0, 0, 0, 0, 100), makeBuf(100));
  EXPECT_TRUE(result2.hasError());
  EXPECT_EQ(result2.error().code, MoQPublishError::MALFORMED_TRACK);
}

// ============================================================================
// Bounded Cache Tests
// ============================================================================

CO_TEST_F(MoQCacheTest, TestTrackEviction) {
  // Set cache to max 2 tracks
  cache_.setMaxCachedTracks(2);

  FullTrackName track1{TrackNamespace{{"ns"}}, "track1"};
  FullTrackName track2{TrackNamespace{{"ns"}}, "track2"};
  FullTrackName track3{TrackNamespace{{"ns"}}, "track3"};

  // Subscribe to track1 and track2 (fill cache)
  auto sub1 = cache_.getSubscribeWriteback(track1, trackConsumer_);
  auto sub2 = cache_.getSubscribeWriteback(track2, trackConsumer_);

  EXPECT_EQ(cache_.size(), 2);

  // End subscriptions to make tracks evictable
  sub1.reset();
  sub2.reset();

  // Subscribe to track3 - should evict track1 (oldest evictable)
  auto sub3 = cache_.getSubscribeWriteback(track3, trackConsumer_);

  EXPECT_EQ(cache_.size(), 2);
  EXPECT_FALSE(cache_.hasTrack(track1)); // track1 evicted
  EXPECT_TRUE(cache_.hasTrack(track2));
  EXPECT_TRUE(cache_.hasTrack(track3));
  co_return;
}

CO_TEST_F(MoQCacheTest, TestNoEvictDuringSubscribe) {
  // Set cache to max 2 tracks
  cache_.setMaxCachedTracks(2);

  FullTrackName track1{TrackNamespace{{"ns"}}, "track1"};
  FullTrackName track2{TrackNamespace{{"ns"}}, "track2"};
  FullTrackName track3{TrackNamespace{{"ns"}}, "track3"};

  // Subscribe to track1 and track2 (both active, not evictable)
  auto sub1 = cache_.getSubscribeWriteback(track1, trackConsumer_);
  auto sub2 = cache_.getSubscribeWriteback(track2, trackConsumer_);

  EXPECT_EQ(cache_.size(), 2);

  // Subscribe to track3 - cannot evict track1 or track2 (active subscriptions)
  // Cache temporarily goes to 3 tracks
  auto sub3 = cache_.getSubscribeWriteback(track3, trackConsumer_);

  EXPECT_EQ(cache_.size(), 3); // Temporarily over limit
  EXPECT_TRUE(cache_.hasTrack(track1));
  EXPECT_TRUE(cache_.hasTrack(track2));
  EXPECT_TRUE(cache_.hasTrack(track3));

  // End sub1, making track1 evictable
  sub1.reset();

  // Subscribe to track4 - should evict track1 now
  FullTrackName track4{TrackNamespace{{"ns"}}, "track4"};
  auto sub4 = cache_.getSubscribeWriteback(track4, trackConsumer_);

  EXPECT_EQ(cache_.size(), 3);           // Evicted track1, added track4
  EXPECT_FALSE(cache_.hasTrack(track1)); // track1 evicted
  EXPECT_TRUE(cache_.hasTrack(track2));
  EXPECT_TRUE(cache_.hasTrack(track3));
  EXPECT_TRUE(cache_.hasTrack(track4));
  co_return;
}

CO_TEST_F(MoQCacheTest, TestNoEvictDuringFetch) {
  // Test that tracks with active fetches cannot be evicted
  // We'll simulate this by checking activeFetchCount
  cache_.setMaxCachedTracks(2);

  FullTrackName track1{TrackNamespace{{"ns"}}, "track1"};
  FullTrackName track2{TrackNamespace{{"ns"}}, "track2"};
  FullTrackName track3{TrackNamespace{{"ns"}}, "track3"};

  // Subscribe to track1, populate it, then end subscription
  auto sub1 = cache_.getSubscribeWriteback(track1, trackConsumer_);
  sub1->datagram(ObjectHeader(0, 0, 0, 0, 100), makeBuf(100));
  sub1.reset();

  // Subscribe to track2, populate it, then end subscription
  auto sub2 = cache_.getSubscribeWriteback(track2, trackConsumer_);
  sub2->datagram(ObjectHeader(0, 0, 0, 0, 100), makeBuf(100));
  sub2.reset();

  EXPECT_EQ(cache_.size(), 2);

  // Both tracks are evictable now. Subscribe to track3.
  // This should evict track1 (oldest)
  auto sub3 = cache_.getSubscribeWriteback(track3, trackConsumer_);
  sub3.reset();

  EXPECT_EQ(cache_.size(), 2);
  EXPECT_FALSE(cache_.hasTrack(track1)); // track1 evicted
  EXPECT_TRUE(cache_.hasTrack(track2));
  EXPECT_TRUE(cache_.hasTrack(track3));
  co_return;
}

CO_TEST_F(MoQCacheTest, TestGroupEviction) {
  // Set cache to max 100 tracks and 2 groups per track
  cache_.setMaxCachedGroupsPerTrack(2);

  // Populate cache with 3 groups
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);

  writeback->datagram(ObjectHeader(0, 0, 0, 0, 100), makeBuf(100));
  writeback->datagram(ObjectHeader(1, 0, 0, 0, 100), makeBuf(100));
  writeback->datagram(ObjectHeader(2, 0, 0, 0, 100), makeBuf(100));

  // End subscription to make track evictable
  writeback.reset();

  // Verify 3 groups are cached
  EXPECT_TRUE(cache_.hasCachedObject(kTestTrackName, {0, 0}));
  EXPECT_TRUE(cache_.hasCachedObject(kTestTrackName, {1, 0}));
  EXPECT_TRUE(cache_.hasCachedObject(kTestTrackName, {2, 0}));

  // Subscribe again and add a 4th group - should evict group 0 (oldest)
  writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);
  writeback->datagram(ObjectHeader(3, 0, 0, 0, 100), makeBuf(100));
  writeback.reset();

  // Verify group 0 evicted, groups 1, 2, 3 remain
  EXPECT_FALSE(cache_.hasCachedObject(kTestTrackName, {0, 0}));
  EXPECT_TRUE(cache_.hasCachedObject(kTestTrackName, {1, 0}));
  EXPECT_TRUE(cache_.hasCachedObject(kTestTrackName, {2, 0}));
  EXPECT_TRUE(cache_.hasCachedObject(kTestTrackName, {3, 0}));
  co_return;
}

CO_TEST_F(MoQCacheTest, TestGroupNotEvictedDuringActiveWrite) {
  // Verify that a group being actively written to via SubgroupWriteback
  // is not evicted when a new group triggers eviction.
  cache_.setMaxCachedGroupsPerTrack(2);

  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);

  // Begin a subgroup in group 0 with a multi-part object
  auto sub0 = writeback->beginSubgroup(0, 0, 0);
  EXPECT_TRUE(sub0.hasValue());
  auto res = sub0.value()->beginObject(0, 200, makeBuf(100), {});
  EXPECT_TRUE(res.hasValue());

  // Write groups 1, 2, 3 via datagrams. With limit=2, creating group 3
  // triggers eviction. Without the fix, group 0 is in the LRU and gets
  // evicted while sub0 still holds a reference to it.
  writeback->datagram(ObjectHeader(1, 0, 0, 0, 100), makeBuf(100));
  writeback->datagram(ObjectHeader(2, 0, 0, 0, 100), makeBuf(100));
  writeback->datagram(ObjectHeader(3, 0, 0, 0, 100), makeBuf(100));

  // Group 0's subgroup is still active - writing more payload must not crash
  auto payloadRes = sub0.value()->objectPayload(makeBuf(100), true);
  EXPECT_TRUE(payloadRes.hasValue());

  // Group 0 should still be cached since it was pinned
  EXPECT_TRUE(cache_.hasCachedObject(kTestTrackName, {0, 0}));

  co_return;
}

CO_TEST_F(MoQCacheTest, TestGroupPinnedUntilLastSubgroupCloses) {
  cache_.setMaxCachedGroupsPerTrack(2);
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);

  auto sub0 = writeback->beginSubgroup(0, 0, 0).value();
  auto sub1 = writeback->beginSubgroup(0, 1, 0).value();
  EXPECT_TRUE(sub0->object(0, makeBuf(100), {}, false).hasValue());
  EXPECT_TRUE(sub1->object(1, makeBuf(100), {}, false).hasValue());

  // Closing one subgroup must not unpin a group the other is still writing.
  sub0.reset();
  writeback->datagram(ObjectHeader(1, 0, 0, 0, 100), makeBuf(100));
  writeback->datagram(ObjectHeader(2, 0, 0, 0, 100), makeBuf(100));
  writeback->datagram(ObjectHeader(3, 0, 0, 0, 100), makeBuf(100));
  EXPECT_TRUE(cache_.hasCachedObject(kTestTrackName, {0, 0}));

  // Once the last subgroup closes, group 0 re-enters the LRU as the newest
  // entry and ages out normally.
  sub1.reset();
  writeback->datagram(ObjectHeader(4, 0, 0, 0, 100), makeBuf(100));
  writeback->datagram(ObjectHeader(5, 0, 0, 0, 100), makeBuf(100));
  EXPECT_TRUE(cache_.hasCachedObject(kTestTrackName, {0, 0}));
  writeback->datagram(ObjectHeader(6, 0, 0, 0, 100), makeBuf(100));
  EXPECT_FALSE(cache_.hasCachedObject(kTestTrackName, {0, 0}));

  writeback.reset();
  co_return;
}

CO_TEST_F(MoQCacheTest, TestGroupNotEvictedDuringActiveFetch) {
  // Verify that a group being actively fetched into cannot be evicted
  // when a concurrent subscribe writeback adds enough groups to trigger
  // group eviction.
  cache_.setMaxCachedGroupsPerTrack(2);
  auto exec = co_await folly::coro::co_current_executor;

  // Pre-cache objects {0, 0} and {0, 2} via subscribe writeback,
  // leaving {0, 1} as a cache miss within the known range.
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);
  writeback->datagram(ObjectHeader(0, 0, 0, 0, 100), makeBuf(100));
  writeback->datagram(ObjectHeader(0, 0, 2, 0, 100), makeBuf(100));

  // Set up upstream fetch for the miss at {0, 1}. When established,
  // add groups via subscribe writeback to trigger group eviction,
  // then complete the upstream fetch.
  folly::coro::Baton fetchDone;
  expectUpstreamFetch({0, 1}, {0, 2}, false, AbsoluteLocation{0, 2})
      .via(exec)
      .thenTry([this, &writeback, &fetchDone](const auto&) {
        // Add groups 1, 2, 3. With limit=2, creating group 3 triggers
        // eviction. Without the fix, group 0 is in the LRU and gets
        // evicted while the fetch is actively writing into it.
        writeback->datagram(ObjectHeader(1, 0, 0, 0, 100), makeBuf(100));
        writeback->datagram(ObjectHeader(2, 0, 0, 0, 100), makeBuf(100));
        writeback->datagram(ObjectHeader(3, 0, 0, 0, 100), makeBuf(100));

        // Group 0 should still be cached since the fetch pins it
        EXPECT_TRUE(cache_.hasCachedObject(kTestTrackName, {0, 0}));

        // Complete the upstream fetch
        upstreamFetchConsumer_->object(0, 0, 1, makeBuf(100));
        upstreamFetchConsumer_->endOfFetch();
        fetchDone.post();
      });

  {
    InSequence seq;
    EXPECT_CALL(*consumer_, object(0, _, 0, _, _, _, _))
        .WillOnce(Return(folly::unit));
    EXPECT_CALL(*consumer_, object(0, _, 1, _, _, _, _))
        .WillOnce(Return(folly::unit));
    // {0, 2} served from cache with fin=true (last object in range)
    EXPECT_CALL(*consumer_, object(0, _, 2, _, _, true, _))
        .WillOnce(Return(folly::unit));
  }

  auto res =
      co_await cache_.fetch(getFetch({0, 0}, {0, 3}), consumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  co_await fetchDone;
  writeback.reset();
}

CO_TEST_F(MoQCacheTest, TestFreshlyCreatedGroupNotEvictedDuringFetch) {
  // Like TestGroupNotEvictedDuringActiveFetch but starts cold: the fetch's
  // start group does not exist when FetchWriteback is constructed, so it
  // gets created later by onObject and added to the LRU. A concurrent
  // writeback that triggers group eviction must NOT evict the freshly
  // created group while the fetch is still writing into it.
  cache_.setMaxCachedGroupsPerTrack(2);
  auto exec = co_await folly::coro::co_current_executor;
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);

  folly::coro::Baton fetchDone;
  expectUpstreamFetch({0, 0}, {0, 2}, false, AbsoluteLocation{0, 2})
      .via(exec)
      .thenTry([this, &writeback, &fetchDone](const auto&) {
        // Deliver first object — creates group 0 in the cache and adds
        // it to the LRU.
        upstreamFetchConsumer_->object(0, 0, 0, makeBuf(100));

        // Concurrent writeback adds groups 1, 2, 3. With limit=2, the
        // third insert (group 3) triggers eviction. Group 0 is the
        // oldest LRU entry; without pinning it gets evicted while the
        // fetch is still actively writing into it.
        writeback->datagram(ObjectHeader(1, 0, 0, 0, 100), makeBuf(100));
        writeback->datagram(ObjectHeader(2, 0, 0, 0, 100), makeBuf(100));
        writeback->datagram(ObjectHeader(3, 0, 0, 0, 100), makeBuf(100));

        // The fetch is still in progress on group 0 — it must remain.
        EXPECT_TRUE(cache_.hasCachedObject(kTestTrackName, {0, 0}));

        upstreamFetchConsumer_->object(0, 0, 1, makeBuf(100));
        upstreamFetchConsumer_->endOfFetch();
        fetchDone.post();
      });

  EXPECT_CALL(*consumer_, object(_, _, _, _, _, _, _))
      .WillRepeatedly(Return(folly::unit));
  EXPECT_CALL(*consumer_, endOfFetch()).WillOnce(Return(folly::unit));

  auto res =
      co_await cache_.fetch(getFetch({0, 0}, {0, 2}), consumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  co_await fetchDone;
  writeback.reset();
}

CO_TEST_F(MoQCacheTest, TestGroupNotEvictedAfterCrossingGroupBoundary) {
  // After updateInProgress re-keys to a new group, the new map key points
  // at a group that doesn't exist yet — same hole as the start-group case.
  // When onObject creates the new group and a concurrent writeback
  // triggers eviction, the actively-being-written new group must not be
  // evicted.
  cache_.setMaxCachedGroupsPerTrack(2);
  auto exec = co_await folly::coro::co_current_executor;
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);

  folly::coro::Baton fetchDone;
  expectUpstreamFetch({0, 0}, {1, 1}, false, AbsoluteLocation{1, 1})
      .via(exec)
      .thenTry([this, &writeback, &fetchDone](const auto&) {
        // Drive the fetch through the start of group 0 then across the
        // boundary into group 1. updateInProgress re-keys the entry to
        // {1, 0}; onObject for {1, 0} then creates group 1 and adds it
        // to the LRU.
        upstreamFetchConsumer_->object(0, 0, 0, makeBuf(100));
        upstreamFetchConsumer_->endOfGroup(0, 0, 1);
        upstreamFetchConsumer_->object(1, 0, 0, makeBuf(100));

        // Concurrent writeback adds groups 2, 3, 4. With limit=2, the
        // third insert (group 4) triggers eviction. groupLRU at this
        // point contains [3, 2, 1, 0] (front=newest); evicting back
        // removes group 0, then if size still > limit, group 1 — which
        // is being actively written by the fetch — also gets evicted
        // unless pinned.
        writeback->datagram(ObjectHeader(2, 0, 0, 0, 100), makeBuf(100));
        writeback->datagram(ObjectHeader(3, 0, 0, 0, 100), makeBuf(100));
        writeback->datagram(ObjectHeader(4, 0, 0, 0, 100), makeBuf(100));

        // Group 1 is being actively written by the fetch — must remain.
        EXPECT_TRUE(cache_.hasCachedObject(kTestTrackName, {1, 0}));

        upstreamFetchConsumer_->endOfFetch();
        fetchDone.post();
      });

  EXPECT_CALL(*consumer_, object(_, _, _, _, _, _, _))
      .WillRepeatedly(Return(folly::unit));
  EXPECT_CALL(*consumer_, endOfGroup(_, _, _, _))
      .WillRepeatedly(Return(folly::unit));
  EXPECT_CALL(*consumer_, endOfFetch()).WillOnce(Return(folly::unit));

  auto res =
      co_await cache_.fetch(getFetch({0, 0}, {1, 1}), consumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  co_await fetchDone;
  writeback.reset();
}

CO_TEST_F(MoQCacheTest, TestCachedGroupNotEvictedWhileFetchServesIt) {
  // Groups 0 and 1 come from upstream before cached group 2 is served.
  // Creating group 1 forces an eviction while group 2 is the oldest in the
  // LRU, and group 2 must stay cached until the fetch has served it.
  cache_.setMaxCachedGroupsPerTrack(3);
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);
  writeback->datagram(ObjectHeader(2, 0, 0, 0, 100), makeBuf(100));
  writeback->datagram(ObjectHeader(2, 0, 1, 0, 100), makeBuf(100));
  writeback->datagram(
      ObjectHeader(2, 0, 2, 0, ObjectStatus::END_OF_GROUP), nullptr);
  writeback->datagram(ObjectHeader(10, 0, 0, 0, 100), makeBuf(100));
  writeback->datagram(ObjectHeader(3, 0, 0, 0, 100), makeBuf(100));
  writeback->datagram(ObjectHeader(3, 0, 1, 0, 100), makeBuf(100));
  writeback.reset();

  // An end object of 0 means all of group 1.
  expectUpstreamFetch({0, 0}, {1, 0}, false, AbsoluteLocation{2, 0});
  expectFetchObjects({0, 0}, {3, 2}, false, 2, 1, 1, true);
  auto res = co_await cache_.fetch(
      getFetch({0, 0}, {3, 2}), trackingConsumer_, upstream_);
  EXPECT_TRUE(res.hasValue());
  co_await folly::coro::co_reschedule_on_current_executor;
  serveCacheRangeFromUpstream({0, 0}, {2, 0}, 2, 1, 1, true);
  co_await folly::coro::co_reschedule_on_current_executor;

  EXPECT_FALSE(cache_.hasCachedObject(kTestTrackName, {10, 0}));
}

CO_TEST_F(MoQCacheTest, TestEvictTrackWithSmallCache) {
  // Test basic eviction with a very small cache
  cache_.setMaxCachedTracks(1); // Max 1 track

  FullTrackName track1{TrackNamespace{{"ns"}}, "track1"};
  FullTrackName track2{TrackNamespace{{"ns"}}, "track2"};

  // Subscribe to track1, populate it, then end subscription
  auto sub1 = cache_.getSubscribeWriteback(track1, trackConsumer_);
  sub1->datagram(ObjectHeader(0, 0, 0, 0, 100), makeBuf(100));
  sub1.reset();

  EXPECT_EQ(cache_.size(), 1);
  EXPECT_TRUE(cache_.hasTrack(track1));

  // Subscribe to track2 - should evict track1
  auto sub2 = cache_.getSubscribeWriteback(track2, trackConsumer_);
  sub2.reset();

  EXPECT_EQ(cache_.size(), 1);
  EXPECT_FALSE(cache_.hasTrack(track1)); // track1 evicted
  EXPECT_TRUE(cache_.hasTrack(track2));
  co_return;
}

CO_TEST_F(MoQCacheTest, TestLRUEvictionOrder) {
  // Test that LRU eviction order is correct
  cache_.setMaxCachedTracks(3);

  FullTrackName track1{TrackNamespace{{"ns"}}, "track1"};
  FullTrackName track2{TrackNamespace{{"ns"}}, "track2"};
  FullTrackName track3{TrackNamespace{{"ns"}}, "track3"};
  FullTrackName track4{TrackNamespace{{"ns"}}, "track4"};

  // Subscribe to track1, track2, track3 in order
  auto sub1 = cache_.getSubscribeWriteback(track1, trackConsumer_);
  auto sub2 = cache_.getSubscribeWriteback(track2, trackConsumer_);
  auto sub3 = cache_.getSubscribeWriteback(track3, trackConsumer_);

  // End all subscriptions (all evictable, track1 is oldest)
  sub1.reset();
  sub2.reset();
  sub3.reset();

  // Subscribe to track4 - should evict track1 (oldest)
  auto sub4 = cache_.getSubscribeWriteback(track4, trackConsumer_);

  EXPECT_FALSE(cache_.hasTrack(track1)); // track1 evicted
  EXPECT_TRUE(cache_.hasTrack(track2));
  EXPECT_TRUE(cache_.hasTrack(track3));
  EXPECT_TRUE(cache_.hasTrack(track4));

  // Touch track2 (access it to move to front of LRU)
  auto sub2_again = cache_.getSubscribeWriteback(track2, trackConsumer_);
  sub2_again.reset();
  sub4.reset();

  // Subscribe to track1 again - should evict track3 (now oldest)
  auto sub1_again = cache_.getSubscribeWriteback(track1, trackConsumer_);

  EXPECT_TRUE(cache_.hasTrack(track1));
  EXPECT_TRUE(cache_.hasTrack(track2));
  EXPECT_FALSE(cache_.hasTrack(track3)); // track3 evicted
  EXPECT_TRUE(cache_.hasTrack(track4));
  co_return;
}

CO_TEST_F(MoQCacheTest, TestTrackChurnWithActiveSubscriptions) {
  // Test oversubscription when all tracks have active subscriptions
  cache_.setMaxCachedTracks(3); // max 3 tracks

  FullTrackName track1{TrackNamespace{{"ns"}}, "track1"};
  FullTrackName track2{TrackNamespace{{"ns"}}, "track2"};
  FullTrackName track3{TrackNamespace{{"ns"}}, "track3"};
  FullTrackName track4{TrackNamespace{{"ns"}}, "track4"};
  FullTrackName track5{TrackNamespace{{"ns"}}, "track5"};

  // Subscribe to 3 tracks (all active, not evictable)
  auto sub1 = cache_.getSubscribeWriteback(track1, trackConsumer_);
  auto sub2 = cache_.getSubscribeWriteback(track2, trackConsumer_);
  auto sub3 = cache_.getSubscribeWriteback(track3, trackConsumer_);

  EXPECT_EQ(cache_.size(), 3);

  // Subscribe to track4 - cache goes to 4 (temporarily over limit)
  auto sub4 = cache_.getSubscribeWriteback(track4, trackConsumer_);
  EXPECT_EQ(cache_.size(), 4);

  // End sub1, making track1 evictable
  sub1.reset();

  // Subscribe to track5 - should evict track1 and stay at 4
  auto sub5 = cache_.getSubscribeWriteback(track5, trackConsumer_);

  EXPECT_EQ(cache_.size(), 4);
  EXPECT_FALSE(cache_.hasTrack(track1)); // track1 evicted
  EXPECT_TRUE(cache_.hasTrack(track2));
  EXPECT_TRUE(cache_.hasTrack(track3));
  EXPECT_TRUE(cache_.hasTrack(track4));
  EXPECT_TRUE(cache_.hasTrack(track5));

  // End all subscriptions
  sub2.reset();
  sub3.reset();
  sub4.reset();
  sub5.reset();

  // Subscribe to track1 again - should evict one track (oldest: track2)
  // Note: We only evict one track at a time, so size will be 4
  auto sub1_again = cache_.getSubscribeWriteback(track1, trackConsumer_);

  EXPECT_EQ(cache_.size(), 4); // Evicted track2, added track1
  EXPECT_TRUE(cache_.hasTrack(track1));
  EXPECT_FALSE(cache_.hasTrack(track2)); // track2 was oldest, evicted
  EXPECT_TRUE(cache_.hasTrack(track3));
  EXPECT_TRUE(cache_.hasTrack(track4));
  EXPECT_TRUE(cache_.hasTrack(track5));
  co_return;
}

CO_TEST_F(MoQCacheTest, TestZeroMaxTracksUnlimited) {
  // Test that maxCachedTracks=0 means unlimited
  cache_.setMaxCachedTracks(0);

  // Create many tracks
  for (int i = 0; i < 200; i++) {
    FullTrackName track{
        TrackNamespace{{"ns"}}, folly::to<std::string>("track", i)};
    auto sub = cache_.getSubscribeWriteback(track, trackConsumer_);
    sub.reset();
  }

  // All tracks should still be in cache
  EXPECT_EQ(cache_.size(), 200);
  co_return;
}

CO_TEST_F(MoQCacheTest, TestFetchMakesTrackNonEvictable) {
  // Test that FetchWriteback constructor removes track from LRU (line 565)
  // and destructor adds it back (line 614)
  cache_.setMaxCachedTracks(2);

  // Populate kTestTrackName partially (objects 0-5)
  populateCacheRange({0, 0}, {0, 6});

  // Populate track2
  FullTrackName track2{TrackNamespace{{"ns"}}, "track2"};
  auto sub2 = cache_.getSubscribeWriteback(track2, trackConsumer_);
  sub2->datagram(ObjectHeader(0, 0, 0, 0, 100), makeBuf(100));
  sub2.reset();

  EXPECT_EQ(cache_.size(), 2);
  // LRU: kTestTrackName (older), track2 (newer)

  // Start fetch for objects 0-10 from kTestTrackName - partial miss (6-10 not
  // cached) This will create FetchWriteback and remove track from LRU
  expectFetchObjects({0, 0}, {0, 10}, true);
  expectUpstreamFetch({0, 6}, {0, 10}, 0, AbsoluteLocation{0, 10});
  auto fetchFut =
      co_withExecutor(
          co_await folly::coro::co_current_executor,
          cache_.fetch(getFetch({0, 0}, {0, 10}), consumer_, upstream_))
          .start()
          .via(co_await folly::coro::co_current_executor);

  // Give the fetch coroutine a chance to start and create FetchWriteback
  co_await folly::coro::co_reschedule_on_current_executor;
  co_await folly::coro::co_reschedule_on_current_executor;

  // Add track3 - should evict track2 (kTestTrackName not evictable due to
  // active fetch)
  FullTrackName track3{TrackNamespace{{"ns"}}, "track3"};
  auto sub3 = cache_.getSubscribeWriteback(track3, trackConsumer_);
  sub3.reset();

  EXPECT_EQ(cache_.size(), 2);
  EXPECT_TRUE(cache_.hasTrack(kTestTrackName)); // Protected by active fetch
  EXPECT_FALSE(cache_.hasTrack(track2));        // Evicted
  EXPECT_TRUE(cache_.hasTrack(track3));

  // Complete fetch by serving the upstream part
  serveCacheRangeFromUpstream({0, 6}, {0, 10});
  auto res = co_await std::move(fetchFut);
  EXPECT_TRUE(res.hasValue());

  // Now kTestTrackName is evictable again and was added to FRONT of LRU
  // (most recent). Add track2 - should evict track3 (oldest)
  auto sub2_again = cache_.getSubscribeWriteback(track2, trackConsumer_);
  sub2_again.reset();

  EXPECT_EQ(cache_.size(), 2);
  EXPECT_TRUE(cache_.hasTrack(kTestTrackName)); // Most recent after fetch
  EXPECT_TRUE(cache_.hasTrack(track2));         // Just added
  EXPECT_FALSE(cache_.hasTrack(track3));        // Oldest, got evicted
  co_return;
}

CO_TEST_F(MoQCacheTest, TestFetchNewTrackWithFullCacheEvicts) {
  // Test that fetch() on new track when cache full causes eviction
  // (lines 924-930: evictOldestTrackIfNeeded + addTrackToLRU)
  cache_.setMaxCachedTracks(2);

  // Populate two tracks via subscribe
  populateCacheRange({0, 0}, {0, 10});

  FullTrackName track2{TrackNamespace{{"ns"}}, "track2"};
  auto sub2 = cache_.getSubscribeWriteback(track2, trackConsumer_);
  sub2->datagram(ObjectHeader(0, 0, 0, 0, 100), makeBuf(100));
  sub2.reset();

  EXPECT_EQ(cache_.size(), 2);
  // LRU: kTestTrackName (older), track2 (newer)

  // Fetch new track3 (not in cache) - should evict kTestTrackName
  FullTrackName track3{TrackNamespace{{"ns"}}, "track3"};
  expectFetchObjects({0, 0}, {0, 5}, true);
  expectUpstreamFetch({0, 0}, {0, 5}, 0, AbsoluteLocation{0, 5});
  auto fetchFut =
      co_withExecutor(
          co_await folly::coro::co_current_executor,
          cache_.fetch(getFetch(track3, {0, 0}, {0, 5}), consumer_, upstream_))
          .start()
          .via(co_await folly::coro::co_current_executor);

  // Give the fetch coroutine a chance to start
  co_await folly::coro::co_reschedule_on_current_executor;
  co_await folly::coro::co_reschedule_on_current_executor;

  // track3 now in cache (non-evictable due to active fetch)
  // kTestTrackName should be evicted
  EXPECT_TRUE(cache_.hasTrack(track3));
  EXPECT_FALSE(cache_.hasTrack(kTestTrackName)); // Evicted to make room
  EXPECT_TRUE(cache_.hasTrack(track2));

  // Complete fetch
  serveCacheRangeFromUpstream({0, 0}, {0, 5});
  auto res = co_await std::move(fetchFut);
  EXPECT_TRUE(res.hasValue());

  EXPECT_EQ(cache_.size(), 2);
  EXPECT_TRUE(cache_.hasTrack(track2));
  EXPECT_TRUE(cache_.hasTrack(track3));
  co_return;
}

// Regression test: SubgroupWriteback::objectPayload() crashes when
// beginObject() was called with a null initialPayload. The cache entry is
// created with payload=nullptr and complete=false. When objectPayload() is
// subsequently called, it unconditionally does:
//   object->payload->appendChain(payload->clone());
// which dereferences the null payload pointer, causing a SEGV.
// The FetchWriteback version of objectPayload() correctly handles this case
// by checking for null and assigning instead of appending.
TEST_F(MoQCacheTest, SubgroupWritebackObjectPayloadNullInitialPayload) {
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);

  // beginSubgroup to get a SubgroupWriteback
  auto sgRes = writeback->beginSubgroup(0, 0, 0);
  ASSERT_TRUE(sgRes.hasValue());
  auto sg = std::move(sgRes.value());

  // Call beginObject with a null initialPayload (length=100 bytes to come)
  auto beginRes = sg->beginObject(
      /*objectID=*/0,
      /*length=*/100,
      /*initialPayload=*/nullptr,
      /*extensions=*/Extensions());
  ASSERT_TRUE(beginRes.hasValue());

  // Now call objectPayload - this will SEGV without the fix because
  // the cache entry's payload is null from the nullptr initialPayload above
  auto payload = makeBuf(100);
  auto payloadRes = sg->objectPayload(std::move(payload), false);
  EXPECT_TRUE(payloadRes.hasValue());
}

// Same test but with a non-null initialPayload followed by more payload data.
// This should work correctly (and did before the bug).
TEST_F(MoQCacheTest, SubgroupWritebackObjectPayloadWithInitialPayload) {
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);

  auto sgRes = writeback->beginSubgroup(0, 0, 0);
  ASSERT_TRUE(sgRes.hasValue());
  auto sg = std::move(sgRes.value());

  // Call beginObject with a non-null initialPayload (50 of 100 bytes)
  auto beginRes = sg->beginObject(
      /*objectID=*/0,
      /*length=*/100,
      /*initialPayload=*/makeBuf(50),
      /*extensions=*/Extensions());
  ASSERT_TRUE(beginRes.hasValue());

  // Call objectPayload with the remaining 50 bytes
  auto payloadRes = sg->objectPayload(makeBuf(50), false);
  EXPECT_TRUE(payloadRes.hasValue());

  // Verify the object is marked complete in the cache
  EXPECT_TRUE(cache_.hasCachedObject(kTestTrackName, {0, 0}));
}

// ============================================================================
// Max Cache Duration Tests
// ============================================================================

TEST_F(MoQCacheTest, TestMaxCacheDurationExpiration) {
  // Populate cache, advance clock past TTL, verify objects expire
  auto currentTime = MoQCache::SteadyClock::now();
  cache_.setClockForTesting([&currentTime]() { return currentTime; });

  populateCacheRange({0, 0}, {0, 5});
  EXPECT_TRUE(cache_.hasCachedObject(kTestTrackName, {0, 0}));

  cache_.setMaxCacheDuration(kTestTrackName, std::chrono::milliseconds(1000));

  // Advance clock past TTL
  currentTime += std::chrono::milliseconds(1001);

  EXPECT_FALSE(cache_.hasCachedObject(kTestTrackName, {0, 0}));
  EXPECT_FALSE(cache_.hasCachedObject(kTestTrackName, {0, 4}));
}

TEST_F(MoQCacheTest, TestMaxCacheDurationNotExpired) {
  // Advance clock within TTL, verify objects still cached
  auto currentTime = MoQCache::SteadyClock::now();
  cache_.setClockForTesting([&currentTime]() { return currentTime; });

  populateCacheRange({0, 0}, {0, 5});
  cache_.setMaxCacheDuration(kTestTrackName, std::chrono::milliseconds(1000));

  // Advance clock within TTL
  currentTime += std::chrono::milliseconds(999);

  EXPECT_TRUE(cache_.hasCachedObject(kTestTrackName, {0, 0}));
  EXPECT_TRUE(cache_.hasCachedObject(kTestTrackName, {0, 4}));
}

TEST_F(MoQCacheTest, TestNoMaxCacheDurationNoExpiration) {
  // No TTL set, advance clock far, objects still cached
  auto currentTime = MoQCache::SteadyClock::now();
  cache_.setClockForTesting([&currentTime]() { return currentTime; });

  populateCacheRange({0, 0}, {0, 5});

  // Advance clock very far - no TTL, so objects should stay
  currentTime += std::chrono::hours(24);

  EXPECT_TRUE(cache_.hasCachedObject(kTestTrackName, {0, 0}));
  EXPECT_TRUE(cache_.hasCachedObject(kTestTrackName, {0, 4}));
}

TEST_F(MoQCacheTest, TestMaxCacheDurationRefreshOnRecache) {
  // Cache at T=0, re-cache at T=800ms with same payload,
  // verify still cached at T=1200ms (past original TTL),
  // expired at T=1801ms
  auto currentTime = MoQCache::SteadyClock::now();
  cache_.setClockForTesting([&currentTime]() { return currentTime; });

  cache_.setMaxCacheDuration(kTestTrackName, std::chrono::milliseconds(1000));

  // Cache object at T=0
  populateCacheRange({0, 0}, {0, 1});
  EXPECT_TRUE(cache_.hasCachedObject(kTestTrackName, {0, 0}));

  // Re-cache at T=800ms
  currentTime += std::chrono::milliseconds(800);
  populateCacheRange({0, 0}, {0, 1});

  // At T=1200ms (past original TTL but within re-cache TTL)
  currentTime += std::chrono::milliseconds(400);
  EXPECT_TRUE(cache_.hasCachedObject(kTestTrackName, {0, 0}));

  // At T=1801ms (past re-cache TTL)
  currentTime += std::chrono::milliseconds(601);
  EXPECT_FALSE(cache_.hasCachedObject(kTestTrackName, {0, 0}));
}

CO_TEST_F(MoQCacheTest, TestMaxCacheDurationFetchMissOnExpired) {
  // Populate, expire, fetch triggers upstream fetch for expired range
  auto currentTime = MoQCache::SteadyClock::now();
  cache_.setClockForTesting([&currentTime]() { return currentTime; });

  populateCacheRange({0, 0}, {0, 10});
  cache_.setMaxCacheDuration(kTestTrackName, std::chrono::milliseconds(1000));

  // Advance past TTL
  currentTime += std::chrono::milliseconds(1001);

  // Fetch should trigger upstream since objects expired
  expectFetchObjects({0, 0}, {0, 10}, true);
  auto upstreamFuture =
      expectUpstreamFetch({0, 0}, {0, 10}, false, AbsoluteLocation{0, 10});
  auto fetchFut =
      co_withExecutor(
          co_await folly::coro::co_current_executor,
          cache_.fetch(getFetch({0, 0}, {0, 10}), consumer_, upstream_))
          .start()
          .via(co_await folly::coro::co_current_executor);

  // Wait for upstream fetch to be established
  co_await std::move(upstreamFuture);
  serveCacheRangeFromUpstream({0, 0}, {0, 10});
  auto res = co_await std::move(fetchFut);
  EXPECT_TRUE(res.hasValue());
}

TEST_F(MoQCacheTest, TestMaxCacheDurationMixedExpiration) {
  // Cache objects at different times, advance clock so some expire and
  // some don't
  auto currentTime = MoQCache::SteadyClock::now();
  cache_.setClockForTesting([&currentTime]() { return currentTime; });

  cache_.setMaxCacheDuration(kTestTrackName, std::chrono::milliseconds(1000));

  // Cache objects 0-4 at T=0
  populateCacheRange({0, 0}, {0, 5});

  // Cache objects 5-9 at T=600ms
  currentTime += std::chrono::milliseconds(600);
  populateCacheRange({0, 5}, {0, 10});

  // At T=1001ms: objects 0-4 expired (age=1001ms), objects 5-9 still valid
  // (age=401ms)
  currentTime += std::chrono::milliseconds(401);

  EXPECT_FALSE(cache_.hasCachedObject(kTestTrackName, {0, 0}));
  EXPECT_FALSE(cache_.hasCachedObject(kTestTrackName, {0, 4}));
  EXPECT_TRUE(cache_.hasCachedObject(kTestTrackName, {0, 5}));
  EXPECT_TRUE(cache_.hasCachedObject(kTestTrackName, {0, 9}));
}

TEST_F(MoQCacheTest, TestClearMaxCacheDuration) {
  // Set TTL, clear it, advance clock, verify objects not expired
  auto currentTime = MoQCache::SteadyClock::now();
  cache_.setClockForTesting([&currentTime]() { return currentTime; });

  populateCacheRange({0, 0}, {0, 5});
  cache_.setMaxCacheDuration(kTestTrackName, std::chrono::milliseconds(1000));

  // Clear the TTL
  cache_.clearMaxCacheDuration(kTestTrackName);

  // Advance clock past what was the TTL
  currentTime += std::chrono::milliseconds(2000);

  // Objects should still be cached since TTL was cleared
  EXPECT_TRUE(cache_.hasCachedObject(kTestTrackName, {0, 0}));
  EXPECT_TRUE(cache_.hasCachedObject(kTestTrackName, {0, 4}));
}

TEST_F(MoQCacheTest, TestDefaultMaxCacheDurationExpiration) {
  // Default TTL applies to tracks without a per-track duration set.
  auto currentTime = MoQCache::SteadyClock::now();
  cache_.setClockForTesting([&currentTime]() { return currentTime; });

  cache_.setDefaultMaxCacheDuration(std::chrono::milliseconds(1000));
  populateCacheRange({0, 0}, {0, 5});

  EXPECT_TRUE(cache_.hasCachedObject(kTestTrackName, {0, 0}));

  // Advance past the default TTL
  currentTime += std::chrono::milliseconds(1001);

  EXPECT_FALSE(cache_.hasCachedObject(kTestTrackName, {0, 0}));
}

TEST_F(MoQCacheTest, TestPerTrackDurationOverridesDefault) {
  // A per-track duration takes precedence over the default.
  // default=500ms, per-track=2000ms: objects should survive past 500ms.
  auto currentTime = MoQCache::SteadyClock::now();
  cache_.setClockForTesting([&currentTime]() { return currentTime; });

  cache_.setDefaultMaxCacheDuration(std::chrono::milliseconds(500));
  cache_.setMaxCacheDuration(kTestTrackName, std::chrono::milliseconds(2000));
  populateCacheRange({0, 0}, {0, 5});

  // Past the default TTL but within the per-track TTL
  currentTime += std::chrono::milliseconds(501);
  EXPECT_TRUE(cache_.hasCachedObject(kTestTrackName, {0, 0}));

  // Past the per-track TTL
  currentTime += std::chrono::milliseconds(1500);
  EXPECT_FALSE(cache_.hasCachedObject(kTestTrackName, {0, 0}));
}

// Regression test: SubgroupWriteback does not propagate cache errors to the
// inner SubgroupConsumer. When an upstream subgroup stream delivers an object
// that hits a cache error (e.g., payload mismatch with an already-cached
// object), SubgroupWriteback::beginObject returns the error but does NOT call
// consumer_->reset() on the inner SubgroupConsumer. This leaves the
// SubgroupForwarder with open downstream subgroups that are never cleaned up,
// preventing the forwarder from ever becoming empty and causing a subscription
// leak.
TEST_F(MoQCacheTest, SubgroupWritebackCacheErrorResetsInnerConsumer) {
  // Step 1: Populate the cache with an object at (group=0, objectID=0)
  // using a NiceMock consumer (the default trackConsumer_).
  auto writeback1 =
      cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);
  auto sgRes1 = writeback1->beginSubgroup(0, 0, 0);
  ASSERT_TRUE(sgRes1.hasValue());
  auto sg1 = std::move(sgRes1.value());
  // Cache a complete object with payload length 50
  auto objRes = sg1->object(0, makeBuf(50), noExtensions(), false);
  ASSERT_TRUE(objRes.hasValue());
  sg1->endOfSubgroup();
  writeback1.reset();

  // Step 2: Create a new SubscribeWriteback with a mock inner consumer.
  // The inner consumer represents the MoQSubscriptionForwarder in production.
  auto innerConsumer = std::make_shared<NiceMock<MockTrackConsumer>>();
  auto innerSg = std::make_shared<StrictMock<MockSubgroupConsumer>>();

  EXPECT_CALL(*innerConsumer, beginSubgroup(0, 0, _, _))
      .WillOnce(Return(std::static_pointer_cast<SubgroupConsumer>(innerSg)));

  auto writeback2 = cache_.getSubscribeWriteback(kTestTrackName, innerConsumer);
  auto sgRes2 = writeback2->beginSubgroup(0, 0, 0);
  ASSERT_TRUE(sgRes2.hasValue());
  auto sg2 = std::move(sgRes2.value());

  // Step 3: Try to write the same object with a DIFFERENT payload size.
  // The cache already has objectID=0 with payload length 50.
  // Writing it with length 100 triggers "Payload mismatch" error.
  //
  // BUG: SubgroupWriteback::object() returns the error without calling
  // consumer_->reset() on the inner SubgroupConsumer. The inner consumer
  // (SubgroupForwarder) is left with open downstream subgroups.
  //
  // FIX: SubgroupWriteback should call consumer_->reset() before returning
  // the cache error, so the inner SubgroupConsumer properly cleans up.
  EXPECT_CALL(*innerSg, reset(_)).Times(1);

  auto objRes2 = sg2->object(0, makeBuf(100), noExtensions(), false);
  EXPECT_TRUE(objRes2.hasError());
}

// Same test but for beginObject path (multi-part object delivery).
TEST_F(MoQCacheTest, SubgroupWritebackBeginObjectCacheErrorResetsInner) {
  // Record object 0 as non-existent, so beginObject for it is a cache error.
  // A short first chunk is not one: the object arrives over several reads.
  auto writeback1 =
      cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);
  auto sgRes1 = writeback1->beginSubgroup(0, 0, 0);
  ASSERT_TRUE(sgRes1.hasValue());
  auto sg1 = std::move(sgRes1.value());
  auto objRes = sg1->object(1, makeBuf(50), makeObjectGapExtensions(1), false);
  ASSERT_TRUE(objRes.hasValue());
  sg1->endOfSubgroup();
  writeback1.reset();

  // Create new writeback with mock inner consumer
  auto innerConsumer = std::make_shared<NiceMock<MockTrackConsumer>>();
  auto innerSg = std::make_shared<StrictMock<MockSubgroupConsumer>>();

  EXPECT_CALL(*innerConsumer, beginSubgroup(0, 0, _, _))
      .WillOnce(Return(std::static_pointer_cast<SubgroupConsumer>(innerSg)));

  auto writeback2 = cache_.getSubscribeWriteback(kTestTrackName, innerConsumer);
  auto sgRes2 = writeback2->beginSubgroup(0, 0, 0);
  ASSERT_TRUE(sgRes2.hasValue());
  auto sg2 = std::move(sgRes2.value());

  // beginObject into a known gap triggers "Object in known gap"
  EXPECT_CALL(*innerSg, reset(_)).Times(1);

  auto beginRes = sg2->beginObject(0, 100, makeBuf(100), Extensions());
  EXPECT_TRUE(beginRes.hasError());
}

CO_TEST_F(MoQCacheTest, TestFetchOkIncludesTrackExtensions) {
  // Set extensions on the track via setTrackState
  Extensions ext;
  ext.insertMutableExtension(Extension{kDeliveryTimeoutExtensionType, 5000});
  ext.insertMutableExtension(Extension{0xBEEF'0000, 42});
  cache_.setTrackState(kTestTrackName, std::nullopt, ext);

  // Populate cache so the fetch is a full cache hit
  populateCacheRange({0, 0}, {0, 10});
  expectFetchObjects({0, 0}, {0, 10}, false);

  auto res =
      co_await cache_.fetch(getFetch({0, 0}, {0, 10}), consumer_, upstream_);
  EXPECT_TRUE(res.hasValue());

  // Verify extensions are in the FetchOk
  auto& fetchExtensions = res.value()->fetchOk().extensions;
  EXPECT_EQ(
      fetchExtensions.getIntExtension(kDeliveryTimeoutExtensionType), 5000);
  EXPECT_EQ(fetchExtensions.getIntExtension(0xBEEF'0000), 42);
}

CO_TEST_F(MoQCacheTest, TestUpstreamFetchSavesExtensionsToTrack) {
  // Upstream fetch with extensions — extensions should be saved to the track
  // and appear on subsequent cache-served FetchOk
  Extensions upstreamExt;
  upstreamExt.insertMutableExtension(
      Extension{kDeliveryTimeoutExtensionType, 3000});
  upstreamExt.insertMutableExtension(Extension{0xCAFE'0000, 99});

  // Set up upstream fetch that returns FetchOk with extensions and serves data
  expectUpstreamFetch(
      {0, 0}, {0, 10}, /*endOfTrack=*/0, AbsoluteLocation{1, 0});
  // Override the handle's FetchOk extensions
  auto res =
      co_await cache_.fetch(getFetch({0, 0}, {0, 10}), consumer_, upstream_);
  EXPECT_TRUE(res.hasValue());

  // Set extensions on the track (simulates what MoQRelay does after
  // SubscribeOk)
  cache_.setTrackState(kTestTrackName, std::nullopt, upstreamExt);

  // Serve data from upstream so the cache is populated
  expectFetchObjects({0, 0}, {0, 10}, true);
  serveCacheRangeFromUpstream({0, 0}, {0, 10});

  // Now do another fetch that hits cache — should include saved extensions
  auto consumer2 = std::make_shared<StrictMock<moxygen::MockFetchConsumer>>();
  expectFetchObjects({0, 0}, {0, 10}, false, 10, 1, 1, false, consumer2);

  auto res2 =
      co_await cache_.fetch(getFetch({0, 0}, {0, 10}), consumer2, upstream_);
  EXPECT_TRUE(res2.hasValue());

  auto& fetchExtensions = res2.value()->fetchOk().extensions;
  EXPECT_EQ(
      fetchExtensions.getIntExtension(kDeliveryTimeoutExtensionType), 3000);
  EXPECT_EQ(fetchExtensions.getIntExtension(0xCAFE'0000), 99);
}

// ============================================================================
// Byte Limit Tests
// ============================================================================

CO_TEST_F(MoQCacheTest, TestByteLimitEvictsLRUGroup) {
  // 3 groups, 1 object each, 100 bytes each = 300 bytes total
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);
  writeback->datagram(ObjectHeader(0, 0, 0, 0, 100), makeBuf(100));
  writeback->datagram(ObjectHeader(1, 0, 0, 0, 100), makeBuf(100));
  writeback->datagram(ObjectHeader(2, 0, 0, 0, 100), makeBuf(100));
  writeback.reset(); // make track evictable

  EXPECT_TRUE(cache_.hasCachedObject(kTestTrackName, {0, 0}));
  EXPECT_TRUE(cache_.hasCachedObject(kTestTrackName, {1, 0}));
  EXPECT_TRUE(cache_.hasCachedObject(kTestTrackName, {2, 0}));

  // Limit to 250 bytes: oldest group (0) evicted, groups 1 & 2 remain (200b)
  cache_.setMaxCachedBytes(250);

  EXPECT_FALSE(cache_.hasCachedObject(kTestTrackName, {0, 0}));
  EXPECT_TRUE(cache_.hasCachedObject(kTestTrackName, {1, 0}));
  EXPECT_TRUE(cache_.hasCachedObject(kTestTrackName, {2, 0}));
  // Track still exists — only one group was evicted, not the whole track
  EXPECT_TRUE(cache_.hasTrack(kTestTrackName));
  co_return;
}

CO_TEST_F(MoQCacheTest, TestByteLimitNoEvictLiveTrack) {
  // Live track (active subscribe) must not be evicted even when over limit
  FullTrackName track1{TrackNamespace{{"ns"}}, "track1"};
  FullTrackName track2{TrackNamespace{{"ns"}}, "track2"};

  auto sub1 = cache_.getSubscribeWriteback(track1, trackConsumer_);
  sub1->datagram(ObjectHeader(0, 0, 0, 0, 100), makeBuf(100));
  // sub1 stays alive — track1 is live and non-evictable

  auto sub2 = cache_.getSubscribeWriteback(track2, trackConsumer_);
  sub2->datagram(ObjectHeader(0, 0, 0, 0, 100), makeBuf(100));
  sub2.reset(); // track2 is evictable

  // Both tracks have 100 bytes each = 200 bytes total
  // Limit to 150: track2 should be evicted, track1 (live) must survive
  cache_.setMaxCachedBytes(150);

  EXPECT_TRUE(cache_.hasTrack(track1));
  EXPECT_FALSE(cache_.hasTrack(track2));
  co_return;
}

CO_TEST_F(MoQCacheTest, TestSetMaxCachedBytesTriggersEviction) {
  // Populate 3 groups, then retroactively apply a byte limit
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);
  writeback->datagram(ObjectHeader(0, 0, 0, 0, 100), makeBuf(100));
  writeback->datagram(ObjectHeader(1, 0, 0, 0, 100), makeBuf(100));
  writeback->datagram(ObjectHeader(2, 0, 0, 0, 100), makeBuf(100));
  writeback.reset();

  EXPECT_TRUE(cache_.hasCachedObject(kTestTrackName, {0, 0}));
  EXPECT_TRUE(cache_.hasCachedObject(kTestTrackName, {1, 0}));
  EXPECT_TRUE(cache_.hasCachedObject(kTestTrackName, {2, 0}));

  // Limit to 150: evicts groups 0 and 1 (oldest), leaving group 2 (100 bytes)
  cache_.setMaxCachedBytes(150);

  EXPECT_FALSE(cache_.hasCachedObject(kTestTrackName, {0, 0}));
  EXPECT_FALSE(cache_.hasCachedObject(kTestTrackName, {1, 0}));
  EXPECT_TRUE(cache_.hasCachedObject(kTestTrackName, {2, 0}));
  co_return;
}

CO_TEST_F(MoQCacheTest, TestBytesTrackedAcrossStreamingObject) {
  // Verify byte tracking accumulates correctly via objectPayload() chunks.
  // Write a 200-byte object in two 100-byte chunks, then apply a byte limit.
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);

  {
    // Block scope: subConsumer destructor adds group 0 back to groupLRU_
    auto sub = writeback->beginSubgroup(0, 0, 0);
    EXPECT_TRUE(sub.hasValue());
    auto subConsumer = sub.value();
    EXPECT_TRUE(subConsumer->beginObject(0, 200, makeBuf(100), {}).hasValue());
    EXPECT_TRUE(subConsumer->objectPayload(makeBuf(100), true).hasValue());
    // Group 0 now has 200 bytes tracked
  } // subConsumer destroyed → group 0 re-added to groupLRU_

  writeback.reset(); // make track evictable → added to trackLRU_

  EXPECT_TRUE(cache_.hasCachedObject(kTestTrackName, {0, 0}));

  // Limit to 150 bytes — group 0 (200 bytes) must be evicted
  cache_.setMaxCachedBytes(150);

  EXPECT_FALSE(cache_.hasCachedObject(kTestTrackName, {0, 0}));
  co_return;
}

CO_TEST_F(MoQCacheTest, TestMinEvictionBytesLowWatermark) {
  // 5 groups × 100 bytes = 500 bytes total.
  // Limit = 450, minEvictionBytes = 150 → target = 450-150 = 300.
  //
  // Without minEvictionBytes: evict until ≤450 → evict group 0 (→400). Stop.
  //   Groups 1–4 survive.
  // With minEvictionBytes=150:  evict until ≤300 → evict group 0 (→400>300),
  //   evict group 1 (→300≤300). Stop. Groups 2–4 survive.
  cache_.setMinEvictionBytes(150);

  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);
  writeback->datagram(ObjectHeader(0, 0, 0, 0, 100), makeBuf(100));
  writeback->datagram(ObjectHeader(1, 0, 0, 0, 100), makeBuf(100));
  writeback->datagram(ObjectHeader(2, 0, 0, 0, 100), makeBuf(100));
  writeback->datagram(ObjectHeader(3, 0, 0, 0, 100), makeBuf(100));
  writeback->datagram(ObjectHeader(4, 0, 0, 0, 100), makeBuf(100));
  writeback.reset();

  cache_.setMaxCachedBytes(450);

  // Two oldest groups evicted (not just one) because of the low watermark
  EXPECT_FALSE(cache_.hasCachedObject(kTestTrackName, {0, 0}));
  EXPECT_FALSE(cache_.hasCachedObject(kTestTrackName, {1, 0}));
  EXPECT_TRUE(cache_.hasCachedObject(kTestTrackName, {2, 0}));
  EXPECT_TRUE(cache_.hasCachedObject(kTestTrackName, {3, 0}));
  EXPECT_TRUE(cache_.hasCachedObject(kTestTrackName, {4, 0}));
  co_return;
}

// Regression test: two SubscribeWritebacks for the same track (simulating an
// upstream reconnect). When the old writeback is destroyed, the track must
// remain non-evictable because the new writeback is still active.
// Previously isLive was a bool (not a refcount), so the old destructor
// incorrectly made the track evictable, leading to use-after-free.
TEST_F(MoQCacheTest, OldWritebackDestructorCausesUseAfterFree) {
  // Use a small track limit so eviction is triggered easily
  cache_.setMaxCachedTracks(1);

  // Create the first SubscribeWriteback for kTestTrackName.
  // This increments liveWritebackCount and removes the track from LRU.
  auto writeback1 =
      cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);

  // Write some data through writeback1 so the track is populated
  writeback1->datagram(ObjectHeader(0, 0, 0, 0, 100), makeBuf(100));

  // Simulate upstream reconnect: create a second SubscribeWriteback for the
  // same track, while the old one is still alive. This is what happens when
  // the relay re-subscribes to a track on a new upstream session while the old
  // session's TrackPublisherImpl still holds the old writeback.
  auto writeback2 =
      cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);

  // Destroy the old writeback (simulates old session cleanup).
  // This decrements liveWritebackCount to 1; track stays non-evictable.
  writeback1.reset();

  // Creating a writeback for a different track would have evicted our track
  // when isLive was a bool. With a refcount, the track stays pinned.
  FullTrackName otherTrack{TrackNamespace{{"other"}}, "track"};
  auto writeback3 = cache_.getSubscribeWriteback(otherTrack, trackConsumer_);

  // The original track must still be in the cache (not evicted)
  EXPECT_TRUE(cache_.hasTrack(kTestTrackName));
  // Both tracks coexist (temporarily exceeding maxCachedTracks)
  EXPECT_EQ(cache_.size(), 2);

  // writeback2 still holds a valid CacheTrack& reference because
  // liveWritebackCount > 0 prevented eviction.
  auto res = writeback2->datagram(ObjectHeader(1, 0, 0, 0, 100), makeBuf(100));
  EXPECT_TRUE(res.hasValue());

  // Data written through both writebacks is cached
  EXPECT_TRUE(cache_.hasCachedObject(kTestTrackName, {0, 0}));
  EXPECT_TRUE(cache_.hasCachedObject(kTestTrackName, {1, 0}));

  // After releasing writeback2, the track becomes evictable
  writeback2.reset();
  // Now creating another track for the other name should evict kTestTrackName
  FullTrackName thirdTrack{TrackNamespace{{"third"}}, "track"};
  auto writeback4 = cache_.getSubscribeWriteback(thirdTrack, trackConsumer_);
  EXPECT_FALSE(cache_.hasTrack(kTestTrackName));
}

// Test: expired objects erased by getCachedObjectMaybe must update byte
// accounting. Without the fix, totalCachedBytes_ is inflated by the leaked
// bytes, causing premature eviction of unrelated tracks with real data.
TEST_F(MoQCacheTest, ExpiredObjectByteAccounting) {
  // Create track B FIRST so it's oldest in LRU (evicted first)
  FullTrackName trackB{TrackNamespace{{"b"}}, "t"};
  auto writebackB = cache_.getSubscribeWriteback(trackB, trackConsumer_);
  writebackB->datagram(ObjectHeader(0, 0, 0, 0, 100), makeBuf(100));
  writebackB.reset(); // enters LRU first → oldest

  // Create track A SECOND (newer in LRU)
  FullTrackName trackA{TrackNamespace{{"a"}}, "t"};
  auto writebackA = cache_.getSubscribeWriteback(trackA, trackConsumer_);
  writebackA->datagram(ObjectHeader(0, 0, 0, 0, 100), makeBuf(100));
  writebackA.reset(); // enters LRU second → newer

  // Both tracks cached, total = 200 bytes
  EXPECT_TRUE(cache_.hasTrack(trackA));
  EXPECT_TRUE(cache_.hasTrack(trackB));

  // Set per-track cache duration on track A only, and advance clock past expiry
  auto testClock = MoQCache::SteadyClock::now();
  cache_.setClockForTesting([&testClock]() { return testClock; });
  cache_.setMaxCacheDuration(trackA, std::chrono::milliseconds(1));
  testClock += std::chrono::milliseconds(100);

  // Trigger expiry erasure on track A's object — leaks 100 bytes in
  // accounting (totalCachedBytes_ stays 200, should drop to 100)
  EXPECT_FALSE(cache_.hasCachedObject(trackA, {0, 0}));

  // Track B's object should still be valid (no per-track duration set)
  EXPECT_TRUE(cache_.hasCachedObject(trackB, {0, 0}));

  // Set byte limit to 150 — real data is only track B's 100 bytes, which
  // fits. But with leaked accounting (totalCachedBytes_=200), the cache
  // thinks it's over the limit and evicts the oldest LRU track (track B)
  // — destroying real data.
  cache_.setMaxCachedBytes(150);

  // Track B has real data (100 bytes) and should NOT be evicted.
  // Without the fix, track B is evicted because totalCachedBytes_ (200)
  // exceeds the 150 byte limit.
  EXPECT_TRUE(cache_.hasTrack(trackB));
  EXPECT_TRUE(cache_.hasCachedObject(trackB, {0, 0}));
}

// Test: re-caching an incomplete object with a larger complete payload must
// update totalBytes. Without the fix, totalCachedBytes_ stays at the initial
// (smaller) size, causing the cache to undercount memory usage.
TEST_F(MoQCacheTest, RecacheIncompleteObjectByteAccounting) {
  // Create track B FIRST so it's oldest in LRU (evicted first)
  FullTrackName trackB{TrackNamespace{{"b"}}, "t"};
  auto writebackB = cache_.getSubscribeWriteback(trackB, trackConsumer_);
  writebackB->datagram(ObjectHeader(0, 0, 0, 0, 100), makeBuf(100));
  writebackB.reset(); // enters LRU first → oldest

  // Create track A SECOND (newer in LRU)
  // Step 1: Cache an incomplete object with 50-byte initial payload
  auto writeback1 =
      cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);
  auto subRes = writeback1->beginSubgroup(0, 0, kDefaultPriority);
  ASSERT_TRUE(subRes.hasValue());
  auto subConsumer = std::move(subRes.value());
  auto boRes = subConsumer->beginObject(0, 200, makeBuf(50), noExtensions());
  EXPECT_TRUE(boRes.hasValue());
  // Release subgroup and writeback without completing the object
  subConsumer.reset();
  writeback1.reset();

  // Step 2: Re-cache the same object as complete with 200-byte payload via a
  // new writeback. This triggers the overwrite path in cacheObject where
  // payloadSize changes from 50 to 200 but totalBytes is not updated.
  auto writeback2 =
      cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);
  auto osRes =
      writeback2->objectStream(ObjectHeader(0, 0, 0, 0, 200), makeBuf(200));
  EXPECT_TRUE(osRes.hasValue());
  writeback2.reset(); // enters LRU second → newer

  // Without fix: totalCachedBytes_ = 50 (track A, stale) + 100 (track B) = 150
  // With fix:    totalCachedBytes_ = 200 (track A, correct) + 100 (track B) =
  // 300 Set byte limit to 250 — only correct accounting triggers eviction.
  cache_.setMaxCachedBytes(250);

  // With correct accounting (300 > 250), oldest LRU track (track B) is evicted.
  // Without fix (150 < 250), no eviction occurs — both tracks survive.
  EXPECT_FALSE(cache_.hasTrack(trackB));
  EXPECT_TRUE(cache_.hasTrack(kTestTrackName));
}

// Test: clear() with an active SubscribeWriteback must not crash when the
// writeback is later destroyed. Without the fix, SubscribeWriteback holds a
// bare CacheTrack& which becomes dangling after clear() destroys the map entry.
TEST_F(MoQCacheTest, ClearWithActiveSubscribeWriteback) {
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);
  // Cache an object so the track has data
  writeback->datagram(ObjectHeader(0, 0, 0, 0, 100), makeBuf(100));

  // clear() destroys the CacheTrack shared_ptr in the map.
  // Without the fix, writeback holds a dangling CacheTrack&.
  cache_.clear();

  // Releasing the writeback triggers ~SubscribeWriteback which accesses
  // track_.liveWritebackCount — crash without fix.
  writeback.reset();
}

// Test: clear() with an active SubgroupWriteback must not crash.
TEST_F(MoQCacheTest, ClearWithActiveSubgroupWriteback) {
  auto writeback = cache_.getSubscribeWriteback(kTestTrackName, trackConsumer_);
  auto subRes = writeback->beginSubgroup(0, 0, kDefaultPriority);
  ASSERT_TRUE(subRes.hasValue());
  auto subConsumer = std::move(subRes.value());

  cache_.clear();

  // Releasing SubgroupWriteback triggers ~SubgroupWriteback which accesses
  // cacheGroup_ and cacheTrack_ — crash without fix.
  subConsumer.reset();
  writeback.reset();
}

// Test: FetchWriteback methods must check evicted flag. If clear() is called
// while a FetchWriteback is active, continuing to send objects should NOT
// write to cache structures or inflate totalCachedBytes_.
CO_TEST_F(MoQCacheTest, FetchWritebackSkipsCacheAfterEviction) {
  // Start a fetch that triggers an upstream fetch (cache miss).
  // The upstream fetch callback stores the FetchWriteback in
  // upstreamFetchConsumer_ but does NOT immediately send data.
  expectUpstreamFetch({0, 0}, {0, 10}, false, AbsoluteLocation{0, 10});
  // Set up expectations for the downstream consumer — it should still receive
  // the forwarded objects even though caching is skipped.
  EXPECT_CALL(*consumer_, object(0, 0, 0, _, _, _, _))
      .WillOnce(Return(folly::unit));
  EXPECT_CALL(*consumer_, object(0, 0, 1, _, _, _, _))
      .WillOnce(Return(folly::unit));
  EXPECT_CALL(*consumer_, endOfFetch()).WillOnce(Return(folly::unit));

  auto res =
      co_await cache_.fetch(getFetch({0, 0}, {0, 10}), consumer_, upstream_);
  EXPECT_TRUE(res.hasValue());

  // Evict everything — the FetchWriteback still holds a shared_ptr to the
  // CacheTrack so the track object stays alive with evicted=true.
  cache_.clear();

  // Send objects through the upstream fetch consumer (the FetchWriteback).
  // Without the fix, cacheImpl/objectPayload write to the evicted track and
  // inflate totalCachedBytes_ above 0.
  upstreamFetchConsumer_->object(0, 0, 0, makeBuf(100));
  upstreamFetchConsumer_->object(0, 0, 1, makeBuf(100));
  upstreamFetchConsumer_->endOfFetch();

  // Populate a new track with real data.
  FullTrackName track2{TrackNamespace{{"ns"}}, "track2"};
  auto writeback = cache_.getSubscribeWriteback(track2, trackConsumer_);
  writeback->datagram(ObjectHeader(0, 0, 0, 0, 100), makeBuf(100));
  writeback.reset();

  // Set a byte limit that comfortably fits track2's 100 bytes.
  // Without the fix, totalCachedBytes_ is inflated by the 200 orphaned bytes,
  // so the cache thinks it has 300 bytes and evicts track2.
  cache_.setMaxCachedBytes(200);
  EXPECT_TRUE(cache_.hasTrack(track2));
}

// Test: FetchWriteback::objectPayload must check evicted flag. If clear() is
// called between beginObject and objectPayload, the payload must not be
// written to cache structures.
CO_TEST_F(MoQCacheTest, FetchWritebackObjectPayloadSkipsCacheAfterEviction) {
  // Start a fetch that triggers an upstream fetch.
  expectUpstreamFetch({0, 0}, {0, 1}, false, AbsoluteLocation{0, 1});
  EXPECT_CALL(*consumer_, beginObject(0, 0, 0, 300, _, _))
      .WillOnce(Return(folly::unit));
  EXPECT_CALL(*consumer_, objectPayload(_, false))
      .Times(2)
      .WillRepeatedly(Return(ObjectPublishStatus::DONE));
  EXPECT_CALL(*consumer_, endOfFetch()).WillOnce(Return(folly::unit));

  auto res =
      co_await cache_.fetch(getFetch({0, 0}, {0, 1}), consumer_, upstream_);
  EXPECT_TRUE(res.hasValue());

  // Begin a multi-payload object before eviction — only send a small initial
  // payload so the bulk arrives after clear().
  upstreamFetchConsumer_->beginObject(0, 0, 0, 300, makeBuf(50));

  // Evict everything while the multi-payload object is in flight.
  cache_.clear();

  // Send two large payloads after eviction — without the fix, each call to
  // objectPayload writes to evicted cache structures and inflates
  // totalCachedBytes_ (adding 250 orphaned bytes).
  upstreamFetchConsumer_->objectPayload(makeBuf(100), false);
  upstreamFetchConsumer_->objectPayload(makeBuf(150), false);
  upstreamFetchConsumer_->endOfFetch();

  // Populate a new track with real data (100 bytes).
  FullTrackName track2{TrackNamespace{{"ns"}}, "track2"};
  auto writeback = cache_.getSubscribeWriteback(track2, trackConsumer_);
  writeback->datagram(ObjectHeader(0, 0, 0, 0, 100), makeBuf(100));
  writeback.reset();

  // Byte limit of 200 comfortably fits track2's 100 bytes.
  // Without the fix, totalCachedBytes_ = 250 (orphaned) + 100 (track2) = 350,
  // which exceeds 200 and wrongly evicts track2.
  cache_.setMaxCachedBytes(200);
  EXPECT_TRUE(cache_.hasTrack(track2));
}

// Test: a refused beginObject leaves nothing for the payload that follows to
// attach to. An evicted track forwards straight downstream instead of caching,
// so it needs the same guard as the caching path.
CO_TEST_F(MoQCacheTest, FetchWritebackObjectPayloadAfterRefusedBeginObject) {
  expectUpstreamFetch({0, 0}, {0, 1}, false, AbsoluteLocation{0, 1});

  auto res =
      co_await cache_.fetch(getFetch({0, 0}, {0, 1}), consumer_, upstream_);
  EXPECT_TRUE(res.hasValue());

  cache_.clear();

  // Only {0, 0} was asked for, so object 5 overruns the range.  consumer_ is a
  // StrictMock with no beginObject or objectPayload expectation, so this also
  // asserts neither call reaches the downstream consumer.
  auto begin = upstreamFetchConsumer_->beginObject(0, 0, 5, 300, makeBuf(50));
  EXPECT_TRUE(begin.hasError());
  if (begin.hasError()) {
    EXPECT_EQ(begin.error().code, MoQPublishError::MALFORMED_TRACK);
  }

  auto payload = upstreamFetchConsumer_->objectPayload(makeBuf(100), false);
  EXPECT_TRUE(payload.hasError());
  if (payload.hasError()) {
    EXPECT_EQ(payload.error().code, MoQPublishError::MALFORMED_TRACK);
  }
}
} // namespace moxygen::test
