/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <folly/portability/GMock.h>
#include <moxygen/MoQCodec.h>
#include <moxygen/MoQConsumers.h>
#include <moxygen/Publisher.h>
#include <moxygen/Subscriber.h>
#include <moxygen/stats/MoQStats.h>

#include "moxygen/stats/MoQProxyStats.h"

namespace moxygen {

class MockMoQCodecCallback : public MoQControlCodec::ControlCallback,
                             public MoQObjectStreamCodec::ObjectCallback {
 public:
  ~MockMoQCodecCallback() override = default;

  MOCK_METHOD(void, onFrame, (FrameType /*frameType*/));
  MOCK_METHOD(void, onClientSetup, (Setup clientSetup));
  MOCK_METHOD(void, onServerSetup, (Setup serverSetup));
  MOCK_METHOD(void, onSubscribe, (SubscribeRequest subscribeRequest));
  MOCK_METHOD(void, onRequestUpdate, (RequestUpdate requestUpdate));
  MOCK_METHOD(void, onSubscribeOk, (SubscribeOk subscribeOk));
  MOCK_METHOD(void, onRequestOk, (RequestOk reqOk, FrameType frameType));
  MOCK_METHOD(void, onRequestError, (RequestError error, FrameType frameType));
  MOCK_METHOD(void, onPublishDone, (PublishDone publishDone));
  MOCK_METHOD(void, onUnsubscribe, (Unsubscribe unsubscribe));
  MOCK_METHOD(void, onPublish, (PublishRequest publish));
  MOCK_METHOD(void, onPublishOk, (PublishOk publishOk));
  MOCK_METHOD(void, onMaxRequestID, (MaxRequestID maxSubId));
  MOCK_METHOD(void, onRequestsBlocked, (RequestsBlocked subscribesBlocked));
  MOCK_METHOD(void, onFetch, (Fetch fetch));
  MOCK_METHOD(void, onFetchCancel, (FetchCancel fetchCancel));
  MOCK_METHOD(void, onFetchOk, (FetchOk fetchOk));
  MOCK_METHOD(void, onPublishNamespace, (PublishNamespace publishNamespace));
  MOCK_METHOD(
      void,
      onPublishNamespaceDone,
      (PublishNamespaceDone publishNamespaceDone));
  MOCK_METHOD(
      void,
      onPublishNamespaceCancel,
      (PublishNamespaceCancel publishNamespaceCancel));
  MOCK_METHOD(
      void,
      onSubscribeNamespace,
      (SubscribeNamespace subscribeNamespace));

  // Draft 18+
  MOCK_METHOD(void, onSubscribeTracks, (SubscribeTracks subscribeTracks));

  MOCK_METHOD(
      void,
      onUnsubscribeNamespace,
      (UnsubscribeNamespace unsubscribeNamespace));
  MOCK_METHOD(void, onTrackStatus, (TrackStatus trackStatus));
  MOCK_METHOD(void, onTrackStatusOk, (TrackStatusOk trackStatusOk));
  MOCK_METHOD(void, onNamespace, (Namespace ns));
  MOCK_METHOD(void, onNamespaceDone, (NamespaceDone nsDone));
  MOCK_METHOD(void, onTrackStatusError, (TrackStatusError trackStatusError));
  MOCK_METHOD(void, onGoaway, (Goaway goaway));
  MOCK_METHOD(
      void,
      onRequestStreamGoaway,
      (RequestID requestID, Goaway goaway));
  MOCK_METHOD(void, onConnectionError, (ErrorCode error));

  MOCK_METHOD(MoQCodec::ParseResult, onFetchHeader, (RequestID));
  MOCK_METHOD(
      MoQCodec::ParseResult,
      onSubgroup,
      (TrackAlias,
       uint64_t,
       uint64_t,
       std::optional<uint8_t>,
       const SubgroupOptions&));
  // Expectations on onObjectBegin omit the priority, which is recorded in
  // objectPriorities.
  MoQCodec::ParseResult onObjectBegin(
      uint64_t group,
      uint64_t subgroup,
      uint64_t objectID,
      std::optional<uint8_t> priority,
      Extensions extensions,
      uint64_t length,
      Payload initialPayload,
      bool objectComplete,
      bool subgroupComplete,
      bool forwardingPreferenceIsDatagram) override {
    objectPriorities.push_back(priority);
    return onObjectBegin(
        group,
        subgroup,
        objectID,
        std::move(extensions),
        length,
        std::move(initialPayload),
        objectComplete,
        subgroupComplete,
        forwardingPreferenceIsDatagram);
  }
  MOCK_METHOD(
      MoQCodec::ParseResult,
      onObjectBegin,
      (uint64_t,
       uint64_t,
       uint64_t,
       Extensions,
       uint64_t,
       Payload,
       bool,
       bool,
       bool));
  std::vector<std::optional<uint8_t>> objectPriorities;
  MOCK_METHOD(
      MoQCodec::ParseResult,
      onObjectStatus,
      (uint64_t, uint64_t, uint64_t, std::optional<uint8_t>, ObjectStatus));
  MOCK_METHOD(MoQCodec::ParseResult, onObjectPayload, (Payload, bool));
  MOCK_METHOD(MoQCodec::ParseResult, onEndOfRange, (uint64_t, uint64_t, bool));
  MOCK_METHOD(void, onEndOfStream, ());
};

class MockTrackConsumer : public TrackConsumer {
 public:
  MOCK_METHOD(
      (folly::Expected<folly::Unit, MoQPublishError>),
      setTrackAlias,
      (TrackAlias alias),
      (override));

  MOCK_METHOD(
      (folly::Expected<std::shared_ptr<SubgroupConsumer>, MoQPublishError>),
      beginSubgroup,
      (uint64_t groupID,
       uint64_t subgroupID,
       Priority priority,
       TrackConsumer::BeginSubgroupOptions options),
      (override));

  MOCK_METHOD(
      (folly::Expected<std::shared_ptr<FetchConsumer>, MoQPublishError>),
      beginFill,
      (RequestID requestID),
      (override));

  MOCK_METHOD(
      (folly::Expected<folly::SemiFuture<folly::Unit>, MoQPublishError>),
      awaitStreamCredit,
      (),
      (override));

  MOCK_METHOD(
      (folly::Expected<folly::Unit, MoQPublishError>),
      objectStream,
      (const ObjectHeader& header, Payload payload, bool lastInGroup),
      (override));

  MOCK_METHOD(
      (folly::Expected<folly::Unit, MoQPublishError>),
      datagram,
      (const ObjectHeader& header, Payload payload, bool lastInGroup),
      (override));

  MOCK_METHOD(
      (folly::Expected<folly::Unit, MoQPublishError>),
      publishDone,
      (PublishDone),
      (override));

  MOCK_METHOD(void, goaway, (Goaway), (override));
};

class MockFetchConsumer : public FetchConsumer {
 public:
  // Expectations on object and beginObject omit the priority, which is
  // recorded in priorities.
  folly::Expected<folly::Unit, MoQPublishError> object(
      uint64_t groupID,
      uint64_t subgroupID,
      uint64_t objectID,
      Payload payload,
      Extensions extensions,
      bool finFetch,
      bool forwardingPreferenceIsDatagram,
      std::optional<uint8_t> priority) override {
    priorities.push_back(priority);
    return object(
        groupID,
        subgroupID,
        objectID,
        std::move(payload),
        std::move(extensions),
        finFetch,
        forwardingPreferenceIsDatagram);
  }
  MOCK_METHOD(
      (folly::Expected<folly::Unit, MoQPublishError>),
      object,
      (uint64_t, uint64_t, uint64_t, Payload, Extensions, bool, bool));

  MOCK_METHOD(void, checkpoint, (), (override));

  folly::Expected<folly::Unit, MoQPublishError> beginObject(
      uint64_t groupID,
      uint64_t subgroupID,
      uint64_t objectID,
      uint64_t length,
      Payload initialPayload,
      Extensions extensions,
      std::optional<uint8_t> priority) override {
    priorities.push_back(priority);
    return beginObject(
        groupID,
        subgroupID,
        objectID,
        length,
        std::move(initialPayload),
        std::move(extensions));
  }
  MOCK_METHOD(
      (folly::Expected<folly::Unit, MoQPublishError>),
      beginObject,
      (uint64_t, uint64_t, uint64_t, uint64_t, Payload, Extensions));

  std::vector<std::optional<uint8_t>> priorities;

  MOCK_METHOD(
      (folly::Expected<ObjectPublishStatus, MoQPublishError>),
      objectPayload,
      (Payload, bool),
      (override));

  MOCK_METHOD(
      (folly::Expected<folly::Unit, MoQPublishError>),
      endOfGroup,
      (uint64_t, uint64_t, uint64_t, bool),
      (override));

  MOCK_METHOD(
      (folly::Expected<folly::Unit, MoQPublishError>),
      endOfTrackAndGroup,
      (uint64_t, uint64_t, uint64_t),
      (override));

  MOCK_METHOD(
      (folly::Expected<folly::Unit, MoQPublishError>),
      endOfFetch,
      (),
      (override));

  MOCK_METHOD(void, reset, (ResetStreamErrorCode), (override));

  MOCK_METHOD(void, goaway, (Goaway), (override));

  MOCK_METHOD(
      (folly::Expected<folly::SemiFuture<uint64_t>, MoQPublishError>),
      awaitReadyToConsume,
      (),
      (override));

  MOCK_METHOD(
      (folly::Expected<folly::Unit, MoQPublishError>),
      endOfUnknownRange,
      (uint64_t, uint64_t, bool),
      (override));
};

class MockSubgroupConsumer : public SubgroupConsumer {
 public:
  MOCK_METHOD(
      (folly::Expected<folly::Unit, MoQPublishError>),
      object,
      (uint64_t, Payload, Extensions, bool),
      (override));
  MOCK_METHOD(void, checkpoint, (), (override));
  MOCK_METHOD(
      (folly::Expected<folly::Unit, MoQPublishError>),
      beginObject,
      (uint64_t, uint64_t, Payload, Extensions),
      (override));
  MOCK_METHOD(
      (folly::Expected<ObjectPublishStatus, MoQPublishError>),
      objectPayload,
      (Payload, bool),
      (override));
  MOCK_METHOD(
      (folly::Expected<folly::Unit, MoQPublishError>),
      endOfGroup,
      (uint64_t),
      (override));
  MOCK_METHOD(
      (folly::Expected<folly::Unit, MoQPublishError>),
      endOfTrackAndGroup,
      (uint64_t),
      (override));
  MOCK_METHOD(
      (folly::Expected<folly::Unit, MoQPublishError>),
      endOfSubgroup,
      (),
      (override));
  MOCK_METHOD(void, reset, (ResetStreamErrorCode), (override));
  MOCK_METHOD(
      (folly::Expected<folly::SemiFuture<uint64_t>, MoQPublishError>),
      awaitReadyToConsume,
      (),
      (override));
};

class MockDeliveryCallback : public DeliveryCallback {
 public:
  MOCK_METHOD(
      void,
      onDelivered,
      (const std::optional<TrackAlias>&,
       uint64_t groupId,
       uint64_t subgroupId,
       uint64_t objectId),
      (override));

  MOCK_METHOD(
      void,
      onDeliveryCancelled,
      (const std::optional<TrackAlias>&,
       uint64_t groupId,
       uint64_t subgroupId,
       uint64_t objectId),
      (override));
};

class MockSubscriptionHandle : public SubscriptionHandle {
 public:
  explicit MockSubscriptionHandle(SubscribeOk ok)
      : SubscriptionHandle(std::move(ok)) {}

  MOCK_METHOD(void, unsubscribe, (ResetStreamErrorCode), (override));

  // For async methods like requestUpdate, we can't use MOCK_METHOD directly
  // Instead, provide a delegating implementation
  folly::coro::movable_task<folly::Expected<RequestOk, RequestError>>
  requestUpdate(RequestUpdate update) override {
    requestUpdateCalled(update);
    co_return requestUpdateResult();
  }

  // Mock these instead
  MOCK_METHOD(void, requestUpdateCalled, (RequestUpdate));
  MOCK_METHOD(
      (folly::Expected<RequestOk, RequestError>),
      requestUpdateResult,
      ());
};

class MockFetchHandle : public Publisher::FetchHandle {
 public:
  explicit MockFetchHandle(FetchOk ok)
      : Publisher::FetchHandle(std::move(ok)) {}

  MOCK_METHOD(void, fetchCancel, (ResetStreamErrorCode), (override));

  folly::coro::movable_task<folly::Expected<RequestOk, RequestError>>
  requestUpdate(RequestUpdate update) override {
    requestUpdateCalled(update);
    co_return requestUpdateResult();
  }
  MOCK_METHOD(void, requestUpdateCalled, (RequestUpdate));
  MOCK_METHOD(
      (folly::Expected<RequestOk, RequestError>),
      requestUpdateResult,
      ());
};

class MockSubscribeNamespaceHandle
    : public Publisher::SubscribeNamespaceHandle {
 public:
  MockSubscribeNamespaceHandle() = default;
  explicit MockSubscribeNamespaceHandle(SubscribeNamespaceOk ok)
      : Publisher::SubscribeNamespaceHandle(std::move(ok)) {}

  MOCK_METHOD(void, unsubscribeNamespace, (ResetStreamErrorCode), (override));

  folly::coro::movable_task<folly::Expected<RequestOk, RequestError>>
  requestUpdate(RequestUpdate update) override {
    requestUpdateCalled(update);
    co_return requestUpdateResult();
  }
  MOCK_METHOD(void, requestUpdateCalled, (RequestUpdate));
  MOCK_METHOD(
      (folly::Expected<RequestOk, RequestError>),
      requestUpdateResult,
      ());
};

class MockPublishNamespaceHandle : public Subscriber::PublishNamespaceHandle {
 public:
  MockPublishNamespaceHandle() = default;
  explicit MockPublishNamespaceHandle(PublishNamespaceOk ok)
      : Subscriber::PublishNamespaceHandle(std::move(ok)) {}

  MOCK_METHOD(void, publishNamespaceDone, (ResetStreamErrorCode), (override));

  folly::coro::movable_task<folly::Expected<RequestOk, RequestError>>
  requestUpdate(RequestUpdate update) override {
    requestUpdateCalled(update);
    co_return requestUpdateResult();
  }
  MOCK_METHOD(void, requestUpdateCalled, (RequestUpdate));
  MOCK_METHOD(
      (folly::Expected<RequestOk, RequestError>),
      requestUpdateResult,
      ());
};

class MockSubscribeTracksHandle : public Publisher::SubscribeTracksHandle {
 public:
  MockSubscribeTracksHandle() = default;
  explicit MockSubscribeTracksHandle(SubscribeTracksOk ok)
      : Publisher::SubscribeTracksHandle(std::move(ok)) {}

  MOCK_METHOD(void, unsubscribeTracks, (ResetStreamErrorCode), (override));

  folly::coro::movable_task<folly::Expected<RequestOk, RequestError>>
  requestUpdate(RequestUpdate update) override {
    requestUpdateCalled(update);
    co_return requestUpdateResult();
  }
  MOCK_METHOD(void, requestUpdateCalled, (RequestUpdate));
  MOCK_METHOD(
      (folly::Expected<RequestOk, RequestError>),
      requestUpdateResult,
      ());
};

class MockPublishNamespaceCallback
    : public Subscriber::PublishNamespaceCallback {
 public:
  MockPublishNamespaceCallback() : Subscriber::PublishNamespaceCallback() {}

  MOCK_METHOD(
      void,
      publishNamespaceCancel,
      (std::optional<ResetStreamErrorCode>),
      (override));
};

class MockNamespacePublishHandle : public Publisher::NamespacePublishHandle {
 public:
  MOCK_METHOD(void, namespaceMsg, (const TrackNamespace&), (override));
  MOCK_METHOD(void, namespaceDoneMsg, (const TrackNamespace&), (override));
  MOCK_METHOD(
      void,
      subscribeNamespaceDone,
      (std::optional<ResetStreamErrorCode>),
      (override));
};

class MockPublisher : public Publisher {
 public:
  MOCK_METHOD(
      folly::coro::movable_task<TrackStatusResult>,
      trackStatus,
      (TrackStatus),
      (override));

  MOCK_METHOD(
      folly::coro::movable_task<SubscribeResult>,
      subscribe,
      (SubscribeRequest, std::shared_ptr<TrackConsumer>),
      (override));

  MOCK_METHOD(
      folly::coro::movable_task<FetchResult>,
      fetch,
      (Fetch, std::shared_ptr<FetchConsumer>),
      (override));

  MOCK_METHOD(
      folly::coro::movable_task<SubscribeNamespaceResult>,
      subscribeNamespace,
      (SubscribeNamespace, std::shared_ptr<NamespacePublishHandle>),
      (override));

  MOCK_METHOD(
      folly::coro::movable_task<SubscribeTracksResult>,
      subscribeTracks,
      (SubscribeTracks, std::shared_ptr<TracksPublishHandle>),
      (override));

  MOCK_METHOD(void, goaway, (Goaway), (override));
};

class MockSubscriber : public Subscriber {
 public:
  MOCK_METHOD(
      PublishResult,
      publish,
      (PublishRequest, std::shared_ptr<SubscriptionHandle>),
      (override));

  MOCK_METHOD(
      folly::coro::movable_task<PublishNamespaceResult>,
      publishNamespace,
      (PublishNamespace, std::shared_ptr<PublishNamespaceCallback>),
      (override));
};

class MockMoQServerStats : public MoQServerStatsCallback {
 public:
  MOCK_METHOD(void, onSessionBegin, (), (override));
  MOCK_METHOD(void, onSessionEnd, (), (override));
};

class MockObjectAckStats
    : public MoQPublisherStatsCallback::ObjectAckStatsCallback {
 public:
  MOCK_METHOD(void, recordObjectAckLatency, (uint64_t), (override));
};

class MockMoQProxyStats : public MoQProxyStatsCallback {
 public:
  MOCK_METHOD(
      void,
      recordUpstreamTimeToFirstSubscribeObject,
      (uint64_t),
      (override));
  MOCK_METHOD(
      void,
      recordUpstreamTimeToFirstFetchObject,
      (uint64_t),
      (override));
  MOCK_METHOD(void, onUpstreamGoaway, (), (override));
  MOCK_METHOD(void, onUpstreamSessionGoaway, (), (override));
  MOCK_METHOD(void, onUpstreamRequestStreamGoaway, (), (override));
  MOCK_METHOD(void, onUpstreamLost, (), (override));
  MOCK_METHOD(void, onLostSwitchStarted, (), (override));
  MOCK_METHOD(void, onLostSwitchCompleted, (uint64_t), (override));
  MOCK_METHOD(void, onLostSwitchFailed, (), (override));
  MOCK_METHOD(void, onLostSwitchStopped, (), (override));
  MOCK_METHOD(void, onGracefulSwitchStarted, (), (override));
  MOCK_METHOD(void, onGracefulSwitchCompleted, (uint64_t), (override));
  MOCK_METHOD(void, onGracefulSwitchFailed, (), (override));
  MOCK_METHOD(void, onGracefulSwitchStopped, (), (override));
  MOCK_METHOD(void, onHandoffBehind, (), (override));
  MOCK_METHOD(void, onHandoffEqual, (), (override));
  MOCK_METHOD(void, onHandoffAhead, (), (override));
  MOCK_METHOD(void, onLostCutoff, (uint64_t), (override));
  MOCK_METHOD(void, onTailCutoff, (uint64_t), (override));
  MOCK_METHOD(void, onStreamRefused, (), (override));
  MOCK_METHOD(void, onDatagramRefused, (), (override));
  MOCK_METHOD(void, onLateReplacementGap, (uint64_t), (override));
  MOCK_METHOD(void, onLostGap, (uint64_t), (override));
  MOCK_METHOD(void, onMidSubgroupGap, (), (override));
  MOCK_METHOD(void, recordLostResumeTime, (uint64_t), (override));
  MOCK_METHOD(void, onJoinImmediateHit, (), (override));
  MOCK_METHOD(void, onJoinHitAfterWait, (), (override));
  MOCK_METHOD(void, onJoinPassthrough, (), (override));
  MOCK_METHOD(void, onJoinFallbackMiss, (), (override));
  MOCK_METHOD(void, onJoinFallbackWaitExpired, (), (override));
  MOCK_METHOD(void, onJoinFallbackPlanRejected, (), (override));
  MOCK_METHOD(void, onJoinReplayStallReset, (), (override));
  MOCK_METHOD(void, recordJoinCompletionWait, (uint64_t), (override));
};

class MockPublisherStats : public MoQPublisherStatsCallback {
 public:
  MockPublisherStats() {
    ON_CALL(*this, getObjectAckStatsCallback())
        .WillByDefault(testing::Return(&objectAckStats));
  }

  MOCK_METHOD(
      ObjectAckStatsCallback*,
      getObjectAckStatsCallback,
      (),
      (override));
  testing::NiceMock<MockObjectAckStats> objectAckStats;

  MOCK_METHOD(void, onSubscribeSuccess, (), (override));

  MOCK_METHOD(void, onSubscribeError, (SubscribeErrorCode), (override));

  MOCK_METHOD(void, onRequestUpdate, (), (override));

  MOCK_METHOD(void, onFetchSuccess, (), (override));

  MOCK_METHOD(void, onFetchError, (FetchErrorCode), (override));

  MOCK_METHOD(void, onPublishNamespaceSuccess, (), (override));

  MOCK_METHOD(
      void,
      onPublishNamespaceError,
      (PublishNamespaceErrorCode),
      (override));

  MOCK_METHOD(void, onPublishNamespaceDone, (), (override));

  MOCK_METHOD(void, onPublishNamespaceCancel, (), (override));

  MOCK_METHOD(void, onSubscribeNamespaceSuccess, (), (override));

  MOCK_METHOD(
      void,
      onSubscribeNamespaceError,
      (SubscribeNamespaceErrorCode),
      (override));

  MOCK_METHOD(void, onSubscribeTracksSuccess, (), (override));

  MOCK_METHOD(
      void,
      onSubscribeTracksError,
      (SubscribeTracksErrorCode),
      (override));

  MOCK_METHOD(void, onUnsubscribeNamespace, (), (override));

  MOCK_METHOD(void, onTrackStatus, (), (override));

  MOCK_METHOD(void, onUnsubscribe, (), (override));

  MOCK_METHOD(void, onPublishDone, (PublishDoneStatusCode), (override));

  MOCK_METHOD(void, onSubscriptionStreamOpened, (), (override));

  MOCK_METHOD(void, onSubscriptionStreamClosed, (), (override));

  MOCK_METHOD(void, onSubscriptionBegin, (), (override));

  MOCK_METHOD(void, onSubscriptionEnd, (), (override));

  MOCK_METHOD(void, onFetchBegin, (), (override));

  MOCK_METHOD(void, onFetchEnd, (), (override));

  MOCK_METHOD(void, recordPublishNamespaceLatency, (uint64_t), (override));

  MOCK_METHOD(void, recordPublishLatency, (uint64_t), (override));

  MOCK_METHOD(void, onPublishError, (PublishErrorCode), (override));

  MOCK_METHOD(void, onPublishSuccess, (), (override));

  MOCK_METHOD(void, onSubgroupReset, (ResetStreamErrorCode), (override));
};

class MockSubscriberStats : public MoQSubscriberStatsCallback {
 public:
  MockSubscriberStats() = default;

  MOCK_METHOD(void, onSubscribeSuccess, (), (override));

  MOCK_METHOD(void, onSubscribeError, (SubscribeErrorCode), (override));

  MOCK_METHOD(void, onRequestUpdate, (), (override));

  MOCK_METHOD(void, onFetchSuccess, (), (override));

  MOCK_METHOD(void, onFetchError, (FetchErrorCode), (override));

  MOCK_METHOD(void, onPublishNamespaceSuccess, (), (override));

  MOCK_METHOD(
      void,
      onPublishNamespaceError,
      (PublishNamespaceErrorCode),
      (override));

  MOCK_METHOD(void, onPublishNamespaceDone, (), (override));

  MOCK_METHOD(void, onPublishNamespaceCancel, (), (override));

  MOCK_METHOD(void, onSubscribeNamespaceSuccess, (), (override));

  MOCK_METHOD(
      void,
      onSubscribeNamespaceError,
      (SubscribeNamespaceErrorCode),
      (override));

  MOCK_METHOD(void, onSubscribeTracksSuccess, (), (override));

  MOCK_METHOD(
      void,
      onSubscribeTracksError,
      (SubscribeTracksErrorCode),
      (override));

  MOCK_METHOD(void, onUnsubscribeNamespace, (), (override));

  MOCK_METHOD(void, onTrackStatus, (), (override));

  MOCK_METHOD(void, onUnsubscribe, (), (override));

  MOCK_METHOD(void, onPublishDone, (PublishDoneStatusCode), (override));

  MOCK_METHOD(void, onSubscriptionStreamOpened, (), (override));

  MOCK_METHOD(void, onSubscriptionStreamClosed, (), (override));

  MOCK_METHOD(void, onSubscriptionBegin, (), (override));

  MOCK_METHOD(void, onSubscriptionEnd, (), (override));

  MOCK_METHOD(void, onFetchBegin, (), (override));

  MOCK_METHOD(void, onFetchEnd, (), (override));

  MOCK_METHOD(void, recordSubscribeLatency, (uint64_t), (override));

  MOCK_METHOD(void, recordFetchLatency, (uint64_t), (override));

  MOCK_METHOD(void, onPublish, (), (override));

  MOCK_METHOD(void, onPublishOk, (), (override));

  MOCK_METHOD(void, onPublishError, (PublishErrorCode), (override));

  MOCK_METHOD(void, onSubgroupReset, (ResetStreamErrorCode), (override));
};

} // namespace moxygen
