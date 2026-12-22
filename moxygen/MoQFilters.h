/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <moxygen/MoQConsumers.h>
#include <moxygen/Publisher.h>
#include <moxygen/Subscriber.h>

namespace moxygen {

// Each filter forwards every method to downstream_. A subclass overrides only
// the methods it changes.

class TrackConsumerFilter : public TrackConsumer {
 public:
  explicit TrackConsumerFilter(std::shared_ptr<TrackConsumer> downstream)
      : downstream_(std::move(downstream)) {}

  folly::Expected<folly::Unit, MoQPublishError> setTrackAlias(
      TrackAlias alias) override {
    return downstream_->setTrackAlias(alias);
  }

  folly::Expected<std::shared_ptr<SubgroupConsumer>, MoQPublishError>
  beginSubgroup(
      uint64_t groupID,
      uint64_t subgroupID,
      Priority priority,
      BeginSubgroupOptions options = {}) override {
    return downstream_->beginSubgroup(groupID, subgroupID, priority, options);
  }

  folly::Expected<folly::SemiFuture<folly::Unit>, MoQPublishError>
  awaitStreamCredit() override {
    return downstream_->awaitStreamCredit();
  }

  folly::Expected<folly::Unit, MoQPublishError> objectStream(
      const ObjectHeader& header,
      Payload payload,
      bool lastInGroup = false) override {
    return downstream_->objectStream(header, std::move(payload), lastInGroup);
  }

  folly::Expected<folly::Unit, MoQPublishError> datagram(
      const ObjectHeader& header,
      Payload payload,
      bool lastInGroup = false) override {
    return downstream_->datagram(header, std::move(payload), lastInGroup);
  }

  folly::Expected<std::shared_ptr<FetchConsumer>, MoQPublishError> beginFill(
      RequestID requestID) override {
    return downstream_->beginFill(requestID);
  }

  folly::Expected<folly::Unit, MoQPublishError> publishDone(
      PublishDone pubDone) override {
    return downstream_->publishDone(std::move(pubDone));
  }

  void goaway(Goaway goaway) override {
    downstream_->goaway(std::move(goaway));
  }

  void setDeliveryCallback(
      std::shared_ptr<DeliveryCallback> callback) override {
    downstream_->setDeliveryCallback(std::move(callback));
  }

  void setDownstream(std::shared_ptr<TrackConsumer> downstream) {
    downstream_ = std::move(downstream);
  }

 protected:
  std::shared_ptr<TrackConsumer> downstream_;
};

class SubgroupConsumerFilter : public SubgroupConsumer {
 public:
  explicit SubgroupConsumerFilter(std::shared_ptr<SubgroupConsumer> downstream)
      : downstream_(std::move(downstream)) {}

  folly::Expected<folly::Unit, MoQPublishError> object(
      uint64_t objectID,
      Payload payload,
      Extensions extensions = noExtensions(),
      bool finSubgroup = false) override {
    return downstream_->object(
        objectID, std::move(payload), std::move(extensions), finSubgroup);
  }

  void checkpoint() override {
    downstream_->checkpoint();
  }

  folly::Expected<folly::Unit, MoQPublishError> beginObject(
      uint64_t objectID,
      uint64_t length,
      Payload initialPayload,
      Extensions extensions = noExtensions()) override {
    return downstream_->beginObject(
        objectID, length, std::move(initialPayload), std::move(extensions));
  }

  folly::Expected<ObjectPublishStatus, MoQPublishError> objectPayload(
      Payload payload,
      bool finSubgroup = false) override {
    return downstream_->objectPayload(std::move(payload), finSubgroup);
  }

  folly::Expected<folly::Unit, MoQPublishError> endOfGroup(
      uint64_t endOfGroupObjectID) override {
    return downstream_->endOfGroup(endOfGroupObjectID);
  }

  folly::Expected<folly::Unit, MoQPublishError> endOfTrackAndGroup(
      uint64_t endOfTrackObjectID) override {
    return downstream_->endOfTrackAndGroup(endOfTrackObjectID);
  }

  folly::Expected<folly::Unit, MoQPublishError> endOfSubgroup() override {
    return downstream_->endOfSubgroup();
  }

  void reset(ResetStreamErrorCode error) override {
    downstream_->reset(error);
  }

  folly::Expected<folly::SemiFuture<uint64_t>, MoQPublishError>
  awaitReadyToConsume() override {
    return downstream_->awaitReadyToConsume();
  }

  void setDownstream(std::shared_ptr<SubgroupConsumer> downstream) {
    downstream_ = std::move(downstream);
  }

 protected:
  std::shared_ptr<SubgroupConsumer> downstream_;
};

class FetchConsumerFilter : public FetchConsumer {
 public:
  explicit FetchConsumerFilter(std::shared_ptr<FetchConsumer> downstream)
      : downstream_(std::move(downstream)) {}

  folly::Expected<folly::Unit, MoQPublishError> object(
      uint64_t groupID,
      uint64_t subgroupID,
      uint64_t objectID,
      Payload payload,
      Extensions extensions = noExtensions(),
      bool finFetch = false,
      bool forwardingPreferenceIsDatagram = false,
      std::optional<uint8_t> priority = std::nullopt) override {
    return downstream_->object(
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
    downstream_->checkpoint();
  }

  folly::Expected<folly::Unit, MoQPublishError> beginObject(
      uint64_t groupID,
      uint64_t subgroupID,
      uint64_t objectID,
      uint64_t length,
      Payload initialPayload,
      Extensions extensions = noExtensions(),
      std::optional<uint8_t> priority = std::nullopt) override {
    return downstream_->beginObject(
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
      bool finSubgroup = false) override {
    return downstream_->objectPayload(std::move(payload), finSubgroup);
  }

  folly::Expected<folly::Unit, MoQPublishError> endOfGroup(
      uint64_t groupID,
      uint64_t subgroupID,
      uint64_t objectID,
      bool finFetch = false) override {
    return downstream_->endOfGroup(groupID, subgroupID, objectID, finFetch);
  }

  folly::Expected<folly::Unit, MoQPublishError> endOfTrackAndGroup(
      uint64_t groupID,
      uint64_t subgroupID,
      uint64_t objectID) override {
    return downstream_->endOfTrackAndGroup(groupID, subgroupID, objectID);
  }

  folly::Expected<folly::Unit, MoQPublishError> endOfFetch() override {
    return downstream_->endOfFetch();
  }

  void reset(ResetStreamErrorCode error) override {
    downstream_->reset(error);
  }

  void goaway(Goaway goaway) override {
    downstream_->goaway(std::move(goaway));
  }

  folly::Expected<folly::SemiFuture<uint64_t>, MoQPublishError>
  awaitReadyToConsume() override {
    return downstream_->awaitReadyToConsume();
  }

  folly::Expected<folly::Unit, MoQPublishError> endOfUnknownRange(
      uint64_t groupID,
      uint64_t objectID,
      bool finFetch = false) override {
    return downstream_->endOfUnknownRange(groupID, objectID, finFetch);
  }

  void setDownstream(std::shared_ptr<FetchConsumer> downstream) {
    downstream_ = std::move(downstream);
  }

 protected:
  std::shared_ptr<FetchConsumer> downstream_;
};

class PublisherFilter : public Publisher {
 public:
  explicit PublisherFilter(std::shared_ptr<Publisher> downstream)
      : downstream_(std::move(downstream)) {}

  folly::coro::movable_task<TrackStatusResult> trackStatus(
      const TrackStatus trackStatus) override {
    return downstream_->trackStatus(trackStatus);
  }

  folly::coro::movable_task<SubscribeResult> subscribe(
      SubscribeRequest sub,
      std::shared_ptr<TrackConsumer> callback) override {
    return downstream_->subscribe(std::move(sub), std::move(callback));
  }

  folly::coro::movable_task<FetchResult> fetch(
      Fetch fetch,
      std::shared_ptr<FetchConsumer> fetchCallback) override {
    return downstream_->fetch(std::move(fetch), std::move(fetchCallback));
  }

  folly::coro::movable_task<SubscribeNamespaceResult> subscribeNamespace(
      SubscribeNamespace subNs,
      std::shared_ptr<NamespacePublishHandle> namespacePublishHandle) override {
    return downstream_->subscribeNamespace(
        std::move(subNs), std::move(namespacePublishHandle));
  }

  folly::coro::movable_task<SubscribeTracksResult> subscribeTracks(
      SubscribeTracks subTracks,
      std::shared_ptr<TracksPublishHandle> tracksPublishHandle =
          nullptr) override {
    return downstream_->subscribeTracks(
        std::move(subTracks), std::move(tracksPublishHandle));
  }

  void goaway(Goaway goaway) override {
    downstream_->goaway(std::move(goaway));
  }

  void setDownstream(std::shared_ptr<Publisher> downstream) {
    downstream_ = std::move(downstream);
  }

 protected:
  std::shared_ptr<Publisher> downstream_;
};

class SubscriberFilter : public Subscriber {
 public:
  explicit SubscriberFilter(std::shared_ptr<Subscriber> downstream)
      : downstream_(std::move(downstream)) {}

  folly::coro::movable_task<PublishNamespaceResult> publishNamespace(
      PublishNamespace pubNs,
      std::shared_ptr<PublishNamespaceCallback> callback = nullptr) override {
    return downstream_->publishNamespace(std::move(pubNs), std::move(callback));
  }

  PublishResult publish(
      PublishRequest pub,
      std::shared_ptr<SubscriptionHandle> handle = nullptr) override {
    return downstream_->publish(std::move(pub), std::move(handle));
  }

  void goaway(Goaway goaway) override {
    downstream_->goaway(std::move(goaway));
  }

  void setDownstream(std::shared_ptr<Subscriber> downstream) {
    downstream_ = std::move(downstream);
  }

 protected:
  std::shared_ptr<Subscriber> downstream_;
};

// hasSubscribeOk() reads this handle's own field. The constructor copies
// downstream's SUBSCRIBE_OK into it. A SUBSCRIBE_OK that downstream sets later
// shows only through subscribeOk().
class SubscriptionHandleFilter : public SubscriptionHandle {
 public:
  explicit SubscriptionHandleFilter(
      std::shared_ptr<SubscriptionHandle> downstream)
      : downstream_(std::move(downstream)) {
    if (downstream_->hasSubscribeOk()) {
      setSubscribeOk(downstream_->subscribeOk());
    }
  }

  void unsubscribe(
      ResetStreamErrorCode code = ResetStreamErrorCode::CANCELLED) override {
    downstream_->unsubscribe(code);
  }

  void cancelFill(
      RequestID requestID,
      ResetStreamErrorCode code = ResetStreamErrorCode::CANCELLED) override {
    downstream_->cancelFill(requestID, code);
  }

  folly::coro::movable_task<RequestUpdateResult> requestUpdate(
      RequestUpdate reqUpdate) override {
    return downstream_->requestUpdate(std::move(reqUpdate));
  }

  const SubscribeOk& subscribeOk() const override {
    return downstream_->subscribeOk();
  }

 protected:
  std::shared_ptr<SubscriptionHandle> downstream_;
};

class FetchHandleFilter : public Publisher::FetchHandle {
 public:
  explicit FetchHandleFilter(std::shared_ptr<Publisher::FetchHandle> downstream)
      : downstream_(std::move(downstream)) {}

  void fetchCancel(
      ResetStreamErrorCode code = ResetStreamErrorCode::CANCELLED) override {
    downstream_->fetchCancel(code);
  }

  folly::coro::movable_task<RequestUpdateResult> requestUpdate(
      RequestUpdate reqUpdate) override {
    return downstream_->requestUpdate(std::move(reqUpdate));
  }

  const FetchOk& fetchOk() const override {
    return downstream_->fetchOk();
  }

 protected:
  std::shared_ptr<Publisher::FetchHandle> downstream_;
};

class SubscribeNamespaceHandleFilter
    : public Publisher::SubscribeNamespaceHandle {
 public:
  explicit SubscribeNamespaceHandleFilter(
      std::shared_ptr<Publisher::SubscribeNamespaceHandle> downstream)
      : downstream_(std::move(downstream)) {}

  void unsubscribeNamespace(
      ResetStreamErrorCode code = ResetStreamErrorCode::CANCELLED) override {
    downstream_->unsubscribeNamespace(code);
  }

  folly::coro::movable_task<RequestUpdateResult> requestUpdate(
      RequestUpdate reqUpdate) override {
    return downstream_->requestUpdate(std::move(reqUpdate));
  }

  const SubscribeNamespaceOk& subscribeNamespaceOk() const override {
    return downstream_->subscribeNamespaceOk();
  }

 protected:
  std::shared_ptr<Publisher::SubscribeNamespaceHandle> downstream_;
};

class NamespacePublishHandleFilter : public Publisher::NamespacePublishHandle {
 public:
  explicit NamespacePublishHandleFilter(
      std::shared_ptr<Publisher::NamespacePublishHandle> downstream)
      : downstream_(std::move(downstream)) {}

  void namespaceMsg(const Namespace& ns) override {
    downstream_->namespaceMsg(ns);
  }

  void namespaceMsg(const TrackNamespace& trackNamespaceSuffix) override {
    downstream_->namespaceMsg(trackNamespaceSuffix);
  }

  void namespaceDoneMsg(const TrackNamespace& trackNamespaceSuffix) override {
    downstream_->namespaceDoneMsg(trackNamespaceSuffix);
  }

  void subscribeNamespaceDone(
      std::optional<ResetStreamErrorCode> error = std::nullopt) override {
    downstream_->subscribeNamespaceDone(error);
  }

 protected:
  std::shared_ptr<Publisher::NamespacePublishHandle> downstream_;
};

class SubscribeTracksHandleFilter : public Publisher::SubscribeTracksHandle {
 public:
  explicit SubscribeTracksHandleFilter(
      std::shared_ptr<Publisher::SubscribeTracksHandle> downstream)
      : downstream_(std::move(downstream)) {}

  void unsubscribeTracks(
      ResetStreamErrorCode code = ResetStreamErrorCode::CANCELLED) override {
    downstream_->unsubscribeTracks(code);
  }

  folly::coro::movable_task<RequestUpdateResult> requestUpdate(
      RequestUpdate reqUpdate) override {
    return downstream_->requestUpdate(std::move(reqUpdate));
  }

  const SubscribeTracksOk& subscribeTracksOk() const override {
    return downstream_->subscribeTracksOk();
  }

 protected:
  std::shared_ptr<Publisher::SubscribeTracksHandle> downstream_;
};

class TracksPublishHandleFilter : public Publisher::TracksPublishHandle {
 public:
  explicit TracksPublishHandleFilter(
      std::shared_ptr<Publisher::TracksPublishHandle> downstream)
      : downstream_(std::move(downstream)) {}

  void publishBlocked(
      const TrackNamespace& trackNamespaceSuffix,
      const std::string& trackName) override {
    downstream_->publishBlocked(trackNamespaceSuffix, trackName);
  }

  void subscribeTracksDone(
      std::optional<ResetStreamErrorCode> error = std::nullopt) override {
    downstream_->subscribeTracksDone(error);
  }

 protected:
  std::shared_ptr<Publisher::TracksPublishHandle> downstream_;
};

class PublishNamespaceHandleFilter : public Subscriber::PublishNamespaceHandle {
 public:
  explicit PublishNamespaceHandleFilter(
      std::shared_ptr<Subscriber::PublishNamespaceHandle> downstream)
      : downstream_(std::move(downstream)) {}

  void publishNamespaceDone(
      ResetStreamErrorCode code = ResetStreamErrorCode::CANCELLED) override {
    downstream_->publishNamespaceDone(code);
  }

  folly::coro::movable_task<RequestUpdateResult> requestUpdate(
      RequestUpdate reqUpdate) override {
    return downstream_->requestUpdate(std::move(reqUpdate));
  }

  const PublishNamespaceOk& publishNamespaceOk() const override {
    return downstream_->publishNamespaceOk();
  }

 protected:
  std::shared_ptr<Subscriber::PublishNamespaceHandle> downstream_;
};

class PublishNamespaceCallbackFilter
    : public Subscriber::PublishNamespaceCallback {
 public:
  explicit PublishNamespaceCallbackFilter(
      std::shared_ptr<Subscriber::PublishNamespaceCallback> downstream)
      : downstream_(std::move(downstream)) {}

  void publishNamespaceCancel(
      std::optional<ResetStreamErrorCode> error = std::nullopt) override {
    downstream_->publishNamespaceCancel(error);
  }

 protected:
  std::shared_ptr<Subscriber::PublishNamespaceCallback> downstream_;
};

} // namespace moxygen
