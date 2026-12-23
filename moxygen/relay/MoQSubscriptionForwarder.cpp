/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "moxygen/relay/MoQSubscriptionForwarder.h"
#include <folly/futures/Future.h>
#include <folly/logging/xlog.h>
#include "moxygen/FillFetch.h"
#include "moxygen/MoQTrackProperties.h"

namespace moxygen {

namespace {
// Returns true if error should tombstone subgroup rather than remove
// subscription.
bool isSoftError(const MoQPublishError& err) {
  switch (err.code) {
    case MoQPublishError::CANCELLED: // STOP_SENDING, stream reset, delivery
                                     // timeout
      return true;
    case MoQPublishError::API_ERROR:       // Programming error
    case MoQPublishError::WRITE_ERROR:     // Transport broken
    case MoQPublishError::BLOCKED:         // Shouldn't happen for subscribe
    case MoQPublishError::TOO_FAR_BEHIND:  // Will result in unsubscribe anyway
    case MoQPublishError::MALFORMED_TRACK: // Protocol violation
    default:
      return false;
  }
}
} // namespace

// Template implementations

template <typename Fn>
folly::Expected<folly::Unit, MoQPublishError>
MoQSubscriptionForwarder::forEachSubscriber(Fn&& fn) {
  for (auto subscriberIt = subscribers_.begin();
       subscriberIt != subscribers_.end();) {
    // Copy and pre-advance so fn can retire this subscriber.
    auto sub = subscriberIt->second;
    subscriberIt++;
    fn(sub);
  }
  // Check if empty after iteration - subscribers may have been removed in loop
  if (subscribers_.empty()) {
    return folly::makeUnexpected(
        MoQPublishError(MoQPublishError::CANCELLED, "No subscribers"));
  }
  return folly::unit;
}

template <typename Fn>
folly::Expected<folly::Unit, MoQPublishError>
MoQSubscriptionForwarder::SubgroupForwarder::forEachSubscriberSubgroup(
    Fn&& fn,
    std::optional<uint64_t> newObjectID,
    const std::string& callsite,
    TrackConsumer::BeginSubgroupOptions newSubgroupOptions) {
  if (!forwarder_) {
    return folly::makeUnexpected(
        MoQPublishError(MoQPublishError::CANCELLED, "Forwarder detached"));
  }
  if (!forwarder_->largest_) {
    return folly::makeUnexpected(
        MoQPublishError(MoQPublishError::CANCELLED, "No subscribers"));
  }
  bool anyForwarded = false;
  forwarder_->forEachSubscriber([&](const std::shared_ptr<Subscriber>& sub) {
    if (!forwarder_) {
      // A callback earlier in this pass detached this subgroup.
      return;
    }
    auto subgroupConsumerIt = sub->subgroups.find(identifier_);
    if (subgroupConsumerIt != sub->subgroups.end()) {
      // For an existing consumer, only past-end retires it. If range.start
      // advanced within this subgroup (e.g. LargestObject onPublishOk), we
      // still deliver all objects: within a subgroup, later objects depend on
      // earlier ones so delivering more than the subscriber asked is correct.
      // TODO: if range.start advanced past this subgroup's group entirely
      // (e.g. via SubscribeUpdate), we should reset the open subgroup rather
      // than continuing to deliver to it.
      if (forwarder_->checkPastEnd(*sub)) {
        return;
      }
      if (!sub->checkShouldForward()) {
        // If we're attempting to send anything on an existing subgroup when
        // forward == false, then we reset the stream, so that we don't end
        // up with "holes" in the subgroup. If, at some point in the future,
        // we set forward = true, then we'll create a new stream for the
        // subgroup.
        subgroupConsumerIt->second->reset(ResetStreamErrorCode::INTERNAL_ERROR);
        closeSubgroupForSubscriber(
            sub, "SubgroupForwarder::forEachSubscriberSubgroup");
      } else {
        anyForwarded = true;
        // fn's error path erases this entry, so hold our own reference.
        auto consumer = subgroupConsumerIt->second;
        fn(sub, consumer);
      }
    } else {
      if (!newObjectID) {
        XLOG(DBG2) << "skipping creating subgroup for sub=" << sub.get();
        return;
      }
      if (sub->isDraining()) {
        return;
      }
      // No consumer yet: the object opening the stream must pass the filter.
      if (!forwarder_->checkObjectRange(
              *sub, AbsoluteLocation{identifier_.group, *newObjectID})) {
        return;
      }
      if (sub->tombstonedSubgroups.count(identifier_)) {
        XLOG(DBG2) << "Skipping tombstoned subgroup for sub=" << sub.get();
        return;
      }
      if (!sub->checkShouldForward()) {
        // If shouldForward == false, we shouldn't be creating any
        // subgroups.
        return;
      }
      XCHECK(sub->trackConsumer);
      XLOG(DBG2) << "Making new subgroup for consumer=" << sub->trackConsumer
                 << " " << callsite;
      auto res = sub->trackConsumer->beginSubgroup(
          identifier_.group,
          identifier_.subgroup,
          priority_,
          newSubgroupOptions);
      if (res.hasError()) {
        forwarder_->removeSubscriberOnError(*sub, res.error(), callsite);
      } else {
        XCHECK(res.value());
        sub->subgroups.emplace(identifier_, res.value());
        anyForwarded = true;
        fn(sub, res.value());
      }
    }
  });
  // Check if empty after iteration - subscribers may have been removed in loop
  if (!forwarder_ || forwarder_->subscribers_.empty()) {
    return folly::makeUnexpected(
        MoQPublishError(MoQPublishError::CANCELLED, "No subscribers"));
  }
  if (!anyForwarded && !cacheInterest_ && !subscriberMayAcceptLaterObject()) {
    return folly::makeUnexpected(
        MoQPublishError(MoQPublishError::CANCELLED, "No subscribers"));
  }
  return folly::unit;
}

bool MoQSubscriptionForwarder::SubgroupForwarder::
    subscriberMayAcceptLaterObject() const {
  if (!forwarder_ || !lastObjectId_) {
    return false;
  }
  for (const auto& [_, sub] : forwarder_->subscribers_) {
    if (sub->subgroups.contains(identifier_) ||
        sub->tombstonedSubgroups.contains(identifier_) || !sub->shouldForward ||
        sub->isDraining()) {
      continue;
    }
    const auto& start = sub->range.start;
    if (start.group == identifier_.group && start.object > *lastObjectId_ &&
        start <= sub->range.end) {
      return true;
    }
  }
  return false;
}

// MoQSubscriptionForwarder implementation

MoQSubscriptionForwarder::MoQSubscriptionForwarder(
    FullTrackName ftn,
    std::optional<AbsoluteLocation> largest)
    : fullTrackName_(std::move(ftn)), largest_(std::move(largest)) {}

MoQSubscriptionForwarder::~MoQSubscriptionForwarder() {
  std::vector<std::pair<std::shared_ptr<TrackConsumer>, RequestID>> waiting;
  if (pendingPublishDone_) {
    for (const auto& [_, sub] : subscribers_) {
      if (sub->trackConsumer) {
        waiting.emplace_back(sub->trackConsumer, sub->requestID);
      }
    }
  }
  for (auto& [id, subgroupForwarder] : subgroups_) {
    subgroupForwarder->detach();
  }
  for (auto& [_, sub] : subscribers_) {
    sub->detach();
  }
  // Subscribers must still learn the track ended if the owner released this
  // forwarder while a deferred PUBLISH_DONE was pending.
  for (const auto& [consumer, requestID] : waiting) {
    consumer->publishDone(
        PublishDone{
            requestID,
            pendingPublishDone_->statusCode,
            0, // filled in by session
            pendingPublishDone_->reasonPhrase});
  }
}

void MoQSubscriptionForwarder::setDeliveryTimeout(uint64_t timeout) {
  extensions_.insertMutableExtension(
      Extension{kDeliveryTimeoutExtensionType, timeout});
}

void MoQSubscriptionForwarder::setExtensions(Extensions extensions) {
  extensions_ = std::move(extensions);
  auto groupOrder = getPublisherGroupOrder(extensions_);
  if (groupOrder) {
    groupOrder_ = *groupOrder;
  }
  // Update existing subscribers (typically at most the first subscriber
  // added before the upstream SubscribeOk arrived)
  for (auto& [_, sub] : subscribers_) {
    sub->setExtensions(extensions_);
  }
}

void MoQSubscriptionForwarder::setLargest(AbsoluteLocation largest) {
  largest_ = largest;
}

void MoQSubscriptionForwarder::setCallback(std::shared_ptr<Callback> callback) {
  callback_ = std::move(callback);
}

std::shared_ptr<MoQSubscriptionForwarder::Subscriber>
MoQSubscriptionForwarder::addSubscriber(
    SessionId sessionId,
    const SubscribeRequest& subReq,
    std::shared_ptr<TrackConsumer> consumer) {
  if (draining_) {
    XLOG(ERR) << "addSubscriber called on draining track";
    return nullptr;
  }
  applyFulfilledLargest();
  const TrackAlias trackAlias(subReq.requestID.value);
  XCHECK(consumer);
  consumer->setTrackAlias(trackAlias);
  auto subscriber = std::make_shared<MoQSubscriptionForwarder::Subscriber>(
      *this,
      SubscribeOk{
          subReq.requestID,
          trackAlias,
          std::chrono::milliseconds(0),
          MoQSession::resolveGroupOrder(groupOrder_, subReq.groupOrder),
          largest_,
          extensions_},
      sessionId,
      subReq.requestID,
      toSubscribeRange(subReq, largest_),
      std::move(consumer),
      subReq.forward);
  subscriber->filter = subReq.filter;
  subscriber->priority = subReq.priority;
  subscriber->groupOrder = subReq.groupOrder;
  subscriber->params = subReq.params;
  // If the session already has a subscriber (e.g. from a prior
  // addSubscriber(sessionId, forward) call), emplace is a no-op. Return the
  // existing in-map entry and only increment the forwarding count when a new
  // entry was actually inserted.
  auto [it, inserted] = subscribers_.emplace(sessionId, subscriber);
  if (inserted && subReq.forward) {
    addForwardingSubscriber(*subscriber);
  }
  if (!inserted && replaceDuplicateSubscriptions_) {
    replaceSubscriber(it, subscriber);
    return subscriber;
  }
  return it->second;
}

std::shared_ptr<MoQSubscriptionForwarder::Subscriber>
MoQSubscriptionForwarder::addSubscriber(SessionId sessionId, bool forward) {
  if (draining_) {
    XLOG(ERR) << "addSubscriber called on draining track";
    return nullptr;
  }
  applyFulfilledLargest();
  auto subscriber = std::make_shared<MoQSubscriptionForwarder::Subscriber>(
      *this,
      SubscribeOk{
          RequestID(0),
          TrackAlias(0),
          std::chrono::milliseconds(0),
          groupOrder_,
          largest_,
          extensions_},
      sessionId,
      RequestID(0),
      SubscribeRange{{0, 0}, kLocationMax},
      nullptr,
      forward);
  auto [it, inserted] = subscribers_.emplace(sessionId, subscriber);
  if (inserted && forward) {
    addForwardingSubscriber(*subscriber);
  }
  return it->second;
}

folly::Expected<SubscribeRange, FetchError>
MoQSubscriptionForwarder::resolveJoiningFetch(
    SessionId sessionId,
    const JoiningFetch& joining) {
  // A reply that completed but was not applied yet can raise joiningLocation.
  applyFulfilledLargest();
  auto subIt = subscribers_.find(sessionId);
  if (subIt == subscribers_.end()) {
    XLOG(ERR) << "Session not found";
    return folly::makeUnexpected(
        FetchError{
            RequestID(0),
            FetchErrorCode::DOES_NOT_EXIST,
            "Session has no active subscribe"});
  }
  if (!joining.joiningRequestID.has_value() ||
      subIt->second->requestID != *joining.joiningRequestID) {
    XLOG(ERR) << (joining.joiningRequestID ? joining.joiningRequestID->value
                                           : 0)
              << " does not name a Subscribe "
                 " for this track";
    return folly::makeUnexpected(
        FetchError{
            RequestID(0),
            FetchErrorCode::INTERNAL_ERROR,
            "Incorrect RequestID for Track"});
  }
  if (!subIt->second->shouldForward) {
    XLOG(ERR) << "Joining Fetch for non-forwarding subscription requestID="
              << subIt->second->requestID;
    return folly::makeUnexpected(
        FetchError{
            RequestID(0),
            FetchErrorCode::INVALID_RANGE,
            "Joining Fetch requires a forwarding subscription"});
  }
  if (!subIt->second->joiningLocation) {
    // The track had no objects when the subscription started forwarding.
    return folly::makeUnexpected(
        FetchError{
            RequestID(0),
            FetchErrorCode::INVALID_RANGE,
            "No objects published for track"});
  }
  XCHECK(
      joining.fetchType == FetchType::RELATIVE_JOINING ||
      joining.fetchType == FetchType::ABSOLUTE_JOINING);
  auto& largest = *subIt->second->joiningLocation;
  // Not LocationFilter::relativeStart(): that clamps a start before the track
  // to group 0, but a joining FETCH does not.
  // TODO: fold these together once drafts below 22 are dropped.
  if (joining.fetchType == FetchType::RELATIVE_JOINING) {
    AbsoluteLocation start{largest};
    start.group -=
        (start.group >= joining.joiningStart) ? joining.joiningStart : 0;
    start.object = 0;
    return SubscribeRange{start, {largest.group, largest.object + 1}};
  }
  // ABSOLUTE_JOINING
  return SubscribeRange{
      AbsoluteLocation{joining.joiningStart, 0},
      {largest.group, largest.object + 1}};
}

void MoQSubscriptionForwarder::drainSubscriber(
    SessionId sessionId,
    PublishDone pubDone,
    const std::string& callsite) {
  XLOG(DBG1) << __func__ << " from " << callsite << " session=" << sessionId;
  auto subIt = subscribers_.find(sessionId);
  if (subIt == subscribers_.end()) {
    XLOG(WARNING) << "Session not found in drainSubscriber from " << callsite
                  << " sess=" << sessionId;
    return;
  }

  auto subscriber = subIt->second;

  // Forward the publishDone message WITHOUT resetting subgroups
  pubDone.requestID = subscriber->requestID;
  if (subscriber->trackConsumer) {
    subscriber->trackConsumer->publishDone(std::move(pubDone));
  }
  // publishDone can re-enter and remove this subscriber, e.g. through a
  // subscription handle that unsubscribes when it is destroyed.
  subIt = subscribers_.find(sessionId);
  if (subIt == subscribers_.end() || subIt->second != subscriber) {
    return;
  }

  // If no open subgroups, delegate to removeSubscriberIt for cleanup
  if (subscriber->subgroups.empty()) {
    // Pass std::nullopt for pubDone since we already forwarded it above
    removeSubscriberIt(subIt, std::nullopt, callsite);
    return;
  }

  // Otherwise, mark receivedPublishDone and wait for subgroups to close
  subscriber->receivedPublishDone_ = true;
  XLOG(DBG1) << "Subscriber " << subscriber.get() << " is draining with "
             << subscriber->subgroups.size() << " open subgroups";
}

void MoQSubscriptionForwarder::removeSubscriber(
    SessionId sessionId,
    std::optional<PublishDone> pubDone,
    const std::string& callsite) {
  XLOG(DBG1) << __func__ << " from " << callsite << " session=" << sessionId;
  auto subIt = subscribers_.find(sessionId);
  if (subIt == subscribers_.end()) {
    XLOG(WARNING) << "Session not found in removeSubscriber from " << callsite
                  << " sess=" << sessionId;
    return;
  }
  removeSubscriberIt(subIt, std::move(pubDone), callsite);
}

void MoQSubscriptionForwarder::checkAndFireOnEmpty() {
  if (pendingPublishDone_ && subgroups_.empty()) {
    OnEmptyGuard guard(this);
    auto done = std::exchange(pendingPublishDone_, std::nullopt);
    drainSubscribers(*done);
    checkAndFireOnEmpty();
    return;
  }
  if (subscribers_.empty()) {
    if (subgroups_.empty()) {
      if (deferOnEmptyDepth_ > 0) {
        onEmptyPending_ = true;
        return;
      }
      if (callback_) {
        callback_->onEmpty(this);
      }
    } else {
      XLOG(DBG4) << subgroups_.size() << " subgroups remaining";
    }
  }
}

void MoQSubscriptionForwarder::removeSubscriberIt(
    SubscriberMap::iterator subIt,
    std::optional<PublishDone> pubDone,
    const std::string& callsite) {
  OnEmptyGuard guard(this);
  // Unregister first: the callbacks below can re-enter, e.g. through a
  // subscription handle that unsubscribes when it is destroyed.
  auto subscriber = std::move(subIt->second);
  subscribers_.erase(subIt);
  XLOG(DBG1) << "Resetting open subgroups for subscriber=" << subscriber.get();
  for (auto& subgroup : subscriber->subgroups) {
    subgroup.second->reset(ResetStreamErrorCode::CANCELLED);
  }
  if (pubDone && subscriber->trackConsumer) {
    pubDone->requestID = subscriber->requestID;
    subscriber->trackConsumer->publishDone(std::move(*pubDone));
  }

  if (subscriber->shouldForward) {
    // Checked after the callbacks, which may have removed other subscribers.
    if (subscribers_.empty() && subgroups_.empty()) {
      // onEmpty follows when the guard releases and stands in for
      // forwardChanged(false).
      forwardingSubscribers_--;
    } else {
      removeForwardingSubscriber();
    }
  }
  subscriber->detach();
  XLOG(DBG1) << "subscribers_.size()=" << subscribers_.size();
  if (callback_) {
    callback_->onSubscriberRemoved(
        this, subscriber->sessionId, subscriber->requestID);
  }
  checkAndFireOnEmpty();
}

void MoQSubscriptionForwarder::replaceSubscriber(
    SubscriberMap::iterator subIt,
    std::shared_ptr<Subscriber> subscriber) {
  OnEmptyGuard guard(this);
  auto replaced = std::exchange(subIt->second, subscriber);
  if (replaced->shouldForward && !subscriber->shouldForward) {
    removeForwardingSubscriber();
  } else if (!replaced->shouldForward && subscriber->shouldForward) {
    addForwardingSubscriber(*subscriber);
  } else if (subscriber->shouldForward) {
    subscriber->awaitingResume = !pendingResumes_.empty();
  }
  replaced->detach();
  XLOG(DBG1) << "Replacing subscriber=" << replaced.get()
             << " requestID=" << replaced->requestID
             << " with requestID=" << subscriber->requestID;
  for (auto& subgroup : replaced->subgroups) {
    subgroup.second->reset(ResetStreamErrorCode::CANCELLED);
  }
  if (replaced->trackConsumer) {
    replaced->trackConsumer->publishDone(
        PublishDone{
            replaced->requestID,
            PublishDoneStatusCode::SUBSCRIPTION_ENDED,
            0,
            "replaced by a newer subscription"});
  }
}

void MoQSubscriptionForwarder::updateLargest(uint64_t group, uint64_t object) {
  AbsoluteLocation now{group, object};
  if (!largest_ || now > *largest_) {
    // Clear any outstanding NEW_GROUP_REQUEST once the upstream group advances.
    if (outstandingNewGroupRequest_.has_value() &&
        (!largest_ || group > largest_->group)) {
      outstandingNewGroupRequest_.reset();
    }
    largest_ = now;
  }
}

bool MoQSubscriptionForwarder::checkRange(const Subscriber& sub) {
  XCHECK(largest_);
  if (*largest_ < sub.range.start) {
    // future
    return false;
  }
  // TOOD: maybe sending publishDone here is too early for a relay.
  return !checkPastEnd(sub);
}

bool MoQSubscriptionForwarder::checkObjectRange(
    const Subscriber& sub,
    AbsoluteLocation location) {
  XCHECK(largest_);
  if (location < sub.range.start) {
    return false;
  }
  return !checkPastEnd(sub);
}

bool MoQSubscriptionForwarder::checkPastEnd(const Subscriber& sub) {
  XCHECK(largest_);
  if (*largest_ > sub.range.end) {
    XLOG(DBG4) << "removeSubscriber from checkPastEnd";
    removeSubscriber(
        sub.sessionId,
        PublishDone{
            sub.requestID,
            PublishDoneStatusCode::SUBSCRIPTION_ENDED,
            0, // filled in by session
            ""},
        "checkPastEnd");
    return true;
  }
  return false;
}

void MoQSubscriptionForwarder::removeSubscriberOnError(
    const Subscriber& sub,
    const MoQPublishError& err,
    const std::string& callsite) {
  XLOG(ERR) << "Removing subscriber after error in " << callsite
            << " err=" << err.what();
  removeSubscriber(
      sub.sessionId,
      PublishDone{
          sub.requestID,
          PublishDoneStatusCode::INTERNAL_ERROR,
          0, // filled in by session
          err.what()},
      callsite);
}

void MoQSubscriptionForwarder::handleSubgroupError(
    Subscriber& sub,
    const SubgroupIdentifier& subgroupId,
    const MoQPublishError& err,
    const std::string& callsite) {
  XLOG(DBG1) << "Handling subgroup error in " << callsite
             << " err=" << err.what() << " group=" << subgroupId.group
             << " subgroup=" << subgroupId.subgroup;

  if (isSoftError(err)) {
    // Per the SubgroupConsumer API contract, returning an error implicitly
    // resets the consumer, so no explicit reset() call is needed.
    if (sub.subgroups.erase(subgroupId) > 0) {
      sub.tombstonedSubgroups.insert(subgroupId);
      XLOG(DBG1) << "Tombstoned subgroup for subscriber";
    }
    // Nothing will close this subgroup now, so a draining subscriber waiting
    // only on it has to be retired here.
    if (sub.shouldRemove()) {
      removeSubscriber(sub.sessionId, std::nullopt, callsite);
    }
  } else {
    // Hard error - remove the entire subscription
    removeSubscriberOnError(sub, err, callsite);
  }
}

folly::Expected<folly::Unit, MoQPublishError>
MoQSubscriptionForwarder::setTrackAlias(TrackAlias) {
  return folly::unit;
}

folly::Expected<std::shared_ptr<SubgroupConsumer>, MoQPublishError>
MoQSubscriptionForwarder::beginSubgroup(
    uint64_t groupID,
    uint64_t subgroupID,
    Priority priority,
    BeginSubgroupOptions options) {
  return beginSubgroupImpl(
      groupID, subgroupID, priority, options, /*cacheInterest=*/false);
}

folly::Expected<
    std::shared_ptr<MoQSubscriptionForwarder::SubgroupForwarder>,
    MoQPublishError>
MoQSubscriptionForwarder::beginSubgroupWithCacheInterest(
    uint64_t groupID,
    uint64_t subgroupID,
    Priority priority,
    BeginSubgroupOptions options) {
  return beginSubgroupImpl(
      groupID, subgroupID, priority, options, /*cacheInterest=*/true);
}

folly::Expected<
    std::shared_ptr<MoQSubscriptionForwarder::SubgroupForwarder>,
    MoQPublishError>
MoQSubscriptionForwarder::beginSubgroupImpl(
    uint64_t groupID,
    uint64_t subgroupID,
    Priority priority,
    BeginSubgroupOptions options,
    bool cacheInterest) {
  OnEmptyGuard guard(this);
  updateLargest(groupID, 0);
  SubgroupIdentifier subgroupIdentifier({groupID, subgroupID});

  // Check if a SubgroupForwarder already exists for this (group, subgroup).
  // This can happen if a publisher opens multiple streams with the same
  // group/subgroup (e.g., after a network issue or client bug).
  // Reset any active downstream consumers and replace the forwarder.
  // If no consumers were active and no subscriber can reopen the subgroup,
  // return CANCELLED to propagate the signal back to the publisher.
  auto existingIt = subgroups_.find(subgroupIdentifier);
  if (existingIt != subgroups_.end()) {
    bool anyReset = false;
    bool anyReopenCandidate = false;
    forEachSubscriber([&](const std::shared_ptr<Subscriber>& sub) {
      auto it = sub->subgroups.find(subgroupIdentifier);
      if (it != sub->subgroups.end()) {
        it->second->reset(ResetStreamErrorCode::CANCELLED);
        sub->subgroups.erase(it);
        anyReset = true;
        if (sub->shouldRemove()) {
          removeSubscriber(
              sub->sessionId, std::nullopt, "beginSubgroup duplicate");
        }
      } else if (
          !sub->isDraining() &&
          !sub->tombstonedSubgroups.count(subgroupIdentifier) &&
          sub->trackConsumer && sub->range.start.group <= groupID &&
          !checkPastEnd(*sub) && sub->checkShouldForward()) {
        anyReopenCandidate = true;
      }
    });
    existingIt->second->detach();
    subgroups_.erase(existingIt);
    // Both returns below skip the forwarding loop, so each has to ask for
    // onEmpty itself.
    if (!anyReset && !anyReopenCandidate && !cacheInterest) {
      XLOG(WARN) << "beginSubgroup: duplicate group=" << groupID
                 << " subgroup=" << subgroupID
                 << " - no active consumers, returning CANCELLED";
      checkAndFireOnEmpty();
      return folly::makeUnexpected(MoQPublishError(
          MoQPublishError::CANCELLED,
          "duplicate subgroup, no active consumers"));
    }
    if (subscribers_.empty()) {
      checkAndFireOnEmpty();
      return folly::makeUnexpected(MoQPublishError(
          MoQPublishError::CANCELLED, "duplicate subgroup, no subscribers"));
    }
    XLOG(WARN) << "beginSubgroup: duplicate group=" << groupID
               << " subgroup=" << subgroupID << " - resetting active consumers";
  }

  // No subscriber can join or take a new subgroup after publishDone.
  if (draining_ && !cacheInterest) {
    checkAndFireOnEmpty();
    return folly::makeUnexpected(MoQPublishError(
        MoQPublishError::CANCELLED, "subgroup begun after publishDone"));
  }

  auto subgroupForwarder = std::make_shared<SubgroupForwarder>(
      *this, groupID, subgroupID, priority, options);
  subgroupForwarder->setCacheInterest(cacheInterest);
  // The header only authorizes a stream for a subscriber whose filter admits
  // every object of the group. Others open one lazily at the first object
  // their filter admits.
  const AbsoluteLocation groupStart{groupID, 0};
  auto res = forEachSubscriber([&](const std::shared_ptr<Subscriber>& sub) {
    if (sub->isDraining() || groupStart < sub->range.start ||
        !checkRange(*sub) || !sub->checkShouldForward()) {
      return;
    }
    // Skip if tombstoned - subscriber already sent stop_sending for this
    // subgroup and should not receive it again.
    if (sub->subgroups.count(subgroupIdentifier) ||
        sub->tombstonedSubgroups.count(subgroupIdentifier)) {
      return;
    }
    auto sgRes = sub->trackConsumer->beginSubgroup(
        groupID, subgroupID, priority, options);
    if (sgRes.hasError()) {
      removeSubscriberOnError(*sub, sgRes.error(), "beginSubgroup");
    } else {
      XCHECK(sgRes.value());
      sub->subgroups[subgroupIdentifier] = sgRes.value();
    }
  });
  if (res.hasError()) {
    return folly::makeUnexpected(res.error());
  }
  subgroups_.emplace(subgroupIdentifier, subgroupForwarder);
  return subgroupForwarder;
}

folly::Expected<folly::SemiFuture<folly::Unit>, MoQPublishError>
MoQSubscriptionForwarder::awaitStreamCredit() {
  return folly::makeSemiFuture();
}

folly::Expected<folly::Unit, MoQPublishError>
MoQSubscriptionForwarder::objectStream(
    const ObjectHeader& header,
    Payload payload,
    bool lastInGroup) {
  OnEmptyGuard guard(this);
  updateLargest(header.group, header.id);
  const AbsoluteLocation location{header.group, header.id};
  return forEachSubscriber([&](const std::shared_ptr<Subscriber>& sub) {
    if (sub->isDraining() || !checkObjectRange(*sub, location) ||
        !sub->checkShouldForward()) {
      return;
    }
    sub->trackConsumer->objectStream(header, maybeClone(payload), lastInGroup)
        .onError([this, sub](const auto& err) {
          removeSubscriberOnError(*sub, err, "objectStream");
        });
  });
}

folly::Expected<folly::Unit, MoQPublishError>
MoQSubscriptionForwarder::datagram(
    const ObjectHeader& header,
    Payload payload,
    bool lastInGroup) {
  OnEmptyGuard guard(this);
  updateLargest(header.group, header.id);
  const AbsoluteLocation location{header.group, header.id};
  return forEachSubscriber([&](const std::shared_ptr<Subscriber>& sub) {
    if (sub->isDraining() || !checkObjectRange(*sub, location) ||
        !sub->checkShouldForward()) {
      return;
    }
    sub->trackConsumer->datagram(header, maybeClone(payload), lastInGroup)
        .onError([this, sub](const auto& err) {
          removeSubscriberOnError(*sub, err, "datagram");
        });
  });
}

folly::Expected<folly::Unit, MoQPublishError>
MoQSubscriptionForwarder::publishDone(PublishDone pubDone) {
  XLOG(DBG1) << __func__ << " pubDone reason=" << pubDone.reasonPhrase;
  OnEmptyGuard guard(this);
  draining_ = true;
  // Signal source termination before draining subscribers, so any owning
  // registry can release this forwarder (identity-scoped via the pointer).
  auto notifySource = [this] {
    if (callback_) {
      callback_->onPublishDone(this);
    }
  };
  if (deferPublishDone_ && !subgroups_.empty()) {
    pendingPublishDone_ = std::move(pubDone);
    notifySource();
    return folly::unit;
  }
  notifySource();
  drainSubscribers(pubDone);
  return folly::unit;
}

void MoQSubscriptionForwarder::drainSubscribers(const PublishDone& pubDone) {
  forEachSubscriber([&](const std::shared_ptr<Subscriber>& sub) {
    drainSubscriber(
        sub->sessionId,
        PublishDone{
            sub->requestID,
            pubDone.statusCode,
            0, // filled in by session
            pubDone.reasonPhrase},
        "publishDone");
  });
}

void MoQSubscriptionForwarder::addForwardingSubscriber() {
  if (forwardingSubscribers_++ == 0 && callback_) {
    fireForwardChanged(true);
  }
}

void MoQSubscriptionForwarder::addForwardingSubscriber(Subscriber& subscriber) {
  // Marked before the resume fires, because the callback can apply its reply
  // before it returns.
  subscriber.awaitingResume = true;
  addForwardingSubscriber();
  subscriber.awaitingResume = !pendingResumes_.empty();
}

MoQSubscriptionForwarder::LargestPromise
MoQSubscriptionForwarder::addPendingLargest() {
  auto state = std::make_shared<LargestPromise::State>();
  pendingResumes_.push_back({.reply = state, .largestBeforeResume = largest_});
  return LargestPromise(std::move(state));
}

void MoQSubscriptionForwarder::fireForwardChanged(bool forward) {
  LargestPromise largest;
  if (forward) {
    largest = addPendingLargest();
  }
  callback_->forwardChanged(this, forward, std::move(largest));
}

void MoQSubscriptionForwarder::applyFulfilledLargest() {
  std::optional<AbsoluteLocation> replyLargest;
  auto applied = std::erase_if(pendingResumes_, [&](const auto& pending) {
    if (!pending.reply->isFulfilled()) {
      return false;
    }
    if (auto largest = pending.reply->getSemiFuture().value()) {
      // Upstream's locations went backwards, for example after the publisher
      // restarted.
      if (pending.largestBeforeResume &&
          *largest < *pending.largestBeforeResume) {
        XLOG(WARN) << "Resume of " << fullTrackName_ << " reported Largest "
                   << *largest << ", below " << *pending.largestBeforeResume
                   << " from before the pause";
      }
      updateLargest(largest->group, largest->object);
      replyLargest = std::max(replyLargest.value_or(*largest), *largest);
    }
    return true;
  });
  if (applied == 0) {
    return;
  }
  // A waiter's joining FETCH ends at the later of where it joined and the
  // replies' Largest. Objects past that point reach it live.
  bool batchDone = pendingResumes_.empty();
  for (auto& [_, subscriber] : subscribers_) {
    if (!subscriber->awaitingResume) {
      continue;
    }
    if (replyLargest && subscriber->shouldForward) {
      auto& joined = subscriber->joiningLocation;
      joined = joined ? std::max(*joined, *replyLargest) : *replyLargest;
    }
    subscriber->awaitingResume = !batchDone;
  }
}

std::optional<folly::SemiFuture<folly::Unit>>
MoQSubscriptionForwarder::joiningLocationReady(const Subscriber& subscriber) {
  applyFulfilledLargest();
  if (!subscriber.awaitingResume) {
    return std::nullopt;
  }
  return pendingResumesReady();
}

std::optional<folly::SemiFuture<folly::Unit>>
MoQSubscriptionForwarder::largestReady() {
  applyFulfilledLargest();
  return pendingResumesReady();
}

std::optional<folly::SemiFuture<folly::Unit>>
MoQSubscriptionForwarder::pendingResumesReady() {
  if (pendingResumes_.empty()) {
    return std::nullopt;
  }
  // Wait for all of them. The newest one can complete empty.
  std::vector<folly::SemiFuture<folly::Unit>> ready;
  ready.reserve(pendingResumes_.size());
  for (const auto& pending : pendingResumes_) {
    ready.push_back(pending.reply->getSemiFuture().unit());
  }
  return folly::collectAll(std::move(ready)).unit();
}

void MoQSubscriptionForwarder::removeForwardingSubscriber() {
  if (--forwardingSubscribers_ == 0 && callback_) {
    fireForwardChanged(false);
  }
}

void MoQSubscriptionForwarder::tryProcessNewGroupRequest(
    const Parameters& params,
    bool fire) {
  auto value =
      getFirstIntParam(params, TrackRequestParamKey::NEW_GROUP_REQUEST);
  if (!value.has_value()) {
    return;
  }
  // the track must support dynamic groups.
  if (!getPublisherDynamicGroups(extensions_).value_or(false)) {
    return;
  }
  applyFulfilledLargest();
  // non-zero value <= LargestGroup means the new group is already
  // available — do not send upstream.
  if (*value != 0 && largest_.has_value() && *value <= largest_->group) {
    return;
  }
  // already have an outstanding request with >= value.
  if (outstandingNewGroupRequest_.has_value() &&
      *outstandingNewGroupRequest_ >= *value) {
    return;
  }
  outstandingNewGroupRequest_ = *value;
  if (fire && callback_) {
    callback_->newGroupRequested(this, *value);
  }
}

Payload MoQSubscriptionForwarder::maybeClone(const Payload& payload) {
  return payload ? payload->clone() : nullptr;
}

// MoQSubscriptionForwarder::Subscriber implementation

MoQSubscriptionForwarder::Subscriber::Subscriber(
    MoQSubscriptionForwarder& f,
    SubscribeOk ok,
    SessionId sessId,
    RequestID sid,
    SubscribeRange r,
    std::shared_ptr<TrackConsumer> tc,
    bool shouldForwardIn)
    : SubscriptionHandle(std::move(ok)),
      sessionId(sessId),
      requestID(sid),
      range(r),
      trackConsumer(std::move(tc)),
      forwarder(&f),
      shouldForward(shouldForwardIn) {
  if (shouldForward) {
    joiningLocation = subscribeOk_->largest;
  }
}

void MoQSubscriptionForwarder::Subscriber::setPublisherGroupOrder(
    GroupOrder pubGroupOrder) {
  subscribeOk_->groupOrder =
      MoQSession::resolveGroupOrder(pubGroupOrder, groupOrder);
}

void MoQSubscriptionForwarder::Subscriber::updateLargest(
    AbsoluteLocation largest) {
  subscribeOk_->largest = largest;
  if (shouldForward) {
    joiningLocation = largest;
  }
  resolveStart(largest);
}

void MoQSubscriptionForwarder::Subscriber::resolveStart(
    std::optional<AbsoluteLocation> largest) {
  // Such a filter is open-ended, so the later start cannot pass the end.
  if (filter.needsLargest()) {
    range.start = toSubscribeRange(filter, largest).start;
  }
}

void MoQSubscriptionForwarder::Subscriber::setExtensions(
    Extensions extensions) {
  subscribeOk_->extensions = std::move(extensions);
  auto publisherGroupOrder = getPublisherGroupOrder(*subscribeOk_);
  if (publisherGroupOrder) {
    subscribeOk_->groupOrder =
        MoQSession::resolveGroupOrder(*publisherGroupOrder, groupOrder);
  }
}

PublishRequest MoQSubscriptionForwarder::Subscriber::getPublishRequest() const {
  return PublishRequest{
      RequestID(0),
      forwarder->fullTrackName(),
      TrackAlias(0),
      forwarder->groupOrder(),
      forwarder->largest(),
      shouldForward,
      forwarder->extensions()};
}

void MoQSubscriptionForwarder::Subscriber::setParam(
    const TrackRequestParameter& param) {
  for (size_t i = 0; i < subscribeOk_->params.size(); i++) {
    const auto& existingParam = subscribeOk_->params.at(i);
    if (existingParam.key == param.key) {
      subscribeOk_->params.modifyParam(
          i, param.asString, param.asUint64, param.asAuthToken);
      return;
    }
  }
  auto result = subscribeOk_->params.insertParam(param);
  if (result.hasError()) {
    XLOG(ERR) << "setParam: param not allowed for SubscribeOk, key="
              << param.key;
  }
}

void MoQSubscriptionForwarder::Subscriber::updateForwardState(bool newForward) {
  XCHECK(forwarder);
  auto wasForwarding = shouldForward;
  shouldForward = newForward;
  if (shouldForward && !wasForwarding) {
    // The joining FETCH covers objects published while paused.
    joiningLocation = forwarder->largest();
    forwarder->addForwardingSubscriber(*this);
  } else if (wasForwarding && !shouldForward) {
    forwarder->removeForwardingSubscriber();
  }
}

void MoQSubscriptionForwarder::Subscriber::onPublishOk(const PublishOk& pubOk) {
  if (!forwarder) {
    return;
  }
  // PUBLISH-served subscriptions carry the real id only after PUBLISH_OK; a
  // later joining fetch matches against it in resolveJoiningFetch.
  requestID = pubOk.requestID;
  if (!pubOk.params.isParamAllowed(TrackRequestParamKey::FORWARD)) {
    return;
  }
  range = toSubscribeRange(pubOk.filter, forwarder->largest());
  filter = pubOk.filter;

  updateForwardState(pubOk.forward);

  // Handle NEW_GROUP_REQUEST forwarding if present
  forwarder->tryProcessNewGroupRequest(pubOk.params);
}

folly::coro::movable_task<folly::Expected<RequestOk, RequestError>>
MoQSubscriptionForwarder::Subscriber::requestUpdate(
    RequestUpdate requestUpdate) {
  // Validation:
  // - Start location can be updated
  // - End location can increase or decrease
  // - For bounded subscriptions (endGroup > 0), end must be >= start
  // - Forward state is optional and only updated if explicitly provided
  // - A New Group can be requested

  // The filter replaces the old one. A relative or Next Object start resolves
  // against Largest Object like a SUBSCRIBE; an absolute start can be below
  // Largest Object. A rejected update leaves the range as it was.
  if (requestUpdate.filter) {
    auto newRange = toSubscribeRange(
        *requestUpdate.filter, forwarder ? forwarder->largest() : std::nullopt);
    if (auto start = requestUpdate.filter->absoluteStartLocation()) {
      newRange.start = *start;
    }
    if (newRange.start > newRange.end) {
      XLOG(ERR) << "Invalid requestUpdate: end Location " << newRange.end
                << " is less than start " << newRange.start;
      co_return folly::makeUnexpected(RequestError(
          requestUpdate.requestID,
          RequestErrorCode::INVALID_RANGE,
          "End Location is less than start"));
    }
    range = newRange;
    filter = *requestUpdate.filter;
  }
  if (requestUpdate.priority) {
    priority = *requestUpdate.priority;
  }

  RequestOk ok{
      .requestID = requestUpdate.requestID,
      .requestSpecificParams = {},
      .trackProperties = {}};
  if (!forwarder) {
    co_return ok;
  }
  bool forwards = requestUpdate.forward.value_or(false);
  bool resumes = forwards && !shouldForward;
  // Only update forward state if explicitly provided
  if (requestUpdate.forward.has_value()) {
    updateForwardState(*requestUpdate.forward);
    // A subscriber can ask for a refused subgroup again while it is still
    // forwarding, so the clear cannot wait for a false->true flip.
    if (shouldForward) {
      tombstonedSubgroups.clear();
    }
  }
  // Only update new group request if provided
  forwarder->tryProcessNewGroupRequest(requestUpdate.params);

  // A later update can replace these during the wait.
  auto fillFilter = filter;
  auto fillPriority = priority;
  // When this subscriber resumes, the gap ends at joiningLocation once the
  // replies are applied. Otherwise it ends at largest(). The OK's Largest, a
  // fill and any filter change resolve there.
  bool resolvesLargest = forwards || requestUpdate.fill || requestUpdate.filter;
  bool joining = shouldForward && (resumes || awaitingResume);
  if (joining && resolvesLargest) {
    while (forwarder) {
      auto ready = forwarder->joiningLocationReady(*this);
      if (!ready) {
        break;
      }
      co_await std::move(*ready);
    }
  } else if (resolvesLargest) {
    if (auto ready = forwarder->largestReady()) {
      co_await std::move(*ready);
    }
  }
  std::optional<AbsoluteLocation> largest;
  if (forwarder) {
    largest = joining && shouldForward ? joiningLocation : forwarder->largest();
    if (requestUpdate.filter) {
      resolveStart(largest);
    }
  }
  // Every REQUEST_UPDATE_OK carries the Largest Object once the track has
  // one. A forward update during a resume reports the end of the gap it can
  // fetch. Others report the forwarder's, which joiningLocation lags.
  auto okLargest = joining && forwards && shouldForward && joiningLocation
      ? joiningLocation
      : (forwarder ? forwarder->largest() : std::nullopt);
  if (okLargest) {
    ok.requestSpecificParams.emplace_back(
        folly::to_underlying(TrackRequestParamKey::LARGEST_OBJECT), *okLargest);
  }
  // After the wait, so a fill resolves against the source's Largest.
  if (requestUpdate.fill && forwarder) {
    requestFill(
        requestUpdate.requestID,
        *requestUpdate.fill,
        largest,
        fillFilter,
        fillPriority);
  }
  co_return ok;
}

void MoQSubscriptionForwarder::Subscriber::requestFill(
    RequestID fillRequestID,
    const FillParameters& fill,
    std::optional<AbsoluteLocation> largest,
    const LocationFilter& fillFilter,
    uint8_t fillPriority) {
  if (!forwarder || !forwarder->callback_ || !trackConsumer) {
    return;
  }
  auto fetch = makeFillFetch(
      forwarder->fullTrackName(),
      fillRequestID,
      fillFilter,
      fill,
      largest,
      fillPriority,
      params);
  if (!fetch) {
    return;
  }
  forwarder->callback_->fillRequested(
      forwarder, trackConsumer, std::move(*fetch));
}

void MoQSubscriptionForwarder::Subscriber::unsubscribe(
    ResetStreamErrorCode /*code*/) {
  XLOG(DBG4) << "unsubscribe sess=" << this;
  if (!forwarder) {
    return;
  }
  auto it = forwarder->subscribers_.find(sessionId);
  if (it != forwarder->subscribers_.end() && it->second.get() == this) {
    forwarder->removeSubscriberIt(it, std::nullopt, "unsubscribe");
  }
}

bool MoQSubscriptionForwarder::Subscriber::checkShouldForward() {
  if (!shouldForward) {
    XLOG(DBG6) << "shouldForward is false of requestID " << requestID;
  }
  return shouldForward;
}

// MoQSubscriptionForwarder::SubgroupForwarder implementation

MoQSubscriptionForwarder::SubgroupForwarder::SubgroupForwarder(
    MoQSubscriptionForwarder& forwarder,
    uint64_t group,
    uint64_t subgroup,
    Priority priority,
    TrackConsumer::BeginSubgroupOptions options)
    : forwarder_(&forwarder),
      identifier_{group, subgroup},
      priority_(priority),
      options_(options) {}

void MoQSubscriptionForwarder::SubgroupForwarder::detach() {
  // Reset still-open subgroup consumers while subscribers are reachable: once
  // forwarder_ is null, forEachSubscriberSubgroup bails and a later reset() is
  // lost, leaving the consumer without its required terminal.
  if (forwarder_) {
    forwarder_->forEachSubscriber([&](const std::shared_ptr<Subscriber>& sub) {
      auto it = sub->subgroups.find(identifier_);
      if (it != sub->subgroups.end()) {
        it->second->reset(ResetStreamErrorCode::SESSION_CLOSED);
      }
    });
  }
  forwarder_ = nullptr;
}

void MoQSubscriptionForwarder::SubgroupForwarder::updateLargest(
    uint64_t group,
    uint64_t object) {
  if (forwarder_) {
    forwarder_->updateLargest(group, object);
  }
}

bool MoQSubscriptionForwarder::SubgroupForwarder::startsWithFirstObject(
    uint64_t objectID) {
  if (!options_.beginsWithFirstObject) {
    return false;
  }
  if (!firstObjectId_) {
    firstObjectId_ = objectID;
  }
  return objectID == *firstObjectId_;
}

TrackConsumer::BeginSubgroupOptions
MoQSubscriptionForwarder::SubgroupForwarder::optionsForNewSubgroup(
    uint64_t objectID) {
  auto options = options_;
  options.beginsWithFirstObject = startsWithFirstObject(objectID);
  if (options.subgroupIDFormat == SubgroupIDFormat::FirstObject &&
      objectID != identifier_.subgroup) {
    // The peer derives the subgroup ID from whatever object opens the stream,
    // so this encoding only holds when that object's ID is the subgroup ID.
    // Note this is a property of the encoding, not of beginsWithFirstObject.
    options.subgroupIDFormat = SubgroupIDFormat::Present;
  }
  return options;
}

void MoQSubscriptionForwarder::SubgroupForwarder::closeSubgroupForSubscriber(
    const std::shared_ptr<Subscriber>& sub,
    const std::string& callsite) {
  if (!sub->forwarder) {
    // Already retired, e.g. by a soft error earlier in this same fn call.
    return;
  }
  sub->subgroups.erase(identifier_);
  // The subgroup is finished, so its tombstone has nothing left to suppress.
  sub->tombstonedSubgroups.erase(identifier_);
  // If this subscriber is draining and this was the last subgroup, remove it
  if (sub->shouldRemove()) {
    forwarder_->removeSubscriber(sub->sessionId, std::nullopt, callsite);
  }
}

folly::Expected<folly::Unit, MoQPublishError>
MoQSubscriptionForwarder::SubgroupForwarder::removeSubgroupAndCheckEmpty() {
  if (!forwarder_) {
    return folly::unit;
  }
  auto* forwarder = forwarder_;
  // Must detach before erasing: checkAndFireOnEmpty() can destroy the forwarder
  // via onEmpty(), and ~MoQSubscriptionForwarder only detaches subgroups still
  // in the map.
  detach();
  forwarder->subgroups_.erase(identifier_);
  forwarder->checkAndFireOnEmpty();
  return folly::unit;
}

template <typename T>
folly::Expected<T, MoQPublishError>
MoQSubscriptionForwarder::SubgroupForwarder::cleanupOnError(
    const folly::Expected<T, MoQPublishError>& result) {
  if (result.hasError()) {
    XLOG(DBG1) << "Removing subgroup after error: " << result.error().what();
    removeSubgroupAndCheckEmpty();
  }
  return result;
}

folly::Expected<folly::Unit, MoQPublishError>
MoQSubscriptionForwarder::SubgroupForwarder::object(
    uint64_t objectID,
    Payload payload,
    Extensions extensions,
    bool finSubgroup) {
  OnEmptyGuard guard(forwarder_);
  if (currentObjectLength_) {
    return folly::makeUnexpected(MoQPublishError(
        MoQPublishError::API_ERROR, "Still publishing previous object"));
  }
  updateLargest(identifier_.group, objectID);
  lastObjectId_ = objectID;
  const auto newSubgroupOptions = optionsForNewSubgroup(objectID);
  auto res = forEachSubscriberSubgroup(
      [&](const std::shared_ptr<Subscriber>& sub,
          const std::shared_ptr<SubgroupConsumer>& subgroupConsumer) {
        subgroupConsumer
            ->object(objectID, maybeClone(payload), extensions, finSubgroup)
            .onError([this, sub](const auto& err) {
              forwarder_->handleSubgroupError(
                  *sub, identifier_, err, "SubgroupForwarder::object");
            });
        if (finSubgroup) {
          closeSubgroupForSubscriber(sub, "SubgroupForwarder::object");
        }
      },
      objectID,
      "SubgroupForwarder::object",
      newSubgroupOptions);
  if (finSubgroup) {
    return removeSubgroupAndCheckEmpty();
  }
  // Data operation - propagate CANCELLED if no subscribers
  return cleanupOnError(res);
}

folly::Expected<folly::Unit, MoQPublishError>
MoQSubscriptionForwarder::SubgroupForwarder::beginObject(
    uint64_t objectID,
    uint64_t length,
    Payload initialPayload,
    Extensions extensions) {
  // TODO: use a shared class for object publish state validation
  OnEmptyGuard guard(forwarder_);
  updateLargest(identifier_.group, objectID);
  if (currentObjectLength_) {
    return folly::makeUnexpected(MoQPublishError(
        MoQPublishError::API_ERROR, "Still publishing previous object"));
  }
  auto payloadLength =
      (initialPayload) ? initialPayload->computeChainDataLength() : 0;
  if (length > payloadLength) {
    currentObjectLength_ = length - payloadLength;
  }
  lastObjectId_ = objectID;
  const auto newSubgroupOptions = optionsForNewSubgroup(objectID);
  return cleanupOnError(forEachSubscriberSubgroup(
      [&](const std::shared_ptr<Subscriber>& sub,
          const std::shared_ptr<SubgroupConsumer>& subgroupConsumer) {
        subgroupConsumer
            ->beginObject(
                objectID, length, maybeClone(initialPayload), extensions)
            .onError([this, sub](const auto& err) {
              forwarder_->handleSubgroupError(
                  *sub, identifier_, err, "SubgroupForwarder::beginObject");
            });
      },
      objectID,
      "SubgroupForwarder::beginObject",
      newSubgroupOptions));
}

folly::Expected<folly::Unit, MoQPublishError>
MoQSubscriptionForwarder::SubgroupForwarder::endOfGroup(
    uint64_t endOfGroupObjectID) {
  OnEmptyGuard guard(forwarder_);
  if (currentObjectLength_) {
    return folly::makeUnexpected(MoQPublishError(
        MoQPublishError::API_ERROR, "Still publishing previous object"));
  }
  updateLargest(identifier_.group, endOfGroupObjectID);
  lastObjectId_ = endOfGroupObjectID;
  const auto newSubgroupOptions = optionsForNewSubgroup(endOfGroupObjectID);
  forEachSubscriberSubgroup(
      [&](const std::shared_ptr<Subscriber>& sub,
          const std::shared_ptr<SubgroupConsumer>& subgroupConsumer) {
        subgroupConsumer->endOfGroup(endOfGroupObjectID)
            .onError([this, sub](const auto& err) {
              forwarder_->handleSubgroupError(
                  *sub, identifier_, err, "SubgroupForwarder::endOfGroup");
            });
        closeSubgroupForSubscriber(sub, "SubgroupForwarder::endOfGroup");
      },
      endOfGroupObjectID,
      "SubgroupForwarder::endOfGroup",
      newSubgroupOptions);
  // Cleanup operation - succeed even with no subscribers
  return removeSubgroupAndCheckEmpty();
}

folly::Expected<folly::Unit, MoQPublishError>
MoQSubscriptionForwarder::SubgroupForwarder::endOfTrackAndGroup(
    uint64_t endOfTrackObjectID) {
  OnEmptyGuard guard(forwarder_);
  if (currentObjectLength_) {
    return folly::makeUnexpected(MoQPublishError(
        MoQPublishError::API_ERROR, "Still publishing previous object"));
  }
  updateLargest(identifier_.group, endOfTrackObjectID);
  lastObjectId_ = endOfTrackObjectID;
  const auto newSubgroupOptions = optionsForNewSubgroup(endOfTrackObjectID);
  forEachSubscriberSubgroup(
      [&](const std::shared_ptr<Subscriber>& sub,
          const std::shared_ptr<SubgroupConsumer>& subgroupConsumer) {
        subgroupConsumer->endOfTrackAndGroup(endOfTrackObjectID)
            .onError([this, sub](const auto& err) {
              forwarder_->handleSubgroupError(
                  *sub,
                  identifier_,
                  err,
                  "SubgroupForwarder::endOfTrackAndGroup");
            });
        closeSubgroupForSubscriber(
            sub, "SubgroupForwarder::endOfTrackAndGroup");
      },
      endOfTrackObjectID,
      "SubgroupForwarder::endOfTrackAndGroup",
      newSubgroupOptions);
  // Cleanup operation - succeed even with no subscribers
  return removeSubgroupAndCheckEmpty();
}

folly::Expected<folly::Unit, MoQPublishError>
MoQSubscriptionForwarder::SubgroupForwarder::endOfSubgroup() {
  OnEmptyGuard guard(forwarder_);
  if (currentObjectLength_) {
    return folly::makeUnexpected(MoQPublishError(
        MoQPublishError::API_ERROR, "Still publishing previous object"));
  }
  forEachSubscriberSubgroup(
      [&](const std::shared_ptr<Subscriber>& sub,
          const std::shared_ptr<SubgroupConsumer>& subgroupConsumer) {
        subgroupConsumer->endOfSubgroup().onError([this, sub](const auto& err) {
          forwarder_->handleSubgroupError(
              *sub, identifier_, err, "SubgroupForwarder::endOfSubgroup");
        });
        closeSubgroupForSubscriber(sub, "SubgroupForwarder::endOfSubgroup");
      },
      /*newObjectID=*/std::nullopt,
      "endOfSubgroup");
  // Cleanup operation - succeed even with no subscribers
  return removeSubgroupAndCheckEmpty();
}

void MoQSubscriptionForwarder::SubgroupForwarder::reset(
    ResetStreamErrorCode error) {
  OnEmptyGuard guard(forwarder_);
  forEachSubscriberSubgroup(
      [&](const std::shared_ptr<Subscriber>& sub,
          const std::shared_ptr<SubgroupConsumer>& subgroupConsumer) {
        subgroupConsumer->reset(error);
        closeSubgroupForSubscriber(sub, "SubgroupForwarder::reset");
      },
      /*newObjectID=*/std::nullopt);
  removeSubgroupAndCheckEmpty();
}

folly::Expected<ObjectPublishStatus, MoQPublishError>
MoQSubscriptionForwarder::SubgroupForwarder::objectPayload(
    Payload payload,
    bool finSubgroup) {
  OnEmptyGuard guard(forwarder_);
  if (!currentObjectLength_) {
    return folly::makeUnexpected(MoQPublishError(
        MoQPublishError::API_ERROR, "Haven't started publishing object"));
  }
  auto payloadLength = (payload) ? payload->computeChainDataLength() : 0;
  if (payloadLength > *currentObjectLength_) {
    return folly::makeUnexpected(
        MoQPublishError(MoQPublishError::API_ERROR, "Payload exceeded length"));
  }
  *currentObjectLength_ -= payloadLength;
  auto res = forEachSubscriberSubgroup(
      [&](const std::shared_ptr<Subscriber>& sub,
          const std::shared_ptr<SubgroupConsumer>& subgroupConsumer) {
        XCHECK(subgroupConsumer);
        subgroupConsumer->objectPayload(maybeClone(payload), finSubgroup)
            .onError([this, sub](const auto& err) {
              forwarder_->handleSubgroupError(
                  *sub, identifier_, err, "SubgroupForwarder::objectPayload");
            });
        if (finSubgroup) {
          closeSubgroupForSubscriber(sub, "SubgroupForwarder::objectPayload");
        }
      },
      /*newObjectID=*/std::nullopt);
  // Check if object is complete and subgroup should be closed
  if (*currentObjectLength_ == 0) {
    currentObjectLength_.reset();
    if (finSubgroup) {
      removeSubgroupAndCheckEmpty();
      return ObjectPublishStatus::DONE;
    }
    // Data operation - propagate CANCELLED if no subscribers
    auto cleanupRes = cleanupOnError(res);
    if (cleanupRes.hasError()) {
      return folly::makeUnexpected(cleanupRes.error());
    }
    return ObjectPublishStatus::DONE;
  }

  // Data operation, propagate CANCELLED if no subscribers
  auto cleanupRes = cleanupOnError(res);
  if (cleanupRes.hasError()) {
    return folly::makeUnexpected(cleanupRes.error());
  }
  return ObjectPublishStatus::IN_PROGRESS;
}

} // namespace moxygen
