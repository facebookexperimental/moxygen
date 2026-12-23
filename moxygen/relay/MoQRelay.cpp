/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "moxygen/relay/MoQRelay.h"
#include <folly/logging/xlog.h>
#include "moxygen/FillFetch.h"
#include "moxygen/MoQFilters.h"
#include "moxygen/MoQFramer.h"
#include "moxygen/MoQTrackProperties.h"

#include <deque>

namespace {
constexpr uint8_t kDefaultUpstreamPriority = 128;

std::optional<moxygen::TrackRequestParameters> makeSubscribeTracksSettings(
    const moxygen::SubscribeTracks& subscribeTracks,
    uint64_t version) {
  if (moxygen::getDraftMajorVersion(version) < 22) {
    return std::nullopt;
  }
  moxygen::TrackRequestParameters result{moxygen::FrameType::PUBLISH};
  result.setMajorVersion(moxygen::getDraftMajorVersion(version));
  for (const auto& param : subscribeTracks.params) {
    if (moxygen::isPublishSubscriptionParameter(
            static_cast<moxygen::TrackRequestParamKey>(param.key))) {
      auto insertResult = result.insertParam(param);
      XCHECK(insertResult.hasValue());
    }
  }
  return result;
}

void applySubscribeTracksSettings(
    moxygen::PublishRequest& publish,
    const moxygen::TrackRequestParameters& params) {
  for (const auto& param : params) {
    auto insertResult = publish.params.insertParam(param);
    XCHECK(insertResult.hasValue());
  }
}
} // namespace

namespace moxygen {

// Sends SUBSCRIBE_UPDATE to update forwarding state. Called from:
// - subscribeNamespace: forwarder was empty, new subscriber added
// (forward=true)
// - subscribe: first forwarding subscriber added (forward=true)
// - onEmpty: last subscriber left a publish subscription (forward=false)
// - forwardChanged: forwarding subscriber count changed
folly::coro::movable_task<void> MoQRelay::doSubscribeUpdate(
    std::shared_ptr<Publisher::SubscriptionHandle> handle,
    bool forward,
    MoQSubscriptionForwarder::LargestPromise largest,
    folly::Function<void(AbsoluteLocation)> onLargest) {
  auto updateRes = co_await handle->requestUpdate(
      {RequestID(0),
       handle->subscribeOk().requestID,
       LocationFilter::range(kLocationMin, {kLocationMax.group, 0}),
       kDefaultPriority,
       /*forward=*/forward});
  if (updateRes.hasError()) {
    XLOG(ERR) << "requestUpdate failed: " << updateRes.error().reasonPhrase;
    co_return;
  }
  for (const auto& param : updateRes->requestSpecificParams) {
    if (param.key ==
        folly::to_underlying(TrackRequestParamKey::LARGEST_OBJECT)) {
      if (onLargest && param.largestObject) {
        onLargest(*param.largestObject);
      }
      largest.complete(param.largestObject);
      break;
    }
  }
}

folly::coro::movable_task<void> MoQRelay::doPublishForwardUpdate(
    std::shared_ptr<Publisher::SubscriptionHandle> handle,
    bool forward) {
  RequestUpdate update;
  update.forward = forward;
  auto updateRes = co_await handle->requestUpdate(std::move(update));
  if (updateRes.hasError()) {
    XLOG(ERR) << "PUBLISH forward update failed: "
              << updateRes.error().reasonPhrase;
  }
}

// Sends a REQUEST_UPDATE that carries only the NEW_GROUP_REQUEST parameter.
folly::coro::movable_task<void> MoQRelay::doNewGroupRequestUpdate(
    std::shared_ptr<Publisher::SubscriptionHandle> handle,
    uint64_t newGroupRequestValue) {
  XLOG(DBG4) << "Sending NEW_GROUP_REQUEST update: " << newGroupRequestValue;
  RequestUpdate update;
  update.requestID = RequestID(0);
  update.existingRequestID = handle->subscribeOk().requestID;
  update.params.insertParam(Parameter(
      folly::to_underlying(TrackRequestParamKey::NEW_GROUP_REQUEST),
      newGroupRequestValue));
  auto updateRes = co_await handle->requestUpdate(std::move(update));
  if (updateRes.hasError()) {
    XLOG(ERR) << "NEW_GROUP_REQUEST update failed: "
              << updateRes.error().reasonPhrase;
  }
}

std::shared_ptr<MoQRelay::NamespaceNode> MoQRelay::findInTree(
    NamespaceNode& root,
    const TrackNamespace& ns,
    bool createMissingNodes,
    std::vector<std::pair<
        std::shared_ptr<MoQSession>,
        NamespaceNode::NamespaceSubscriberInfo>>* sessions) {
  std::shared_ptr<NamespaceNode> nodePtr(std::shared_ptr<void>(), &root);
  for (auto i = 0ul; i < ns.size(); i++) {
    if (sessions) {
      // Extract session pointers with their subscriber info from the map
      for (const auto& [session, info] : nodePtr->sessions) {
        sessions->emplace_back(session, info);
      }
    }
    auto& name = ns[i];
    auto it = nodePtr->children.find(name);
    if (it == nodePtr->children.end()) {
      if (createMissingNodes) {
        auto node = std::make_shared<NamespaceNode>(nodePtr.get());
        nodePtr->children.emplace(name, node);
        // Don't increment yet - only when content is actually added
        nodePtr = std::move(node);
      } else {
        XLOG(ERR) << "prefix not found in tree";
        return nullptr;
      }
    } else {
      nodePtr = it->second;
    }
  }
  return nodePtr;
}

bool MoQRelay::hasSessionInSubtree(
    const NamespaceNode& root,
    std::shared_ptr<MoQSession> session) const {
  std::vector<const NamespaceNode*> nodesToVisit{&root};
  while (!nodesToVisit.empty()) {
    const auto* node = nodesToVisit.back();
    nodesToVisit.pop_back();
    if (node->sessions.find(session) != node->sessions.end()) {
      return true;
    }
    for (const auto& [_, child] : node->children) {
      nodesToVisit.push_back(child.get());
    }
  }
  return false;
}

bool MoQRelay::hasOverlappingSubscription(
    const NamespaceNode& root,
    const TrackNamespace& prefix,
    std::shared_ptr<MoQSession> session) const {
  const NamespaceNode* node = &root;
  for (size_t i = 0; i < prefix.size(); i++) {
    // Nodes visited before the target prefix are strict ancestors.
    if (node->sessions.find(session) != node->sessions.end()) {
      return true;
    }
    auto it = node->children.find(prefix[i]);
    if (it == node->children.end()) {
      return false;
    }
    node = it->second.get();
  }

  // The target subtree covers exact-prefix and descendant registrations.
  return hasSessionInSubtree(*node, std::move(session));
}

folly::coro::movable_task<Subscriber::PublishNamespaceResult>
MoQRelay::publishNamespace(
    std::shared_ptr<MoQSession> session,
    PublishNamespace pubNs,
    std::shared_ptr<Subscriber::PublishNamespaceCallback> callback) {
  XLOG(DBG1) << __func__ << " ns=" << pubNs.trackNamespace;
  // check auth
  if (!pubNs.trackNamespace.startsWith(allowedNamespacePrefix_)) {
    co_return folly::makeUnexpected(
        PublishNamespaceError{
            pubNs.requestID,
            PublishNamespaceErrorCode::UNINTERESTED,
            "bad namespace"});
  }
  std::vector<std::pair<
      std::shared_ptr<MoQSession>,
      NamespaceNode::NamespaceSubscriberInfo>>
      sessions;
  auto nodePtr = findNamespaceNode(
      pubNs.trackNamespace, /*createMissingNodes=*/true, &sessions);

  // Log if there is already a session that has publishNamespace-d this track
  if (nodePtr->sourceSession) {
    XLOG(WARNING) << "PublishNamespace: Existing session ("
                  << nodePtr->sourceSession.get()
                  << ") has already published trackNamespace="
                  << pubNs.trackNamespace;
    // Since we don't fully support multiple publishers -- cancel the old
    // publishNamespace and remove ongoing subscriptions to this publisher
    // in that namespace.  Note: it could have publishNamespace-d a more
    // specific namespace which hasn't been overridden by the new publisher, but
    // for now we don't support that.
    if (nodePtr->publishNamespaceCallback) {
      nodePtr->publishNamespaceCallback->publishNamespaceCancel(
          ResetStreamErrorCode::CANCELLED);
      nodePtr->publishNamespaceCallback.reset();
    }
    for (auto it = subscriptions_.begin(); it != subscriptions_.end();) {
      // Check if the subscription's FullTrackName is in this namespace
      if (it->first.trackNamespace.startsWith(pubNs.trackNamespace) &&
          it->second.upstream == nodePtr->sourceSession) {
        XLOG(DBG4) << "Erasing subscription to " << it->first;
        it = subscriptions_.erase(it);
      } else {
        ++it;
      }
    }

    nodePtr->sourceSession.reset();
  }

  // TODO: store auth for forwarding on future SubscribeNamespace?
  // Include sessions that subscribed exactly this namespace as well.
  // findNamespaceNode(..., &sessions) collects subscribers attached to prefixes
  // along the path, but does not include this node's own sessions.
  for (const auto& [outSession, info] : nodePtr->sessions) {
    sessions.emplace_back(outSession, info);
  }

  bool wasEmpty = !nodePtr->hasLocalSessions();
  nodePtr->sourceSession = session;
  nodePtr->publishNamespaceCallback = std::move(callback);

  // If this is the first content added to this node, notify parent
  if (wasEmpty && nodePtr->parent_) {
    nodePtr->parent_->incrementActiveChildren();
  }
  for (auto& [outSession, info] : sessions) {
    if (outSession != session &&
        (info.options == SubscribeNamespaceOptions::NAMESPACE ||
         info.options == SubscribeNamespaceOptions::BOTH)) {
      if (info.namespacePublishHandle) {
        // Send NAMESPACE message on the bidi stream
        TrackNamespace suffix(
            std::vector<std::string>(
                pubNs.trackNamespace.trackNamespace.begin() +
                    info.trackNamespacePrefix.size(),
                pubNs.trackNamespace.trackNamespace.end()));
        info.namespacePublishHandle->namespaceMsg(suffix);
      }
    }
  }

  wakePendingRendezvousUnderNamespace(pubNs.trackNamespace);
  // The node is shared by every peer under this namespace, so hand back a
  // handle that remembers which peer it belongs to.
  co_return std::make_shared<PeerNamespaceHandle>(
      shared_from_this(),
      pubNs.trackNamespace,
      session->sessionId(),
      PublishNamespaceOk{
          .requestID = pubNs.requestID,
          .requestSpecificParams = {},
          .trackProperties = {}});
}

// NamespaceNode ref count management methods for pruning
void MoQRelay::NamespaceNode::incrementActiveChildren() {
  activeChildCount_++;
  // Propagate up if this was the first active child
  if (activeChildCount_ == 1 && parent_ && !hasLocalSessions()) {
    parent_->incrementActiveChildren();
  }
}

void MoQRelay::NamespaceNode::decrementActiveChildren() {
  XCHECK_GT(activeChildCount_, 0u);
  activeChildCount_--;
}

// Walk up the tree to find and prune the highest empty ancestor
void MoQRelay::NamespaceNode::tryPruneChild(const std::string& childKey) {
  auto it = children.find(childKey);
  if (it == children.end()) {
    return;
  }

  auto childNode = it->second.get();
  if (childNode->shouldKeep()) {
    return;
  }

  // Walk up the tree, decrementing counts, to find highest empty ancestor
  // Track the key to remove and the parent to remove it from
  std::string keyToRemove = childKey;
  NamespaceNode* parentOfNodeToRemove = this;
  NamespaceNode* current = this;

  while (current) {
    XCHECK_GT(current->activeChildCount_, 0u);
    current->activeChildCount_--;

    // If current still has content or children after decrement, stop walking
    // Remove keyToRemove from parentOfNodeToRemove
    if (current->hasLocalSessions() || current->activeChildCount_ > 0) {
      break;
    }

    // Current is now empty too - if it has a parent, continue walking up
    if (!current->parent_) {
      // We've reached root - can't remove root, so stop
      break;
    }

    // Current is empty and not root, so it becomes the new candidate for
    // removal Find the key for current in its parent's children map
    for (const auto& [key, node] : current->parent_->children) {
      if (node.get() == current) {
        keyToRemove = key;
        parentOfNodeToRemove = current->parent_;
        break;
      }
    }

    current = current->parent_;
  }

  // Remove the highest empty node from its parent
  XLOG(DBG1) << "Pruning empty subtree at: " << keyToRemove;
  parentOfNodeToRemove->children.erase(keyToRemove);
}

void MoQRelay::publishNamespaceDone(
    const TrackNamespace& trackNamespace,
    SessionId publisherId) {
  XLOG(DBG1) << __func__ << " ns=" << trackNamespace;
  // Node would be useful if there were back links
  auto nodePtr = findNamespaceNode(trackNamespace);
  if (!nodePtr) {
    // Node was already pruned, nothing to do, maybe app called pubNsDone twice?
    XLOG(DBG1) << "Node already pruned for ns=" << trackNamespace;
    return;
  }

  // Track if node had local content before modification
  bool hadLocalContent = nodePtr->hasLocalSessions();

  // Only allow publishNamespaceDone if there is an owner and the caller is that
  // owner
  if (nodePtr->sourceSession == nullptr ||
      nodePtr->sourceSession->sessionId() != publisherId) {
    XLOG(DBG1) << "Ignoring publishNamespaceDone for ns=" << trackNamespace
               << " (no owner or non-owner session)";
    return;
  }

  nodePtr->sourceSession = nullptr;
  nodePtr->publishNamespaceCallback.reset();

  // Notify downstream namespace subscribers
  std::vector<std::pair<
      std::shared_ptr<MoQSession>,
      NamespaceNode::NamespaceSubscriberInfo>>
      sessions;
  findNamespaceNode(trackNamespace, /*createMissingNodes=*/false, &sessions);
  // Also include sessions at the target node itself
  for (const auto& [sessionPtr, info] : nodePtr->sessions) {
    sessions.emplace_back(sessionPtr, info);
  }
  for (auto& [outSession, info] : sessions) {
    if (outSession->sessionId() != publisherId &&
        (info.options == SubscribeNamespaceOptions::NAMESPACE ||
         info.options == SubscribeNamespaceOptions::BOTH)) {
      // Send NAMESPACE_DONE on the bidi stream.
      if (info.namespacePublishHandle) {
        TrackNamespace suffix(
            std::vector<std::string>(
                trackNamespace.trackNamespace.begin() +
                    info.trackNamespacePrefix.size(),
                trackNamespace.trackNamespace.end()));
        info.namespacePublishHandle->namespaceDoneMsg(suffix);
      }
    }
  }

  // Prune if node became empty and has a parent
  if (hadLocalContent && !nodePtr->shouldKeep() && nodePtr->parent_ &&
      !trackNamespace.trackNamespace.empty()) {
    nodePtr->parent_->tryPruneChild(trackNamespace.trackNamespace.back());
  }
}

void MoQRelay::onPublishDoneImpl(const FullTrackName& ftn) {
  XLOG(DBG1) << __func__ << " ftn=" << ftn;

  auto it = subscriptions_.find(ftn);
  if (it != subscriptions_.end()) {
    if (it->second.isPublish) {
      // Remove from publishes map
      auto nodePtr = findNamespaceNode(ftn.trackNamespace);
      if (nodePtr) {
        bool hadLocalContent = nodePtr->hasLocalSessions();
        nodePtr->publishes.erase(ftn.trackName);

        // Prune if node became empty and has a parent
        if (hadLocalContent && !nodePtr->shouldKeep() && nodePtr->parent_ &&
            !ftn.trackNamespace.trackNamespace.empty()) {
          nodePtr->parent_->tryPruneChild(
              ftn.trackNamespace.trackNamespace.back());
        }
      }
    }

    // Clear the handle and upstream - this signals publisher is done
    // Clearing upstream is important to break circular reference:
    // session holds FilterConsumer, relay holds session in upstream
    it->second.handle.reset();
    it->second.upstream.reset();

    // If forwarder has no subscribers, clean up immediately
    // Otherwise onEmpty will be called when last subscriber leaves
    if (it->second.forwarder->empty()) {
      XLOG(DBG1) << "Publisher terminated with no subscribers, cleaning up "
                 << ftn;
      subscriptions_.erase(it);
    }
  }
}

Subscriber::PublishResult MoQRelay::publish(
    std::shared_ptr<MoQSession> session,
    PublishRequest pub,
    std::shared_ptr<Publisher::SubscriptionHandle> handle) {
  XLOG(DBG1) << __func__ << " ftn=" << pub.fullTrackName;
  XCHECK(handle) << "Publish handle cannot be null";
  if (!pub.fullTrackName.trackNamespace.startsWith(allowedNamespacePrefix_)) {
    return folly::makeUnexpected(
        PublishError{
            pub.requestID, PublishErrorCode::UNINTERESTED, "bad namespace"});
  }

  if (pub.fullTrackName.trackNamespace.empty() &&
      !emptyNamespaceAllowed(session->getNegotiatedVersion())) {
    return folly::makeUnexpected(PublishError(
        {pub.requestID,
         PublishErrorCode::INTERNAL_ERROR,
         "namespace required"}));
  }

  // Find All Nodes that Subscribed to this namespace (including
  // prefix ns)
  std::vector<std::pair<
      std::shared_ptr<MoQSession>,
      NamespaceNode::NamespaceSubscriberInfo>>
      sessions = {};
  auto nodePtr = findNamespaceNode(
      pub.fullTrackName.trackNamespace,
      /*createMissingNodes=*/true,
      &sessions);
  // Extract session pointers with their subscriber info from the map
  for (const auto& [sessionPtr, info] : nodePtr->sessions) {
    sessions.emplace_back(sessionPtr, info);
  }

  // Draft 18+: also gather SUBSCRIBE_TRACKS subscribers from the parallel
  // tracks tree. They live in an independent overlap space and only want
  // PUBLISH messages (no NAMESPACE / NAMESPACE_DONE).
  std::vector<std::pair<
      std::shared_ptr<MoQSession>,
      NamespaceNode::NamespaceSubscriberInfo>>
      tracksSessions;
  if (auto tracksNode = findTracksSubscriberNode(
          pub.fullTrackName.trackNamespace,
          /*createMissingNodes=*/false,
          &tracksSessions)) {
    for (const auto& [sessionPtr, info] : tracksNode->sessions) {
      tracksSessions.emplace_back(sessionPtr, info);
    }
  }

  const auto majorVersion =
      getDraftMajorVersion(session->getNegotiatedVersion());
  bool wasEmpty = !nodePtr->hasLocalSessions();

  auto it = subscriptions_.find(pub.fullTrackName);
  if (it != subscriptions_.end()) {
    // someone already published this FTN, we don't support
    // multipublisher
    XLOG(DBG1) << "New publisher for existing subscription";
    nodePtr->publishes.erase(pub.fullTrackName.trackName);
    // onPublishDoneImpl clears the handle but keeps the entry while
    // subscribers drain.
    if (it->second.handle) {
      it->second.handle->unsubscribe();
    }
    // Move the forwarder out and erase the entry BEFORE calling publishDone.
    // publishDone iterates subscribers via forEachSubscriber; if a subscriber
    // has no open subgroups, drainSubscriber → onEmpty fires. If the entry
    // still existed, onEmpty would erase it (destroying the forwarder) while
    // forEachSubscriber is still iterating → use-after-free.
    auto forwarder = std::move(it->second.forwarder);
    XLOG(DBG4) << "Erasing subscription to " << it->first;
    subscriptions_.erase(it);
    forwarder->publishDone(
        {RequestID(0),
         PublishDoneStatusCode::SUBSCRIPTION_ENDED,
         0, // filled in by session
         "upstream disconnect"});
  }
  auto res = nodePtr->publishes.emplace(pub.fullTrackName.trackName, session);
  XCHECK(res.second) << "Duplicate publish";

  // If this is the first content added to this node, notify parent
  if (wasEmpty && nodePtr->hasLocalSessions() && nodePtr->parent_) {
    nodePtr->parent_->incrementActiveChildren();
  }

  // Create Forwarder for this publish
  auto forwarder = std::make_shared<MoQSubscriptionForwarder>(
      pub.fullTrackName, pub.largest);

  // Set Forwarder Params
  forwarder->setExtensions(pub.extensions);
  forwarder->setReplaceDuplicateSubscriptions(replaceDuplicateSubscriptions_);

  auto subRes = subscriptions_.emplace(
      std::piecewise_construct,
      std::forward_as_tuple(pub.fullTrackName),
      std::forward_as_tuple(forwarder, session));
  auto& rsub = subRes.first->second;
  rsub.promise.setValue(folly::unit);
  rsub.handle = std::move(handle);
  rsub.isPublish = true;

  uint64_t nForwardingSubscribers = 0;
  for (auto& [outSession, info] : sessions) {
    if (outSession != session &&
        (info.options == SubscribeNamespaceOptions::PUBLISH ||
         info.options == SubscribeNamespaceOptions::BOTH)) {
      nForwardingSubscribers += info.forward;
      auto exec = outSession->getExecutor();
      co_withExecutor(
          exec, publishToSession(outSession, forwarder, info.forward))
          .start();
    }
  }
  // Draft 18+: fan out to SUBSCRIBE_TRACKS subscribers (always PUBLISH-style;
  // options is irrelevant for this tree).
  for (auto& [outSession, info] : tracksSessions) {
    if (outSession != session) {
      nForwardingSubscribers += info.forward;
      auto exec = outSession->getExecutor();
      co_withExecutor(
          exec,
          publishToSession(
              outSession,
              forwarder,
              info.forward,
              info.trackNamespacePrefix,
              info.tracksPublishHandle,
              info.includeProperties,
              info.subscribeTracksSettings))
          .start();
    }
  }
  forwarder->setCallback(shared_from_this());

  if (cache_) {
    cache_->setTrackState(pub.fullTrackName, pub.largest, pub.extensions);
  }
  auto filter = getSubscribeWriteback(pub.fullTrackName, forwarder);

  wakePendingRendezvousForTrack(pub.fullTrackName);

  const bool shouldForward = nForwardingSubscribers > 0;
  PublishOk publishOk;
  publishOk.requestID = pub.requestID;
  if (majorVersion >= 22) {
    if (pub.forward != shouldForward) {
      auto exec = session->getExecutor();
      co_withExecutor(exec, doPublishForwardUpdate(rsub.handle, shouldForward))
          .start([](folly::Try<void>&& result) {
            if (result.hasException()) {
              XLOG(ERR) << "PUBLISH forward update failed with exception: "
                        << result.exception().what();
            }
          });
    }
  } else {
    publishOk.forward = shouldForward;
    publishOk.subscriberPriority = kDefaultPriority;
    publishOk.groupOrder = pub.groupOrder;
    publishOk.filter =
        LocationFilter::range(kLocationMin, {kLocationMax.group, 0});
  }

  return Subscriber::PublishConsumerAndReplyTask{
      filter, // Return filter, not forwarder directly
      folly::coro::makeTask<folly::Expected<PublishOk, PublishError>>(
          std::move(publishOk)),
      /*consumerReady=*/true};
}

void MoQRelay::publishBlockedToTracksSubscriber(
    const TrackNamespace& trackNamespacePrefix,
    const FullTrackName& ftn,
    const std::shared_ptr<Publisher::TracksPublishHandle>& tracksPublishHandle)
    const {
  if (!tracksPublishHandle ||
      !ftn.trackNamespace.startsWith(trackNamespacePrefix)) {
    return;
  }
  const auto& ns = ftn.trackNamespace.trackNamespace;
  TrackNamespace suffix(
      std::vector<std::string>(
          ns.begin() + trackNamespacePrefix.size(), ns.end()));
  tracksPublishHandle->publishBlocked(suffix, ftn.trackName);
}

folly::coro::movable_task<void> MoQRelay::publishToSession(
    std::shared_ptr<MoQSession> session,
    std::shared_ptr<MoQSubscriptionForwarder> forwarder,
    bool forward,
    TrackNamespace trackNamespacePrefix,
    std::shared_ptr<Publisher::TracksPublishHandle> tracksPublishHandle,
    bool includeProperties,
    std::optional<TrackRequestParameters> subscribeTracksSettings) {
  const auto fullTrackName = forwarder->fullTrackName();
  auto subscriber = forwarder->addSubscriber(session->sessionId(), forward);
  if (!subscriber) {
    XLOG(ERR) << "Subscribe failed: addSubscriber returned null for "
              << fullTrackName;
    co_return;
  }
  XLOG(DBG4) << "added subscriber for ftn=" << fullTrackName;
  auto guard = folly::makeGuard([subscriber] { subscriber->unsubscribe(); });

  auto publishRequest = subscriber->getPublishRequest();
  if (subscribeTracksSettings.has_value()) {
    applySubscribeTracksSettings(publishRequest, *subscribeTracksSettings);
  }
  if (!includeProperties &&
      getDraftMajorVersion(session->getNegotiatedVersion()) >= 22) {
    publishRequest.extensions = Extensions{};
  }
  auto pubInitial = session->publish(std::move(publishRequest), subscriber);
  if (pubInitial.hasError()) {
    const auto& publishError = pubInitial.error();
    XLOG(ERR) << "Publish failed err=" << publishError.reasonPhrase;
    if (publishError.webTransportError &&
        *publishError.webTransportError ==
            proxygen::WebTransport::ErrorCode::STREAM_CREATION_ERROR) {
      publishBlockedToTracksSubscriber(
          trackNamespacePrefix, fullTrackName, tracksPublishHandle);
    }
    co_return;
  }
  subscriber->trackConsumer = std::move(pubInitial->consumer);
  auto pubResult = co_await co_awaitTry(std::move(pubInitial->reply));
  if (pubResult.hasException()) {
    XLOG(ERR) << "Publish failed err=" << pubResult.exception().what();
    co_return;
  }
  if (pubResult.value().hasError()) {
    XLOG(ERR) << "Publish failed err="
              << pubResult.value().error().reasonPhrase;
    co_return;
  }
  guard.dismiss();
  XLOG(DBG1) << "Publish OK sess=" << session.get();
  auto& pubOk = pubResult.value().value();

  subscriber->onPublishOk(pubOk);
}

class MoQRelay::NamespaceSubscription
    : public Publisher::SubscribeNamespaceHandle {
 public:
  NamespaceSubscription(
      std::shared_ptr<MoQRelay> relay,
      std::shared_ptr<MoQSession> session,
      SubscribeNamespaceOk ok,
      TrackNamespace trackNamespacePrefix)
      : Publisher::SubscribeNamespaceHandle(std::move(ok)),
        relay_(std::move(relay)),
        session_(std::move(session)),
        trackNamespacePrefix_(std::move(trackNamespacePrefix)) {}

  void unsubscribeNamespace(
      ResetStreamErrorCode /*code*/ =
          ResetStreamErrorCode::CANCELLED) override {
    if (relay_) {
      relay_->unsubscribeNamespace(trackNamespacePrefix_, std::move(session_));
      relay_.reset();
    }
  }

  folly::coro::movable_task<RequestUpdateResult> requestUpdate(
      RequestUpdate reqUpdate) override {
    if (!relay_ || !session_) {
      co_return folly::makeUnexpected(
          RequestError{
              reqUpdate.requestID,
              RequestErrorCode::INTERNAL_ERROR,
              "SUBSCRIBE_NAMESPACE subscription no longer active"});
    }
    auto newPrefix = relay_->applySubscriptionUpdate(
        reqUpdate,
        trackNamespacePrefix_,
        session_,
        MoQRelay::PrefixUpdateKind::Namespace);
    if (newPrefix.hasError()) {
      co_return folly::makeUnexpected(newPrefix.error());
    }
    trackNamespacePrefix_ = std::move(newPrefix.value());
    co_return RequestOk{reqUpdate.requestID};
  }

 private:
  std::shared_ptr<MoQRelay> relay_;
  std::shared_ptr<MoQSession> session_;
  TrackNamespace trackNamespacePrefix_;
};

// Filter TrackConsumer that intercepts publishDone to clean up relay state
class MoQRelay::TerminationFilter : public TrackConsumerFilter {
 public:
  TerminationFilter(
      std::shared_ptr<MoQRelay> relay,
      FullTrackName ftn,
      std::shared_ptr<TrackConsumer> downstream)
      : TrackConsumerFilter(std::move(downstream)),
        relay_(std::move(relay)),
        ftn_(std::move(ftn)) {}

  folly::Expected<folly::Unit, MoQPublishError> publishDone(
      PublishDone pubDone) override {
    // Notify relay that publisher is done - this will:
    // 1. Remove from nodePtr->publishes
    // 2. Clear subscription.handle
    if (relay_) {
      relay_->onPublishDoneImpl(ftn_);
    }
    // Change the downstream code to something like "upstream ended"?
    return TrackConsumerFilter::publishDone(std::move(pubDone));
  }

 private:
  std::shared_ptr<MoQRelay> relay_;
  FullTrackName ftn_;
};

std::shared_ptr<TrackConsumer> MoQRelay::getSubscribeWriteback(
    const FullTrackName& ftn,
    std::shared_ptr<TrackConsumer> consumer) {
  auto baseConsumer = cache_
      ? cache_->getSubscribeWriteback(ftn, std::move(consumer))
      : std::move(consumer);
  auto filterConsumer = std::make_shared<TerminationFilter>(
      shared_from_this(), ftn, std::move(baseConsumer));
  return std::static_pointer_cast<TrackConsumer>(filterConsumer);
}

folly::coro::movable_task<Publisher::SubscribeNamespaceResult>
MoQRelay::subscribeNamespace(
    std::shared_ptr<MoQSession> session,
    SubscribeNamespace subNs,
    std::shared_ptr<Publisher::NamespacePublishHandle> namespacePublishHandle) {
  XLOG(DBG1) << __func__ << " nsp=" << subNs.trackNamespacePrefix;

  // Per-session overlap restriction: the prefix must not share a common prefix
  // with another active SUBSCRIBE_NAMESPACE in the same session.
  if (hasOverlappingSubscription(
          publishNamespaceRoot_, subNs.trackNamespacePrefix, session)) {
    co_return folly::makeUnexpected(
        SubscribeNamespaceError{
            subNs.requestID,
            SubscribeNamespaceErrorCode::PREFIX_OVERLAP,
            "Overlapping SUBSCRIBE_NAMESPACE exists in this session"});
  }

  auto subscribedNode = findNamespaceNode(
      subNs.trackNamespacePrefix, /*createMissingNodes=*/true);

  SubscribeNamespaceOptions effectiveOptions;
  effectiveOptions = subNs.options;

  // Check if this is the first session subscriber for this node
  bool wasEmpty = !subscribedNode->hasLocalSessions();
  subscribedNode->sessions.emplace(
      session,
      NamespaceNode::NamespaceSubscriberInfo{
          subNs.forward,
          effectiveOptions,
          namespacePublishHandle,
          /*tracksPublishHandle=*/nullptr,
          subNs.trackNamespacePrefix});

  // If this is the first content added to this node, notify parent
  if (wasEmpty && subscribedNode->hasLocalSessions() &&
      subscribedNode->parent_) {
    subscribedNode->parent_->incrementActiveChildren();
  }

  // Find all nested PublishNamespaces/Publishes and forward
  std::deque<std::tuple<TrackNamespace, std::shared_ptr<NamespaceNode>>> nodes{
      {subNs.trackNamespacePrefix, subscribedNode}};
  auto exec = session->getExecutor();
  while (!nodes.empty()) {
    auto [prefix, nodePtr] = std::move(*nodes.begin());
    nodes.pop_front();
    if (nodePtr->sourceSession && nodePtr->sourceSession != session) {
      if (namespacePublishHandle &&
          (subNs.options == SubscribeNamespaceOptions::NAMESPACE ||
           subNs.options == SubscribeNamespaceOptions::BOTH)) {
        // Compute the suffix: prefix minus subNs.trackNamespacePrefix
        TrackNamespace suffix(
            std::vector<std::string>(
                prefix.trackNamespace.begin() +
                    subNs.trackNamespacePrefix.size(),
                prefix.trackNamespace.end()));
        namespacePublishHandle->namespaceMsg(suffix);
      }
    }
    for (auto& publishEntry : nodePtr->publishes) {
      auto& publishSession = publishEntry.second;
      FullTrackName ftn{prefix, publishEntry.first};
      auto subscriptionIt = subscriptions_.find(ftn);
      if (subscriptionIt == subscriptions_.end()) {
        XLOG(ERR) << "Invalid state, no subscription for publish ftn=" << ftn;
        continue;
      }
      auto& forwarder = subscriptionIt->second.forwarder;
      if (subNs.options == SubscribeNamespaceOptions::BOTH ||
          subNs.options == SubscribeNamespaceOptions::PUBLISH) {
        if (publishSession != session) {
          co_withExecutor(
              exec, publishToSession(session, forwarder, subNs.forward))
              .start();
        }
      }
    }
    for (auto& nextNodeIt : nodePtr->children) {
      TrackNamespace nodePrefix(prefix);
      nodePrefix.append(nextNodeIt.first);
      nodes.emplace_back(std::forward_as_tuple(nodePrefix, nextNodeIt.second));
    }
  }
  co_return std::make_shared<NamespaceSubscription>(
      shared_from_this(),
      std::move(session),
      SubscribeNamespaceOk{subNs.requestID},
      subNs.trackNamespacePrefix);
}

void MoQRelay::publishExistingMatchingNamespaces(
    const std::shared_ptr<MoQSession>& session,
    const TrackNamespace& prefix,
    bool forward,
    SubscribeNamespaceOptions options,
    const std::shared_ptr<Publisher::NamespacePublishHandle>&
        namespacePublishHandle,
    const TrackNamespace* skipUnderPrefix) {
  auto exec = session->getExecutor();
  std::deque<std::tuple<TrackNamespace, std::shared_ptr<NamespaceNode>>> nodes;
  if (auto nodePtr = findNamespaceNode(prefix, /*createMissingNodes=*/false)) {
    nodes.emplace_back(prefix, nodePtr);
  }
  while (!nodes.empty()) {
    auto [nodePrefix, nodePtr] = std::move(*nodes.begin());
    nodes.pop_front();
    // The subtree under skipUnderPrefix was already delivered via the outgoing
    // prefix; skipping it avoids a duplicate NAMESPACE / PUBLISH.
    if (skipUnderPrefix && nodePrefix.startsWith(*skipUnderPrefix)) {
      continue;
    }
    if (nodePtr->sourceSession && nodePtr->sourceSession != session) {
      if (namespacePublishHandle &&
          (options == SubscribeNamespaceOptions::NAMESPACE ||
           options == SubscribeNamespaceOptions::BOTH)) {
        // Compute the suffix: nodePrefix minus prefix.
        TrackNamespace suffix(
            std::vector<std::string>(
                nodePrefix.trackNamespace.begin() + prefix.size(),
                nodePrefix.trackNamespace.end()));
        namespacePublishHandle->namespaceMsg(suffix);
      }
    }
    for (auto& publishEntry : nodePtr->publishes) {
      auto& publishSession = publishEntry.second;
      FullTrackName ftn{nodePrefix, publishEntry.first};
      auto subscriptionIt = subscriptions_.find(ftn);
      if (subscriptionIt == subscriptions_.end()) {
        XLOG(ERR) << "Invalid state, no subscription for publish ftn=" << ftn;
        continue;
      }
      auto& forwarder = subscriptionIt->second.forwarder;
      if (options == SubscribeNamespaceOptions::BOTH ||
          options == SubscribeNamespaceOptions::PUBLISH) {
        if (publishSession != session) {
          co_withExecutor(exec, publishToSession(session, forwarder, forward))
              .start();
        }
      }
    }
    for (auto& nextNodeIt : nodePtr->children) {
      TrackNamespace childPrefix(nodePrefix);
      childPrefix.append(nextNodeIt.first);
      nodes.emplace_back(std::forward_as_tuple(childPrefix, nextNodeIt.second));
    }
  }
}

void MoQRelay::unsubscribeNamespace(
    const TrackNamespace& trackNamespacePrefix,
    std::shared_ptr<MoQSession> session) {
  XLOG(DBG1) << __func__ << " nsp=" << trackNamespacePrefix;
  auto nodePtr = findNamespaceNode(trackNamespacePrefix);
  if (!nodePtr) {
    // TODO: maybe error?
    return;
  }

  // Track if node had local content before modification
  bool hadLocalContent = nodePtr->hasLocalSessions();

  auto it = nodePtr->sessions.find(session);
  if (it != nodePtr->sessions.end()) {
    nodePtr->sessions.erase(it);

    // Prune if node became empty and has a parent
    if (hadLocalContent && !nodePtr->shouldKeep() && nodePtr->parent_ &&
        !trackNamespacePrefix.trackNamespace.empty()) {
      nodePtr->parent_->tryPruneChild(
          trackNamespacePrefix.trackNamespace.back());
    }
    return;
  }
  // TODO: error?
  XLOG(DBG1) << "Namespace prefix was not subscribed by this session";
}

// Draft 18+
class MoQRelay::TracksSubscription : public Publisher::SubscribeTracksHandle {
 public:
  TracksSubscription(
      std::shared_ptr<MoQRelay> relay,
      std::shared_ptr<MoQSession> session,
      RequestOk ok,
      TrackNamespace trackNamespacePrefix)
      : Publisher::SubscribeTracksHandle(std::move(ok)),
        relay_(std::move(relay)),
        session_(std::move(session)),
        trackNamespacePrefix_(std::move(trackNamespacePrefix)) {}

  void unsubscribeTracks(
      ResetStreamErrorCode /*code*/ =
          ResetStreamErrorCode::CANCELLED) override {
    if (relay_) {
      relay_->unsubscribeTracks(trackNamespacePrefix_, std::move(session_));
      relay_.reset();
    }
  }

  folly::coro::movable_task<RequestUpdateResult> requestUpdate(
      RequestUpdate reqUpdate) override {
    if (!relay_ || !session_) {
      co_return folly::makeUnexpected(
          RequestError{
              reqUpdate.requestID,
              RequestErrorCode::INTERNAL_ERROR,
              "SUBSCRIBE_TRACKS subscription no longer active"});
    }
    auto newPrefix = relay_->applySubscriptionUpdate(
        reqUpdate,
        trackNamespacePrefix_,
        session_,
        MoQRelay::PrefixUpdateKind::Tracks);
    if (newPrefix.hasError()) {
      co_return folly::makeUnexpected(newPrefix.error());
    }
    trackNamespacePrefix_ = std::move(newPrefix.value());
    co_return RequestOk{reqUpdate.requestID};
  }

 private:
  std::shared_ptr<MoQRelay> relay_;
  std::shared_ptr<MoQSession> session_;
  TrackNamespace trackNamespacePrefix_;
};

folly::coro::movable_task<Publisher::SubscribeTracksResult>
MoQRelay::subscribeTracks(
    std::shared_ptr<MoQSession> session,
    SubscribeTracks subTracks,
    std::shared_ptr<Publisher::TracksPublishHandle> tracksPublishHandle) {
  XLOG(DBG1) << __func__ << " nsp=" << subTracks.trackNamespacePrefix;

  const auto negotiatedVersion = session->getNegotiatedVersion();
  if (getDraftMajorVersion(negotiatedVersion) < 18) {
    co_return folly::makeUnexpected(
        SubscribeTracksError{
            subTracks.requestID,
            SubscribeTracksErrorCode::NOT_SUPPORTED,
            "SUBSCRIBE_TRACKS requires draft 18+"});
  }

  if (hasOverlappingSubscription(
          tracksSubscriberRoot_, subTracks.trackNamespacePrefix, session)) {
    co_return folly::makeUnexpected(
        SubscribeTracksError{
            subTracks.requestID,
            SubscribeTracksErrorCode::PREFIX_OVERLAP,
            "Overlapping SUBSCRIBE_TRACKS exists in this session"});
  }

  // Register in the parallel tracks tree (independent overlap space).
  auto tracksNode = findTracksSubscriberNode(
      subTracks.trackNamespacePrefix, /*createMissingNodes=*/true);
  bool wasEmpty = !tracksNode->hasLocalSessions();
  tracksNode->sessions.emplace(
      session,
      NamespaceNode::NamespaceSubscriberInfo{
          subTracks.forward,
          // Tracks-tree entries always behave like PUBLISH-style subscribers;
          // options is unused for this tree.
          SubscribeNamespaceOptions::PUBLISH,
          /*namespacePublishHandle=*/nullptr,
          std::move(tracksPublishHandle),
          subTracks.trackNamespacePrefix,
          subTracks.includeProperties,
          makeSubscribeTracksSettings(subTracks, negotiatedVersion)});
  if (wasEmpty && tracksNode->parent_) {
    tracksNode->parent_->incrementActiveChildren();
  }

  // Walk the existing publish tree and emit PUBLISH for each matching
  // already-published track.
  auto exec = session->getExecutor();
  std::deque<std::tuple<TrackNamespace, std::shared_ptr<NamespaceNode>>> nodes;
  if (auto pubNode = findNamespaceNode(
          subTracks.trackNamespacePrefix, /*createMissingNodes=*/false)) {
    nodes.emplace_back(subTracks.trackNamespacePrefix, pubNode);
  }
  while (!nodes.empty()) {
    auto [prefix, pubNode] = std::move(*nodes.begin());
    nodes.pop_front();
    for (auto& publishEntry : pubNode->publishes) {
      auto& publishSession = publishEntry.second;
      FullTrackName ftn{prefix, publishEntry.first};
      auto subscriptionIt = subscriptions_.find(ftn);
      if (subscriptionIt == subscriptions_.end()) {
        continue;
      }
      if (publishSession == session) {
        // Don't echo the subscriber's own published tracks back to them.
        continue;
      }
      co_withExecutor(
          exec,
          publishToSession(
              session,
              subscriptionIt->second.forwarder,
              subTracks.forward,
              subTracks.trackNamespacePrefix,
              tracksNode->sessions.at(session).tracksPublishHandle,
              tracksNode->sessions.at(session).includeProperties,
              tracksNode->sessions.at(session).subscribeTracksSettings))
          .start();
    }
    for (auto& nextNodeIt : pubNode->children) {
      TrackNamespace nodePrefix(prefix);
      nodePrefix.append(nextNodeIt.first);
      nodes.emplace_back(std::forward_as_tuple(nodePrefix, nextNodeIt.second));
    }
  }

  RequestOk subTracksOk{subTracks.requestID};
  co_return std::make_shared<TracksSubscription>(
      shared_from_this(),
      std::move(session),
      std::move(subTracksOk),
      subTracks.trackNamespacePrefix);
}

void MoQRelay::publishExistingMatchingTracks(
    const std::shared_ptr<MoQSession>& session,
    const TrackNamespace& prefix,
    bool forward,
    const std::shared_ptr<Publisher::TracksPublishHandle>& tracksPublishHandle,
    const TrackNamespace* skipUnderPrefix,
    bool includeProperties,
    std::optional<TrackRequestParameters> subscribeTracksSettings) {
  auto exec = session->getExecutor();
  std::deque<std::tuple<TrackNamespace, std::shared_ptr<NamespaceNode>>> nodes;
  if (auto pubNode = findNamespaceNode(prefix, /*createMissingNodes=*/false)) {
    nodes.emplace_back(prefix, pubNode);
  }
  while (!nodes.empty()) {
    auto [nodePrefix, pubNode] = std::move(*nodes.begin());
    nodes.pop_front();
    // The subtree under skipUnderPrefix is already forwarded to this session
    // (it matched the outgoing prefix); skipping it avoids a duplicate PUBLISH.
    if (skipUnderPrefix && nodePrefix.startsWith(*skipUnderPrefix)) {
      continue;
    }
    for (auto& publishEntry : pubNode->publishes) {
      auto& publishSession = publishEntry.second;
      FullTrackName ftn{nodePrefix, publishEntry.first};
      auto subscriptionIt = subscriptions_.find(ftn);
      if (subscriptionIt == subscriptions_.end()) {
        continue;
      }
      if (publishSession == session) {
        // Don't echo the subscriber's own published tracks back to them.
        continue;
      }
      co_withExecutor(
          exec,
          publishToSession(
              session,
              subscriptionIt->second.forwarder,
              forward,
              prefix,
              tracksPublishHandle,
              includeProperties,
              subscribeTracksSettings))
          .start();
    }
    for (auto& nextNodeIt : pubNode->children) {
      TrackNamespace childPrefix(nodePrefix);
      childPrefix.append(nextNodeIt.first);
      nodes.emplace_back(std::forward_as_tuple(childPrefix, nextNodeIt.second));
    }
  }
}

void MoQRelay::unsubscribeTracks(
    const TrackNamespace& trackNamespacePrefix,
    std::shared_ptr<MoQSession> session) {
  XLOG(DBG1) << __func__ << " nsp=" << trackNamespacePrefix;
  auto nodePtr = findTracksSubscriberNode(trackNamespacePrefix);
  if (!nodePtr) {
    return;
  }
  bool hadLocalContent = nodePtr->hasLocalSessions();
  auto it = nodePtr->sessions.find(session);
  if (it == nodePtr->sessions.end()) {
    XLOG(DBG1) << "Tracks prefix was not subscribed by this session";
    return;
  }
  nodePtr->sessions.erase(it);
  if (hadLocalContent && !nodePtr->shouldKeep() && nodePtr->parent_ &&
      !trackNamespacePrefix.trackNamespace.empty()) {
    nodePtr->parent_->tryPruneChild(trackNamespacePrefix.trackNamespace.back());
  }
}

folly::Expected<folly::Unit, RequestErrorCode>
MoQRelay::updateSubscriptionPrefix(
    NamespaceNode& root,
    const TrackNamespace& oldPrefix,
    const TrackNamespace& newPrefix,
    const std::shared_ptr<MoQSession>& session) {
  XLOG(DBG1) << __func__ << " old=" << oldPrefix << " new=" << newPrefix;

  // Detach the existing registration first so the overlap check below does not
  // treat this subscription as conflicting with itself.
  auto oldNode = findInTree(
      root,
      oldPrefix,
      /*createMissingNodes=*/false,
      /*sessions=*/nullptr);
  if (!oldNode) {
    return folly::makeUnexpected(RequestErrorCode::INTERNAL_ERROR);
  }
  auto oldIt = oldNode->sessions.find(session);
  if (oldIt == oldNode->sessions.end()) {
    return folly::makeUnexpected(RequestErrorCode::INTERNAL_ERROR);
  }
  // Copy the subscriber info so it can be re-registered (rollback or move).
  auto info = oldIt->second;
  bool hadLocalContent = oldNode->hasLocalSessions();
  oldNode->sessions.erase(oldIt);
  if (hadLocalContent && !oldNode->shouldKeep() && oldNode->parent_ &&
      !oldPrefix.trackNamespace.empty()) {
    oldNode->parent_->tryPruneChild(oldPrefix.trackNamespace.back());
  }

  auto reinsert = [&](const TrackNamespace& prefix,
                      NamespaceNode::NamespaceSubscriberInfo subInfo) {
    auto node = findInTree(
        root,
        prefix,
        /*createMissingNodes=*/true,
        /*sessions=*/nullptr);
    bool wasEmpty = !node->hasLocalSessions();
    subInfo.trackNamespacePrefix = prefix;
    node->sessions.emplace(session, std::move(subInfo));
    if (wasEmpty && node->hasLocalSessions() && node->parent_) {
      node->parent_->incrementActiveChildren();
    }
  };

  if (hasOverlappingSubscription(root, newPrefix, session)) {
    // Reject and restore the original registration; per spec the update has no
    // effect on the existing subscription.
    reinsert(oldPrefix, std::move(info));
    return folly::makeUnexpected(RequestErrorCode::PREFIX_OVERLAP);
  }

  // Re-target future matching to the new prefix. Already-active downstream
  // subscriptions under the old prefix are left untouched; replaying content
  // newly covered by the new prefix is the caller's responsibility (see
  // updateSubscribeTracks).
  reinsert(newPrefix, std::move(info));
  return folly::unit;
}

folly::Expected<folly::Unit, RequestErrorCode> MoQRelay::updateSubscribeTracks(
    const TrackNamespace& oldPrefix,
    const TrackNamespace& newPrefix,
    const std::shared_ptr<MoQSession>& session,
    const RequestUpdate& requestUpdate) {
  auto res = updateSubscriptionPrefix(
      tracksSubscriberRoot_, oldPrefix, newPrefix, session);
  if (res.hasError()) {
    return res;
  }
  // The registration now covers newPrefix; emit PUBLISH for already-published
  // tracks newly matched by it (skipping the oldPrefix subtree, whose tracks
  // are still forwarded), mirroring the initial SUBSCRIBE_TRACKS backfill.
  if (auto node = findTracksSubscriberNode(newPrefix)) {
    auto it = node->sessions.find(session);
    if (it != node->sessions.end()) {
      // Apply the new Forwarding State (if the update carried one) before
      // backfilling, so tracks newly matched by newPrefix honor it.
      if (requestUpdate.forward.has_value()) {
        it->second.forward = *requestUpdate.forward;
      }
      updateSubscribeTracksSettings(
          it->second.subscribeTracksSettings,
          requestUpdate,
          session->getNegotiatedVersion());
      publishExistingMatchingTracks(
          session,
          newPrefix,
          it->second.forward,
          it->second.tracksPublishHandle,
          &oldPrefix,
          it->second.includeProperties,
          it->second.subscribeTracksSettings);
    }
  }
  return folly::unit;
}

bool MoQRelay::updateSubscribeTracksSettings(
    std::optional<TrackRequestParameters>& subscribeTracksSettings,
    const RequestUpdate& requestUpdate,
    uint64_t version) {
  if (getDraftMajorVersion(version) < 22) {
    return false;
  }
  if (!subscribeTracksSettings.has_value()) {
    subscribeTracksSettings.emplace(FrameType::PUBLISH);
  }
  auto& settings = *subscribeTracksSettings;
  settings.setMajorVersion(getDraftMajorVersion(version));
  bool changed = false;
  auto upsert = [&](Parameter param) {
    settings.eraseAllParamsOfType(static_cast<TrackRequestParamKey>(param.key));
    auto result = settings.insertParam(std::move(param));
    XCHECK(result.hasValue());
    changed = true;
  };
  for (const auto& param : requestUpdate.params) {
    if (isPublishSubscriptionParameter(
            static_cast<TrackRequestParamKey>(param.key))) {
      upsert(param);
    }
  }
  if (requestUpdate.priority.has_value()) {
    upsert(Parameter(
        folly::to_underlying(TrackRequestParamKey::SUBSCRIBER_PRIORITY),
        uint64_t(*requestUpdate.priority)));
  }
  if (requestUpdate.filter.has_value()) {
    upsert(Parameter(
        folly::to_underlying(TrackRequestParamKey::LOCATION_FILTER),
        *requestUpdate.filter));
  }
  return changed;
}

folly::Expected<folly::Unit, RequestErrorCode>
MoQRelay::updateNamespaceSubscriptionPrefix(
    const TrackNamespace& oldPrefix,
    const TrackNamespace& newPrefix,
    const std::shared_ptr<MoQSession>& session) {
  auto res = updateSubscriptionPrefix(
      publishNamespaceRoot_, oldPrefix, newPrefix, session);
  if (res.hasError()) {
    return res;
  }
  // The registration now covers newPrefix; replay existing PUBLISH_NAMESPACEs
  // and matching PUBLISHes newly matched by it (skipping the oldPrefix subtree,
  // already delivered), mirroring the initial SUBSCRIBE_NAMESPACE backfill.
  if (auto node = findNamespaceNode(newPrefix)) {
    auto it = node->sessions.find(session);
    if (it != node->sessions.end()) {
      publishExistingMatchingNamespaces(
          session,
          newPrefix,
          it->second.forward,
          it->second.options,
          it->second.namespacePublishHandle,
          &oldPrefix);
    }
  }
  return folly::unit;
}

folly::Expected<TrackNamespace, RequestError> MoQRelay::applySubscriptionUpdate(
    const RequestUpdate& reqUpdate,
    const TrackNamespace& currentPrefix,
    const std::shared_ptr<MoQSession>& session,
    PrefixUpdateKind kind) {
  const bool tracks = kind == PrefixUpdateKind::Tracks;
  // SUBSCRIBE_TRACKS / SUBSCRIBE_NAMESPACE carry the Track Namespace Prefix
  // (draft §10.9.2) in the TRACK_NAMESPACE_PREFIX parameter. A SUBSCRIBE_TRACKS
  // update may additionally change forwarding and subscription settings for
  // future matching tracks. FORWARD is not defined for SUBSCRIBE_NAMESPACE
  // updates, so it is ignored there.
  const std::optional<bool> forward = tracks ? reqUpdate.forward : std::nullopt;

  auto version = session->getNegotiatedVersion();
  auto decoded =
      MoQFrameParser::findTrackNamespacePrefixParam(reqUpdate.params, version);
  if (decoded.hasError()) {
    // Unreachable for anything that arrived on the wire: the parser rejects a
    // malformed tuple as a protocol violation before the message gets here.
    return folly::makeUnexpected(
        RequestError{
            reqUpdate.requestID,
            RequestErrorCode::MALFORMED_TRACK,
            "Malformed TRACK_NAMESPACE_PREFIX"});
  }
  if (!decoded.value()) {
    // Apply forwarding and subscription setting updates without moving the
    // namespace registration.
    bool subscriptionChanged = false;
    if (tracks) {
      if (auto node = findTracksSubscriberNode(currentPrefix)) {
        auto it = node->sessions.find(session);
        if (it != node->sessions.end()) {
          if (forward.has_value()) {
            it->second.forward = *forward;
          }
          subscriptionChanged = updateSubscribeTracksSettings(
              it->second.subscribeTracksSettings, reqUpdate, version);
        }
      }
    }
    if (forward.has_value() || subscriptionChanged) {
      return currentPrefix;
    }
    return folly::makeUnexpected(
        RequestError{
            reqUpdate.requestID,
            RequestErrorCode::NOT_SUPPORTED,
            tracks ? "REQUEST_UPDATE for SUBSCRIBE_TRACKS requires a "
                     "TRACK_NAMESPACE_PREFIX, FORWARD, or subscription "
                     "parameter"
                   : "REQUEST_UPDATE for SUBSCRIBE_NAMESPACE requires a "
                     "TRACK_NAMESPACE_PREFIX"});
  }
  auto newPrefix = std::move(*decoded.value());
  // On a combined prefix + FORWARD update, the new Forwarding State is applied
  // inside updateSubscribeTracks after the move succeeds (so it is not
  // applied if the move is rejected for overlap) and before the backfill.
  auto res = tracks
      ? updateSubscribeTracks(currentPrefix, newPrefix, session, reqUpdate)
      : updateNamespaceSubscriptionPrefix(currentPrefix, newPrefix, session);
  if (res.hasError()) {
    return folly::makeUnexpected(
        RequestError{
            reqUpdate.requestID,
            res.error(),
            tracks ? "Overlapping SUBSCRIBE_TRACKS exists in this session"
                   : "Overlapping SUBSCRIBE_NAMESPACE exists in this session"});
  }
  return newPrefix;
}

std::shared_ptr<MoQSession> MoQRelay::findPublishNamespaceSession(
    const TrackNamespace& ns) {
  /*
   * This function is called from subscribe() and fetch().
   * The relay routes SUBSCRIBE and FETCH to the publisher who published the
   * closest matching broader namespace, not necessarily the exact match, so
   * this walks the path and keeps the deepest publisher it passes. Nodes are
   * also created by publish() and subscribeNamespace(), which leave
   * sourceSession null; those must not shadow a publishing ancestor.
   */
  std::shared_ptr<MoQSession> deepestPublisher =
      publishNamespaceRoot_.sourceSession;
  const auto* nodePtr = &publishNamespaceRoot_;
  for (const auto& name : ns.trackNamespace) {
    auto it = nodePtr->children.find(name);
    if (it == nodePtr->children.end()) {
      break;
    }
    nodePtr = it->second.get();
    if (nodePtr->sourceSession) {
      deepestPublisher = nodePtr->sourceSession;
    }
  }
  return deepestPublisher;
}

MoQRelay::PublishState MoQRelay::findPublishState(const FullTrackName& ftn) {
  PublishState state;
  auto nodePtr =
      findNamespaceNode(ftn.trackNamespace, /*createMissingNodes=*/false);

  if (!nodePtr) {
    // Node doesn't exist - tree was properly pruned
    return state;
  }

  state.nodeExists = true;

  auto it = nodePtr->publishes.find(ftn.trackName);
  if (it != nodePtr->publishes.end()) {
    state.session = it->second;
  }

  return state;
}

bool MoQRelay::emptyNamespaceAllowed(uint64_t version) {
  return getDraftMajorVersion(version) >= 18;
}

folly::coro::movable_task<Publisher::SubscribeResult> MoQRelay::subscribe(
    std::shared_ptr<MoQSession> session,
    SubscribeRequest subReq,
    std::shared_ptr<TrackConsumer> consumer) {
  const auto version = session->getNegotiatedVersion();

  // check auth / get trackNamespace
  if (subReq.fullTrackName.trackNamespace.empty() &&
      !emptyNamespaceAllowed(version)) {
    // message error?
    co_return folly::makeUnexpected(SubscribeError(
        {subReq.requestID,
         SubscribeErrorCode::DOES_NOT_EXIST,
         "namespace required"}));
  }

  auto subscriptionIt = subscriptions_.find(subReq.fullTrackName);
  if (subscriptionIt != subscriptions_.end()) {
    co_return co_await subscribeToExistingRelaySubscription(
        std::move(subReq), std::move(consumer), std::move(session));
  }

  auto upstreamSession =
      findPublishNamespaceSession(subReq.fullTrackName.trackNamespace);
  if (upstreamSession) {
    co_return co_await subscribeToFirstRelaySubscription(
        std::move(subReq),
        std::move(consumer),
        std::move(session),
        std::move(upstreamSession));
  }

  // If we've reached this point, it means that the track isn't being PUBLISHed,
  // and there is no namespace being published that contains the track.
  if (getDraftMajorVersion(version) < 18) {
    co_return folly::makeUnexpected(SubscribeError(
        {subReq.requestID,
         SubscribeErrorCode::DOES_NOT_EXIST,
         "no such namespace or track"}));
  }

  auto rendezvousTimeoutMs =
      getFirstIntParam(subReq.params, TrackRequestParamKey::RENDEZVOUS_TIMEOUT);
  if (!rendezvousTimeoutMs.has_value() || *rendezvousTimeoutMs == 0) {
    co_return folly::makeUnexpected(SubscribeError(
        {subReq.requestID,
         SubscribeErrorCode::DOES_NOT_EXIST,
         "no such namespace or track"}));
  }

  auto ftn = subReq.fullTrackName;
  auto waiter = std::make_shared<PendingRendezvous>();
  waiter->subReq = subReq;
  waiter->consumer = consumer;
  waiter->downstreamSession = session;
  addPendingRendezvous(ftn, waiter);

  auto cleanup = folly::makeGuard(
      [this, ftn, waiter] { erasePendingRendezvous(ftn, waiter); });

  auto waitRes = co_await folly::coro::co_awaitTry(
      waiter->baton.wait(std::chrono::milliseconds(*rendezvousTimeoutMs)));

  if (waitRes.hasException()) {
    if (waitRes.template hasException<folly::FutureTimeout>()) {
      co_return folly::makeUnexpected(SubscribeError(
          {subReq.requestID,
           SubscribeErrorCode::TIMEOUT,
           "rendezvous timeout expired"}));
    }
    if (waitRes.template hasException<folly::OperationCancelled>()) {
      co_yield folly::coro::co_stopped_may_throw;
    }
    co_return folly::makeUnexpected(SubscribeError(
        {subReq.requestID,
         SubscribeErrorCode::INTERNAL_ERROR,
         folly::to<std::string>(
             "rendezvous wait failed: ",
             waitRes.exception().what().toStdString())}));
  }

  // If we've gotten to this point, it means that one of the following is
  // true:
  // (1) Some upstream is PUBLISHing the exact track
  // (2) Some upstream is publishing a namespace that contains this track
  auto resolvedUpstream =
      findPublishNamespaceSession(subReq.fullTrackName.trackNamespace);
  auto existingSubscription = subscriptions_.find(subReq.fullTrackName);
  if (!resolvedUpstream && existingSubscription == subscriptions_.end()) {
    co_return folly::makeUnexpected(SubscribeError(
        {subReq.requestID,
         SubscribeErrorCode::DOES_NOT_EXIST,
         "publisher no longer available"}));
  }
  if (existingSubscription != subscriptions_.end()) {
    co_return co_await subscribeToExistingRelaySubscription(
        std::move(subReq), std::move(consumer), std::move(session));
  }
  co_return co_await subscribeToFirstRelaySubscription(
      std::move(subReq),
      std::move(consumer),
      std::move(session),
      std::move(resolvedUpstream));
}

MoQRelay::PendingRendezvousNode& MoQRelay::findOrCreatePendingRendezvousNode(
    const TrackNamespace& ns) {
  auto* node = &pendingRendezvousRoot_;
  for (const auto& part : ns.trackNamespace) {
    auto& child = node->children[part];
    if (!child) {
      child = std::make_unique<PendingRendezvousNode>();
    }
    node = child.get();
  }
  return *node;
}

void MoQRelay::addPendingRendezvous(
    const FullTrackName& ftn,
    const std::shared_ptr<PendingRendezvous>& waiter) {
  auto& node = findOrCreatePendingRendezvousNode(ftn.trackNamespace);
  node.waitersByTrack[ftn.trackName].push_back(waiter);
}

void MoQRelay::erasePendingRendezvous(
    const FullTrackName& ftn,
    const std::shared_ptr<PendingRendezvous>& waiter) {
  erasePendingRendezvousFromNode(
      pendingRendezvousRoot_, ftn, /*namespaceIndex=*/0, waiter);
}

void MoQRelay::erasePendingRendezvousFromNode(
    PendingRendezvousNode& node,
    const FullTrackName& ftn,
    size_t namespaceIndex,
    const std::shared_ptr<PendingRendezvous>& waiter) {
  if (namespaceIndex < ftn.trackNamespace.trackNamespace.size()) {
    const auto& part = ftn.trackNamespace.trackNamespace[namespaceIndex];
    auto childIt = node.children.find(part);
    if (childIt == node.children.end()) {
      return;
    }
    erasePendingRendezvousFromNode(
        *childIt->second, ftn, namespaceIndex + 1, waiter);
    if (childIt->second->empty()) {
      node.children.erase(childIt);
    }
    return;
  }

  auto waitersIt = node.waitersByTrack.find(ftn.trackName);
  if (waitersIt == node.waitersByTrack.end()) {
    return;
  }
  auto& waiters = waitersIt->second;
  waiters.erase(
      std::remove(waiters.begin(), waiters.end(), waiter), waiters.end());
  if (waiters.empty()) {
    node.waitersByTrack.erase(waitersIt);
  }
}

void MoQRelay::wakePendingRendezvousSubtree(
    PendingRendezvousNode& node,
    PendingRendezvousNode::WaiterList& toWake) {
  for (auto& [_, trackWaiters] : node.waitersByTrack) {
    toWake.insert(
        toWake.end(),
        std::make_move_iterator(trackWaiters.begin()),
        std::make_move_iterator(trackWaiters.end()));
  }
  node.waitersByTrack.clear();
  for (auto& [_, child] : node.children) {
    wakePendingRendezvousSubtree(*child, toWake);
  }
  node.children.clear();
}

void MoQRelay::applyFnAtNamespaceNode(
    const TrackNamespace& ns,
    folly::FunctionRef<void(PendingRendezvousNode&)> onNode) {
  auto* node = &pendingRendezvousRoot_;

  // We need to keep track of the path because we need to remove empty
  // nodes when we are done with signaling.
  std::vector<std::pair<PendingRendezvousNode*, std::string>> path;
  bool foundNamespace = true;
  for (const auto& part : ns.trackNamespace) {
    auto childIt = node->children.find(part);
    if (childIt == node->children.end()) {
      foundNamespace = false;
      break;
    }
    path.emplace_back(node, part);
    node = childIt->second.get();
  }

  if (foundNamespace) {
    onNode(*node);
  }

  for (auto it = path.rbegin(); it != path.rend() && node->empty(); ++it) {
    auto* parent = it->first;
    parent->children.erase(it->second);
    node = parent;
  }
}

void MoQRelay::wakePendingRendezvousForTrack(const FullTrackName& ftn) {
  PendingRendezvousNode::WaiterList toWake;
  applyFnAtNamespaceNode(ftn.trackNamespace, [&](PendingRendezvousNode& node) {
    auto waitersIt = node.waitersByTrack.find(ftn.trackName);
    if (waitersIt != node.waitersByTrack.end()) {
      toWake = std::move(waitersIt->second);
      node.waitersByTrack.erase(waitersIt);
    }
  });
  // signal() may resume the waiter inline, and its cleanup re-enters
  // erasePendingRendezvous(), so signal only once the walk is done.
  for (auto& waiter : toWake) {
    waiter->baton.signal();
  }
}

void MoQRelay::wakePendingRendezvousUnderNamespace(const TrackNamespace& ns) {
  PendingRendezvousNode::WaiterList toWake;
  applyFnAtNamespaceNode(ns, [&](PendingRendezvousNode& node) {
    wakePendingRendezvousSubtree(node, toWake);
  });
  for (auto& waiter : toWake) {
    waiter->baton.signal();
  }
}

folly::coro::movable_task<Publisher::SubscribeResult>
MoQRelay::subscribeToExistingRelaySubscription(
    SubscribeRequest subReq,
    std::shared_ptr<TrackConsumer> consumer,
    std::shared_ptr<MoQSession> downstreamSession) {
  auto subscriptionIt = subscriptions_.find(subReq.fullTrackName);
  XCHECK(subscriptionIt != subscriptions_.end())
      << "existing relay subscription required";

  // Coalesce with the existing relay subscription.
  if (!subscriptionIt->second.promise.isFulfilled()) {
    // this will throw if the dependent subscribe failed, which is good
    // because subscriptionIt will be invalid
    co_await subscriptionIt->second.promise.getFuture();
    subscriptionIt = subscriptions_.find(subReq.fullTrackName);
    if (subscriptionIt == subscriptions_.end()) {
      co_yield folly::coro::co_error(
          std::runtime_error("subscription is gone"));
    }
  }
  auto forwarder = subscriptionIt->second.forwarder;
  // Draft 22 accepts a filter entirely before Largest Object. Older drafts
  // refuse it, but only for a subscriber joining an existing subscription.
  // TODO: retire the asymmetry along with the drafts that need it.
  if (!useFillFetch(downstreamSession->getNegotiatedVersion())) {
    auto subEndGroup = subReq.filter.legacyEndGroup();
    if (forwarder->largest() && subEndGroup &&
        *subEndGroup < forwarder->largest()->group) {
      co_return folly::makeUnexpected(
          SubscribeError{
              subReq.requestID,
              SubscribeErrorCode::INVALID_RANGE,
              "Range in the past, use FETCH"});
      // start may be in the past, it will get adjusted forward to largest
    }
  }
  auto subscriber = forwarder->addSubscriber(
      downstreamSession->sessionId(), subReq, std::move(consumer));
  if (!subscriber) {
    XLOG(ERR) << "addSubscriber returned null (draining?) for "
              << subReq.fullTrackName << " reqID=" << subReq.requestID;
    co_return folly::makeUnexpected(
        SubscribeError{
            subReq.requestID,
            SubscribeErrorCode::INTERNAL_ERROR,
            "failed to add subscriber"});
  }
  XLOG(DBG4) << "added subscriber for ftn=" << subReq.fullTrackName;
  forwarder->tryProcessNewGroupRequest(subReq.params);
  // While a resume is pending, the SUBSCRIBE_OK waits for upstream's Largest,
  // as a resuming REQUEST_UPDATE_OK does.
  while (subscriber->forwarder) {
    auto ready = forwarder->joiningLocationReady(*subscriber);
    if (!ready) {
      break;
    }
    co_await std::move(*ready);
  }
  // A PUBLISH_DONE during the wait removes the subscriber.
  if (!subscriber->forwarder) {
    co_return folly::makeUnexpected(
        SubscribeError{
            subReq.requestID,
            SubscribeErrorCode::INTERNAL_ERROR,
            "subscription ended while resuming"});
  }
  // The SUBSCRIBE_OK reports where its joining FETCH ends.
  if (subscriber->joiningLocation) {
    subscriber->updateLargest(*subscriber->joiningLocation);
  }
  if (subReq.fill) {
    subscriber->requestFill(
        subReq.requestID, *subReq.fill, subscriber->subscribeOk().largest);
  }
  co_return subscriber;
}

folly::coro::movable_task<Publisher::SubscribeResult>
MoQRelay::subscribeToFirstRelaySubscription(
    SubscribeRequest subReq,
    std::shared_ptr<TrackConsumer> consumer,
    std::shared_ptr<MoQSession> downstreamSession,
    std::shared_ptr<MoQSession> upstreamSession) {
  // First downstream subscriber for this track — set up forwarder and
  // subscribe upstream.
  XCHECK(upstreamSession) << "upstreamSession required for first subscriber";
  XCHECK(downstreamSession)
      << "downstreamSession required for first subscriber";

  const bool downstreamIsV18Plus =
      getDraftMajorVersion(downstreamSession->getNegotiatedVersion()) >= 18;
  const bool upstreamIsV18Plus =
      getDraftMajorVersion(upstreamSession->getNegotiatedVersion()) >= 18;
  if (downstreamIsV18Plus || upstreamIsV18Plus) {
    subReq.params.eraseAllParamsOfType(
        TrackRequestParamKey::RENDEZVOUS_TIMEOUT);
  }

  auto upstreamSubReq = subReq;
  upstreamSubReq.priority = kDefaultUpstreamPriority;
  upstreamSubReq.groupOrder.reset();
  // We only subscribe upstream from the Next Object. This is to satisfy other
  // subscribers that join with narrower filters
  upstreamSubReq.filter = LocationFilter::nextObject();
  // The shared upstream subscription does not request a fill either;
  // downstream fills come from the cache and an upstream FETCH.
  // TODO: carry the first subscriber's FILL_PARAMETERS upstream once the
  // cache can take in an upstream fill.
  upstreamSubReq.fill.reset();
  auto forwarder = std::make_shared<MoQSubscriptionForwarder>(
      subReq.fullTrackName, std::nullopt);
  forwarder->setCallback(shared_from_this());
  forwarder->setReplaceDuplicateSubscriptions(replaceDuplicateSubscriptions_);
  subscriptions_.emplace(
      std::piecewise_construct,
      std::forward_as_tuple(subReq.fullTrackName),
      std::forward_as_tuple(forwarder, upstreamSession));
  // The iterator returned from emplace does not survive across coroutine
  // resumption, so both the guard and updating the RelaySubscription below
  // require another lookup in the subscriptions_ map.
  // A reconnecting publisher may replace this entry before we resume.
  auto g = folly::makeGuard([this,
                             trackName = subReq.fullTrackName,
                             weakForwarder = std::weak_ptr(forwarder)] {
    auto it = subscriptions_.find(trackName);
    if (it != subscriptions_.end() &&
        it->second.forwarder == weakForwarder.lock()) {
      it->second.promise.setException(std::runtime_error("failed"));
      XLOG(DBG4) << "Erasing subscription to " << it->first;
      subscriptions_.erase(it);
    } else {
      XLOG(DBG4) << "Skipping stale guard for " << trackName;
    }
  });
  // Add subscriber first in case objects come before subscribe OK.
  // Unlike subscribeToExistingRelaySubscription, an AbsoluteRange entirely in
  // the past isn't rejected with INVALID_RANGE here: the forwarder has no
  // largest() until the SUBSCRIBE_OK below, so the subscription just ends once
  // largest is known instead of telling the subscriber to FETCH.
  auto subscriber = forwarder->addSubscriber(
      downstreamSession->sessionId(), subReq, std::move(consumer));
  if (!subscriber) {
    XLOG(ERR) << "addSubscriber returned null (draining?) for "
              << subReq.fullTrackName << " reqID=" << subReq.requestID;
    co_return folly::makeUnexpected(
        SubscribeError{
            subReq.requestID,
            SubscribeErrorCode::INTERNAL_ERROR,
            "failed to add subscriber"});
  }
  XLOG(DBG4) << "added subscriber for ftn=" << subReq.fullTrackName;
  // As per the spec, we must set forward = true in the subscribe request
  // to the upstream.
  // But should we if this is forward=0?
  upstreamSubReq.forward = forwarder->numForwardingSubscribers() > 0;

  auto subRes = co_await upstreamSession->subscribe(
      upstreamSubReq, getSubscribeWriteback(subReq.fullTrackName, forwarder));
  if (subRes.hasError()) {
    co_return folly::makeUnexpected(SubscribeError(
        {subReq.requestID,
         subRes.error().errorCode,
         folly::to<std::string>(
             "upstream subscribe failed: ", subRes.error().reasonPhrase)}));
  }
  // is it more correct to co_await folly::coro::co_safe_point here?
  g.dismiss();
  auto largest = subRes.value()->subscribeOk().largest;
  if (largest) {
    forwarder->updateLargest(largest->group, largest->object);
    subscriber->updateLargest(*largest);
  }
  // Save upstream extensions to forwarder (and existing subscribers) and
  // cache
  auto& upstreamExtensions = subRes.value()->subscribeOk().extensions;
  forwarder->setExtensions(upstreamExtensions);
  if (cache_) {
    cache_->setTrackState(subReq.fullTrackName, largest, upstreamExtensions);
  }

  auto it = subscriptions_.find(subReq.fullTrackName);
  // There are cases that remove the subscription like failing to
  // publish a datagram that was received before the subscribeOK
  // and then gets flushed
  if (it == subscriptions_.end()) {
    XLOG(ERR) << "Subscription is GONE, returning exception";
    co_yield folly::coro::co_error(std::runtime_error("subscription is gone"));
  }
  if (it->second.forwarder != forwarder) {
    XLOG(ERR) << "Subscription replaced by reconnecting publisher: "
              << subReq.fullTrackName;
    co_return folly::makeUnexpected(
        SubscribeError{
            subReq.requestID,
            SubscribeErrorCode::INTERNAL_ERROR,
            "publisher reconnected during subscribe"});
  }
  auto& rsub = it->second;
  rsub.handle = std::move(subRes.value());
  // Record NGR as outstanding (no fire — it rides the outgoing SUBSCRIBE).
  forwarder->tryProcessNewGroupRequest(subReq.params, /*fire=*/false);
  rsub.promise.setValue(folly::unit);
  // Objects past upstream's Largest reached this subscriber live during the
  // co_await, so the fill uses upstream's Largest.
  if (subReq.fill) {
    subscriber->requestFill(subReq.requestID, *subReq.fill, largest);
  }
  co_return subscriber;
}

folly::coro::movable_task<Publisher::FetchResult> MoQRelay::fetch(
    std::shared_ptr<MoQSession> session,
    Fetch fetch,
    std::shared_ptr<FetchConsumer> consumer) {
  // check auth
  // get trackNamespace
  if (fetch.fullTrackName.trackNamespace.empty() &&
      !emptyNamespaceAllowed(session->getNegotiatedVersion())) {
    co_return folly::makeUnexpected(FetchError(
        {fetch.requestID,
         FetchErrorCode::DOES_NOT_EXIST,
         "namespace required"}));
  }

  auto [standalone, joining] = fetchType(fetch);
  if (joining && useFillFetch(session->getNegotiatedVersion())) {
    // Only a locally built request can reach here at draft 22.
    co_return folly::makeUnexpected(FetchError(
        {fetch.requestID,
         FetchErrorCode::NOT_SUPPORTED,
         "Joining FETCH retired, use a fill"}));
  }
  if (joining) {
    auto subscriptionIt = subscriptions_.find(fetch.fullTrackName);
    if (subscriptionIt == subscriptions_.end()) {
      XLOG(ERR) << "No subscription for joining fetch";
      // message error
      co_return folly::makeUnexpected(FetchError(
          {fetch.requestID,
           FetchErrorCode::DOES_NOT_EXIST,
           "No subscription for joining fetch"}));
    }
    const auto& upstream = subscriptionIt->second.upstream;
    // A draft 22 upstream refuses Joining FETCH, so resolve the join here once
    // the subscribe completes.
    if (!subscriptionIt->second.promise.isFulfilled() && upstream &&
        useFillFetch(upstream->getNegotiatedVersion())) {
      auto ready = co_await folly::coro::co_awaitTry(
          subscriptionIt->second.promise.getFuture());
      subscriptionIt = subscriptions_.find(fetch.fullTrackName);
      if (ready.hasException() || subscriptionIt == subscriptions_.end() ||
          !subscriptionIt->second.promise.isFulfilled()) {
        co_return folly::makeUnexpected(FetchError(
            {fetch.requestID,
             FetchErrorCode::INVALID_JOINING_REQUEST_ID,
             "Joined subscription failed"}));
      }
    }
    if (subscriptionIt->second.promise.isFulfilled()) {
      auto forwarder = subscriptionIt->second.forwarder;
      // A pending resume can raise the subscriber's joiningLocation.
      while (auto ready = forwarder->largestReady()) {
        co_await std::move(*ready);
      }
      auto res = forwarder->resolveJoiningFetch(session->sessionId(), *joining);
      if (res.hasError()) {
        co_return folly::makeUnexpected(res.error());
      }
      fetch.args = StandaloneFetch(res.value().start, res.value().end);
      joining = nullptr;
    } else {
      // Upstream is still resolving the subscribe, so its request ID does not
      // exist yet. Leave this unset: MoQSession matches an unnamed joining
      // FETCH to the pending SUBSCRIBE for the same track when it sends.
      joining->joiningRequestID.reset();
    }
  }

  std::shared_ptr<MoQSession> upstreamSession;
  auto subscriptionIt = subscriptions_.find(fetch.fullTrackName);
  if (subscriptionIt != subscriptions_.end()) {
    upstreamSession = subscriptionIt->second.upstream;
    if (standalone && subscriptionIt->second.promise.isFulfilled()) {
      auto largest = subscriptionIt->second.forwarder->largest();
      if (largest && *largest < standalone->start) {
        co_return folly::makeUnexpected(FetchError(
            {fetch.requestID,
             FetchErrorCode::INVALID_RANGE,
             "Fetch starts after the Largest Object"}));
      }
    }
  }
  if (!upstreamSession) {
    upstreamSession =
        findPublishNamespaceSession(fetch.fullTrackName.trackNamespace);
    if (!upstreamSession) {
      co_return folly::makeUnexpected(FetchError(
          {fetch.requestID,
           FetchErrorCode::DOES_NOT_EXIST,
           "no upstream for fetch"}));
    }
  }
  if (session.get() == upstreamSession.get()) {
    co_return folly::makeUnexpected(FetchError(
        {fetch.requestID, FetchErrorCode::INTERNAL_ERROR, "self fetch"}));
  }
  fetch.priority = kDefaultUpstreamPriority;
  if (!cache_ || joining) {
    // We can't use the cache on an unresolved joining fetch - we don't know
    // which objects are being requested.  However, once we have that resolved,
    // we SHOULD be able to serve from cache.
    if (standalone) {
      XLOG(DBG1) << "Upstream fetch {" << standalone->start.group << ","
                 << standalone->start.object << "}.." << standalone->end.group
                 << "," << standalone->end.object << "}";
    }
    co_return co_await upstreamSession->fetch(fetch, std::move(consumer));
  }
  co_return co_await cache_->fetch(
      fetch, std::move(consumer), std::move(upstreamSession));
}

folly::coro::movable_task<Publisher::TrackStatusResult> MoQRelay::trackStatus(
    std::shared_ptr<MoQSession> session,
    TrackStatus trackStatus) {
  XLOG(DBG1) << __func__ << " ftn=" << trackStatus.fullTrackName;

  if (trackStatus.fullTrackName.trackNamespace.empty() &&
      !emptyNamespaceAllowed(session->getNegotiatedVersion())) {
    co_return folly::makeUnexpected(TrackStatusError(
        {trackStatus.requestID,
         TrackStatusErrorCode::DOES_NOT_EXIST,
         "namespace required"}));
  }

  auto subscriptionIt = subscriptions_.find(trackStatus.fullTrackName);
  if (subscriptionIt != subscriptions_.end() &&
      subscriptionIt->second.forwarder->numForwardingSubscribers() > 0) {
    // We have active subscription - answer directly from local forwarder state
    auto& subscription = subscriptionIt->second;
    auto& forwarder = subscription.forwarder;

    TrackStatusOk trackStatusOk;
    trackStatusOk.requestID = trackStatus.requestID;
    trackStatusOk.groupOrder = forwarder->groupOrder();
    trackStatusOk.trackProperties = forwarder->extensions();
    if (!getPublisherGroupOrder(trackStatusOk.trackProperties)) {
      trackStatusOk.trackProperties.insertMutableExtension(
          Extension{
              kPublisherGroupOrderExtensionType,
              folly::to_underlying(forwarder->groupOrder())});
    }
    trackStatusOk.largest = forwarder->largest();

    XLOG(DBG1) << "Returning local track status for "
               << trackStatus.fullTrackName;
    co_return trackStatusOk;
  } else {
    // No subscription - forward to upstream
    auto upstreamSession =
        findPublishNamespaceSession(trackStatus.fullTrackName.trackNamespace);

    if (!upstreamSession) {
      XLOG(DBG1) << "No upstream session for track: "
                 << trackStatus.fullTrackName;
      co_return folly::makeUnexpected(
          TrackStatusError{
              trackStatus.requestID,
              TrackStatusErrorCode::DOES_NOT_EXIST,
              "no such namespace or track"});
    }

    // Forward the trackStatus request to the upstream publisher session
    auto result = co_await upstreamSession->trackStatus(trackStatus);

    if (result.hasError()) {
      XLOG(DBG1) << "Upstream trackStatus failed: "
                 << result.error().reasonPhrase;
    } else {
      XLOG(DBG1) << "Upstream trackStatus succeeded";
    }
    co_return result;
  }
}

void MoQRelay::onEmpty(MoQSubscriptionForwarder* forwarder) {
  auto subscriptionIt = subscriptions_.find(forwarder->fullTrackName());
  if (subscriptionIt == subscriptions_.end()) {
    return;
  }
  auto& subscription = subscriptionIt->second;

  if (!subscription.handle) {
    // Handle is null - publisher terminated via FilterConsumer
    XLOG(INFO) << "Publisher terminated for " << subscriptionIt->first;
    subscriptions_.erase(subscriptionIt);
    return;
  }

  // Handle exists - just last subscriber left
  XLOG(INFO) << "Last subscriber removed for " << subscriptionIt->first;
  if (subscription.isPublish) {
    // if it's publish, don't unsubscribe, just subscribeUpdate forward=false
    XLOG(DBG1) << "Updating upstream subscription forward=false";
    auto exec = subscription.upstream->getExecutor();
    co_withExecutor(
        exec, doSubscribeUpdate(subscription.handle, /*forward=*/false))
        .start();
  } else {
    subscription.handle->unsubscribe();
    XLOG(DBG4) << "Erasing subscription to " << subscriptionIt->first;
    subscriptions_.erase(subscriptionIt);
  }
}

void MoQRelay::forwardChanged(
    MoQSubscriptionForwarder* forwarder,
    bool /*forward*/,
    MoQSubscriptionForwarder::LargestPromise largest) {
  auto subscriptionIt = subscriptions_.find(forwarder->fullTrackName());
  if (subscriptionIt == subscriptions_.end()) {
    return;
  }
  auto& subscription = subscriptionIt->second;
  if (!subscription.promise.isFulfilled()) {
    // Ignore: it's the first subscriber, forward update not needed
    return;
  }
  if (!subscription.handle) {
    // Publisher terminated (onPublishDone cleared handle/upstream)
    XLOG(DBG4) << "Ignoring forward change for " << subscriptionIt->first
               << " - publisher terminated";
    return;
  }
  XLOG(INFO) << "Updating forward for " << subscriptionIt->first
             << " numForwardingSubs=" << forwarder->numForwardingSubscribers();

  // The cache takes upstream's Largest before waiters resume, so a FETCH for
  // the paused range is not cut short at the cache's older Largest.
  auto updateCache =
      [weakSelf = weak_from_this(),
       ftn = forwarder->fullTrackName()](AbsoluteLocation upstreamLargest) {
        if (auto self = weakSelf.lock(); self && self->cache_) {
          self->cache_->updateLargest(ftn, upstreamLargest);
        }
      };
  auto exec = subscription.upstream->getExecutor();
  co_withExecutor(
      exec,
      doSubscribeUpdate(
          subscription.handle,
          /*forward=*/forwarder->numForwardingSubscribers() > 0,
          std::move(largest),
          std::move(updateCache)))
      .start();
}

void MoQRelay::newGroupRequested(
    MoQSubscriptionForwarder* forwarder,
    uint64_t group) {
  auto subscriptionIt = subscriptions_.find(forwarder->fullTrackName());
  if (subscriptionIt == subscriptions_.end()) {
    return;
  }
  auto& subscription = subscriptionIt->second;
  // Check if handle is still valid (publisher may have terminated)
  if (!subscription.handle) {
    XLOG(DBG4) << "Ignoring NEW_GROUP_REQUEST for " << subscriptionIt->first
               << " - publisher terminated";
    return;
  }
  XLOG(INFO) << "New group request detected for " << subscriptionIt->first;

  auto exec = subscription.upstream->getExecutor();
  auto handle = subscription.handle;
  co_withExecutor(exec, doNewGroupRequestUpdate(std::move(handle), group))
      .start();
}

// Serves the fill through MoQRelay::fetch: from the cache, else upstream.
void MoQRelay::fillRequested(
    MoQSubscriptionForwarder* /*forwarder*/,
    std::shared_ptr<TrackConsumer> consumer,
    Fetch fetch) {
  auto session = MoQSession::getRequestSession();
  if (!session) {
    XLOG(ERR) << "Fill requested outside a session id=" << fetch.requestID;
    return;
  }
  serveFillFromFetch(
      session->getExecutor(),
      [self = shared_from_this(), session](
          Fetch fetch, std::shared_ptr<FetchConsumer> fill) {
        return self->fetch(session, std::move(fetch), std::move(fill));
      },
      std::move(consumer),
      std::move(fetch));
}

// A session calls its handler only while it is alive.
folly::coro::movable_task<Publisher::SubscribeResult>
MoQRelay::SessionHandler::subscribe(
    SubscribeRequest subReq,
    std::shared_ptr<TrackConsumer> consumer) {
  auto session = getSession();
  XCHECK(session);
  return relay_->subscribe(
      std::move(session), std::move(subReq), std::move(consumer));
}

folly::coro::movable_task<Publisher::FetchResult>
MoQRelay::SessionHandler::fetch(
    Fetch fetch,
    std::shared_ptr<FetchConsumer> consumer) {
  auto session = getSession();
  XCHECK(session);
  return relay_->fetch(
      std::move(session), std::move(fetch), std::move(consumer));
}

folly::coro::movable_task<Publisher::SubscribeNamespaceResult>
MoQRelay::SessionHandler::subscribeNamespace(
    SubscribeNamespace subAnn,
    std::shared_ptr<NamespacePublishHandle> namespacePublishHandle) {
  auto session = getSession();
  XCHECK(session);
  return relay_->subscribeNamespace(
      std::move(session), std::move(subAnn), std::move(namespacePublishHandle));
}

folly::coro::movable_task<Publisher::SubscribeTracksResult>
MoQRelay::SessionHandler::subscribeTracks(
    SubscribeTracks subTracks,
    std::shared_ptr<TracksPublishHandle> tracksPublishHandle) {
  auto session = getSession();
  XCHECK(session);
  return relay_->subscribeTracks(
      std::move(session), std::move(subTracks), std::move(tracksPublishHandle));
}

folly::coro::movable_task<Publisher::TrackStatusResult>
MoQRelay::SessionHandler::trackStatus(TrackStatus req) {
  auto session = getSession();
  XCHECK(session);
  return relay_->trackStatus(std::move(session), std::move(req));
}

folly::coro::movable_task<Subscriber::PublishNamespaceResult>
MoQRelay::SessionHandler::publishNamespace(
    PublishNamespace ann,
    std::shared_ptr<Subscriber::PublishNamespaceCallback> callback) {
  auto session = getSession();
  XCHECK(session);
  return relay_->publishNamespace(
      std::move(session), std::move(ann), std::move(callback));
}

Subscriber::PublishResult MoQRelay::SessionHandler::publish(
    PublishRequest pubReq,
    std::shared_ptr<Publisher::SubscriptionHandle> handle) {
  auto session = getSession();
  XCHECK(session);
  return relay_->publish(
      std::move(session), std::move(pubReq), std::move(handle));
}

} // namespace moxygen
