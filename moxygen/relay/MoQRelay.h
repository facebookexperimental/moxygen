/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <folly/Function.h>
#include <folly/coro/SharedPromise.h>
#include "moxygen/MoQSession.h"
#include "moxygen/relay/MoQCache.h"
#include "moxygen/relay/MoQSubscriptionForwarder.h"
#include "moxygen/util/TimedBaton.h"

#include <folly/container/F14Map.h>

namespace moxygen {

// One relay serves every peer. It is not a Publisher/Subscriber itself: the
// role verbs need to know which peer is calling, so a per-session
// MoQRelay::SessionHandler is registered on each session and passes it in.
class MoQRelay : public std::enable_shared_from_this<MoQRelay>,
                 public MoQSubscriptionForwarder::Callback {
 public:
  using SubscribeResult = Publisher::SubscribeResult;
  using FetchResult = Publisher::FetchResult;
  using SubscribeNamespaceResult = Publisher::SubscribeNamespaceResult;
  using SubscribeTracksResult = Publisher::SubscribeTracksResult;
  using PublishResult = Subscriber::PublishResult;

  explicit MoQRelay(
      size_t maxCachedTracks = kDefaultMaxCachedTracks,
      size_t maxCachedGroupsPerTrack = kDefaultMaxCachedGroupsPerTrack) {
    if (maxCachedTracks > 0) {
      cache_ =
          std::make_unique<MoQCache>(maxCachedTracks, maxCachedGroupsPerTrack);
    }
  }

  void setAllowedNamespacePrefix(TrackNamespace allowed) {
    allowedNamespacePrefix_ = std::move(allowed);
  }

  void setReplaceDuplicateSubscriptions(bool replace) {
    replaceDuplicateSubscriptions_ = replace;
  }

  folly::coro::movable_task<SubscribeResult> subscribe(
      std::shared_ptr<MoQSession> session,
      SubscribeRequest subReq,
      std::shared_ptr<TrackConsumer> consumer);

  folly::coro::movable_task<FetchResult> fetch(
      std::shared_ptr<MoQSession> session,
      Fetch fetch,
      std::shared_ptr<FetchConsumer> consumer);

  folly::coro::movable_task<SubscribeNamespaceResult> subscribeNamespace(
      std::shared_ptr<MoQSession> session,
      SubscribeNamespace subNs,
      std::shared_ptr<Publisher::NamespacePublishHandle>
          namespacePublishHandle);

  folly::coro::movable_task<SubscribeTracksResult> subscribeTracks(
      std::shared_ptr<MoQSession> session,
      SubscribeTracks subTracks,
      std::shared_ptr<Publisher::TracksPublishHandle> tracksPublishHandle);

  folly::coro::movable_task<Subscriber::PublishNamespaceResult>
  publishNamespace(
      std::shared_ptr<MoQSession> session,
      PublishNamespace pubNs,
      std::shared_ptr<Subscriber::PublishNamespaceCallback> callback);

  PublishResult publish(
      std::shared_ptr<MoQSession> session,
      PublishRequest pubReq,
      std::shared_ptr<Publisher::SubscriptionHandle> handle);

  folly::coro::movable_task<Publisher::TrackStatusResult> trackStatus(
      std::shared_ptr<MoQSession> session,
      TrackStatus req);

  // The per-session handler registered on a session, which supplies the peer
  // to each relay verb. Register the same instance for both roles.
  class SessionHandler : public Publisher,
                         public Subscriber,
                         public SessionScoped {
   public:
    explicit SessionHandler(std::shared_ptr<MoQRelay> relay)
        : relay_(std::move(relay)) {}

    folly::coro::movable_task<Publisher::SubscribeResult> subscribe(
        SubscribeRequest subReq,
        std::shared_ptr<TrackConsumer> consumer) override;

    folly::coro::movable_task<Publisher::FetchResult> fetch(
        Fetch fetch,
        std::shared_ptr<FetchConsumer> consumer) override;

    folly::coro::movable_task<Publisher::SubscribeNamespaceResult>
    subscribeNamespace(
        SubscribeNamespace subAnn,
        std::shared_ptr<NamespacePublishHandle> namespacePublishHandle)
        override;

    folly::coro::movable_task<Publisher::SubscribeTracksResult> subscribeTracks(
        SubscribeTracks subTracks,
        std::shared_ptr<TracksPublishHandle> tracksPublishHandle =
            nullptr) override;

    folly::coro::movable_task<Publisher::TrackStatusResult> trackStatus(
        TrackStatus req) override;

    folly::coro::movable_task<Subscriber::PublishNamespaceResult>
    publishNamespace(
        PublishNamespace ann,
        std::shared_ptr<Subscriber::PublishNamespaceCallback> callback)
        override;

    Subscriber::PublishResult publish(
        PublishRequest pubReq,
        std::shared_ptr<Publisher::SubscriptionHandle> handle =
            nullptr) override;

    void goaway(Goaway goaway) override {
      XLOG(INFO) << "Processing goaway uri=" << goaway.newSessionUri;
    }

   private:
    std::shared_ptr<MoQRelay> relay_;
  };

  static std::shared_ptr<SessionHandler> makeSessionHandler(
      std::shared_ptr<MoQRelay> relay) {
    return std::make_shared<SessionHandler>(std::move(relay));
  }

  // The PUBLISH_NAMESPACE handle handed back to an announcing peer. One per
  // peer: NamespaceNode is shared, so it cannot tell who is calling, and a
  // peer that has since been replaced must not cancel its successor.
  class PeerNamespaceHandle : public Subscriber::PublishNamespaceHandle {
   public:
    PeerNamespaceHandle(
        std::shared_ptr<MoQRelay> relay,
        TrackNamespace trackNamespace,
        SessionId sessionId,
        PublishNamespaceOk ok)
        : Subscriber::PublishNamespaceHandle(std::move(ok)),
          relay_(std::move(relay)),
          trackNamespace_(std::move(trackNamespace)),
          sessionId_(sessionId) {}

    void publishNamespaceDone(
        ResetStreamErrorCode /*code*/ =
            ResetStreamErrorCode::CANCELLED) override {
      relay_->publishNamespaceDone(trackNamespace_, sessionId_);
    }

    folly::coro::movable_task<RequestUpdateResult> requestUpdate(
        RequestUpdate reqUpdate) override {
      co_return folly::makeUnexpected(
          RequestError{
              reqUpdate.requestID,
              RequestErrorCode::NOT_SUPPORTED,
              "REQUEST_UPDATE not supported for relay PUBLISH_NAMESPACE"});
    }

   private:
    std::shared_ptr<MoQRelay> relay_;
    TrackNamespace trackNamespace_;
    SessionId sessionId_;
  };

  std::shared_ptr<MoQSession> findPublishNamespaceSession(
      const TrackNamespace& ns);

  // Wrapper for compatibility - returns single session as vector
  std::vector<std::shared_ptr<MoQSession>> findPublishNamespaceSessions(
      const TrackNamespace& ns) {
    auto session = findPublishNamespaceSession(ns);
    if (session) {
      return {session};
    }
    return {};
  }

  // Test accessor: check if a publish exists and return node/publish state
  struct PublishState {
    bool nodeExists{false};                       // true if tree node exists
    std::shared_ptr<MoQSession> session{nullptr}; // publish session if exists
  };
  PublishState findPublishState(const FullTrackName& ftn);

 private:
  class NamespaceSubscription;
  class TracksSubscription;
  class TerminationFilter;

  void unsubscribeNamespace(
      const TrackNamespace& prefix,
      std::shared_ptr<MoQSession> session);

  // Draft 18+
  void unsubscribeTracks(
      const TrackNamespace& prefix,
      std::shared_ptr<MoQSession> session);

  void onPublishDoneImpl(const FullTrackName& ftn);

  static bool emptyNamespaceAllowed(uint64_t version);

  // A node in the namespace tree. Shared by every peer under that namespace,
  // so it is not the handle any of them holds -- see PeerNamespaceHandle.
  struct NamespaceNode {
    explicit NamespaceNode(NamespaceNode* parent = nullptr) : parent_(parent) {}

    // Helper to check if THIS node (excluding children) has content
    bool hasLocalSessions() const {
      return !publishes.empty() || !sessions.empty() ||
          sourceSession != nullptr;
    }

    // Check if node should be kept (has content OR non-empty children)
    bool shouldKeep() const {
      return hasLocalSessions() || activeChildCount_ > 0;
    }

    folly::F14FastMap<std::string, std::shared_ptr<NamespaceNode>> children;

    // Maps a track name to a the session performing the PUBLISH
    folly::F14FastMap<std::string, std::shared_ptr<MoQSession>> publishes;

    struct NamespaceSubscriberInfo {
      bool forward{true};
      SubscribeNamespaceOptions options{SubscribeNamespaceOptions::BOTH};
      // Handle for sending NAMESPACE / NAMESPACE_DONE on the bidi stream.
      std::shared_ptr<Publisher::NamespacePublishHandle> namespacePublishHandle;
      // Draft 18+ only: handle for SUBSCRIBE_TRACKS response-stream followups.
      std::shared_ptr<Publisher::TracksPublishHandle> tracksPublishHandle;
      // The namespace prefix this subscriber used for SUBSCRIBE_NAMESPACE
      TrackNamespace trackNamespacePrefix;
      // Draft 22+: whether SUBSCRIBE_TRACKS requested Track Properties in
      // resulting PUBLISH messages.
      bool includeProperties{true};
      // SUBSCRIBE_TRACKS settings copied into future PUBLISH messages; absent
      // for SUBSCRIBE_NAMESPACE subscribers.
      std::optional<TrackRequestParameters> subscribeTracksSettings;
    };

    // Sessions with a SUBSCRIBE_NAMESPACE here, with their preferences
    folly::F14FastMap<std::shared_ptr<MoQSession>, NamespaceSubscriberInfo>
        sessions;
    // The session that PUBLISH_NAMESPACEd this node
    std::shared_ptr<MoQSession> sourceSession;
    std::shared_ptr<Subscriber::PublishNamespaceCallback>
        publishNamespaceCallback;

    // Pruning support: parent pointer and active child count
    NamespaceNode* parent_{nullptr}; // back link (raw pointer, parent owns us)
    size_t activeChildCount_{0};     // count of children with content

    friend class MoQRelay;

    void incrementActiveChildren();
    void decrementActiveChildren();
    void tryPruneChild(const std::string& childKey);
  };

  // We maintain two separate prefix trees, one for SUBSCRIBE_NAMESPACE,
  // and one for SUBSCRIBE_TRACKS. In the SUBSCRIBE_TRACKS tree, only
  // `children` and `sessions` are populated.
  NamespaceNode publishNamespaceRoot_;
  NamespaceNode tracksSubscriberRoot_;
  std::shared_ptr<NamespaceNode> findNamespaceNode(
      const TrackNamespace& ns,
      bool createMissingNodes = false,
      std::vector<std::pair<
          std::shared_ptr<MoQSession>,
          NamespaceNode::NamespaceSubscriberInfo>>* sessions = nullptr) {
    return findInTree(publishNamespaceRoot_, ns, createMissingNodes, sessions);
  }

  // Draft 18+: same lookup, but in the tracks-subscriber tree.
  std::shared_ptr<NamespaceNode> findTracksSubscriberNode(
      const TrackNamespace& ns,
      bool createMissingNodes = false,
      std::vector<std::pair<
          std::shared_ptr<MoQSession>,
          NamespaceNode::NamespaceSubscriberInfo>>* sessions = nullptr) {
    return findInTree(tracksSubscriberRoot_, ns, createMissingNodes, sessions);
  }

  std::shared_ptr<NamespaceNode> findInTree(
      NamespaceNode& root,
      const TrackNamespace& ns,
      bool createMissingNodes,
      std::vector<std::pair<
          std::shared_ptr<MoQSession>,
          NamespaceNode::NamespaceSubscriberInfo>>* sessions);

  // Generic per-session prefix-overlap check within a subscriber tree
  // (SUBSCRIBE_NAMESPACE or SUBSCRIBE_TRACKS).
  bool hasOverlappingSubscription(
      const NamespaceNode& root,
      const TrackNamespace& prefix,
      std::shared_ptr<MoQSession> session) const;
  bool hasSessionInSubtree(
      const NamespaceNode& node,
      std::shared_ptr<MoQSession> session) const;

  // Draft §10.9.2: move an established SUBSCRIBE_NAMESPACE / SUBSCRIBE_TRACKS
  // registration to a new Track Namespace Prefix within its subscriber tree,
  // enforcing the per-session overlap restriction. Returns PREFIX_OVERLAP and
  // leaves the original registration intact if the new prefix overlaps another
  // active subscription of the same type in the session.
  folly::Expected<folly::Unit, RequestErrorCode> updateSubscriptionPrefix(
      NamespaceNode& root,
      const TrackNamespace& oldPrefix,
      const TrackNamespace& newPrefix,
      const std::shared_ptr<MoQSession>& session);
  // Applies updated forwarding and subscription settings before backfilling
  // newly matched tracks; existing subscriptions are unaffected.
  folly::Expected<folly::Unit, RequestErrorCode> updateSubscribeTracks(
      const TrackNamespace& oldPrefix,
      const TrackNamespace& newPrefix,
      const std::shared_ptr<MoQSession>& session,
      const RequestUpdate& requestUpdate);
  folly::Expected<folly::Unit, RequestErrorCode>
  updateNamespaceSubscriptionPrefix(
      const TrackNamespace& oldPrefix,
      const TrackNamespace& newPrefix,
      const std::shared_ptr<MoQSession>& session);
  // Selects which subscriber tree a prefix update applies to.
  enum class PrefixUpdateKind { Tracks, Namespace };
  // Shared REQUEST_UPDATE handling for the SUBSCRIBE_TRACKS and
  // SUBSCRIBE_NAMESPACE handles: extracts and decodes the
  // TRACK_NAMESPACE_PREFIX parameter and moves the registration (which
  // backfills newly-matched content). For SUBSCRIBE_TRACKS it also applies the
  // FORWARD parameter, which updates the Forwarding State on future matching
  // subscriptions (existing subscriptions are unaffected) and may appear with
  // or without a prefix change. Returns the (possibly unchanged) prefix on
  // success or a per-request error to relay back to the peer.
  folly::Expected<TrackNamespace, RequestError> applySubscriptionUpdate(
      const RequestUpdate& reqUpdate,
      const TrackNamespace& currentPrefix,
      const std::shared_ptr<MoQSession>& session,
      PrefixUpdateKind kind);

  static bool updateSubscribeTracksSettings(
      std::optional<TrackRequestParameters>& subscribeTracksSettings,
      const RequestUpdate& requestUpdate,
      uint64_t version);

  struct RelaySubscription {
    RelaySubscription(
        std::shared_ptr<MoQSubscriptionForwarder> f,
        std::shared_ptr<MoQSession> u)
        : forwarder(std::move(f)), upstream(std::move(u)) {}

    std::shared_ptr<MoQSubscriptionForwarder> forwarder;
    std::shared_ptr<MoQSession> upstream;
    std::shared_ptr<Publisher::SubscriptionHandle> handle;
    folly::coro::SharedPromise<folly::Unit> promise;
    bool isPublish{false};
  };

  folly::coro::movable_task<Publisher::SubscribeResult>
  subscribeToExistingRelaySubscription(
      SubscribeRequest subReq,
      std::shared_ptr<TrackConsumer> consumer,
      std::shared_ptr<MoQSession> downstreamSession);

  folly::coro::movable_task<Publisher::SubscribeResult>
  subscribeToFirstRelaySubscription(
      SubscribeRequest subReq,
      std::shared_ptr<TrackConsumer> consumer,
      std::shared_ptr<MoQSession> downstreamSession,
      std::shared_ptr<MoQSession> upstreamSession);

  void onEmpty(MoQSubscriptionForwarder* forwarder) override;
  void forwardChanged(
      MoQSubscriptionForwarder* forwarder,
      bool forward,
      MoQSubscriptionForwarder::LargestPromise largest) override;
  void newGroupRequested(MoQSubscriptionForwarder* forwarder, uint64_t group)
      override;
  void fillRequested(
      MoQSubscriptionForwarder* forwarder,
      std::shared_ptr<TrackConsumer> consumer,
      Fetch fetch) override;

  folly::coro::movable_task<void> publishToSession(
      std::shared_ptr<MoQSession> session,
      std::shared_ptr<MoQSubscriptionForwarder> forwarder,
      bool forward,
      TrackNamespace trackNamespacePrefix = {},
      std::shared_ptr<Publisher::TracksPublishHandle> tracksPublishHandle =
          nullptr,
      bool includeProperties = true,
      std::optional<TrackRequestParameters> subscribeTracksSettings =
          std::nullopt);

  // Emit PUBLISH to `session` for every already-published track matching
  // `prefix`. Tracks under `skipUnderPrefix` are skipped -- they are already
  // being forwarded to this session via a prior prefix, so re-publishing would
  // emit a duplicate PUBLISH. Used by the initial SUBSCRIBE_TRACKS (no skip)
  // and by REQUEST_UPDATE prefix moves (skip the outgoing prefix's subtree).
  void publishExistingMatchingTracks(
      const std::shared_ptr<MoQSession>& session,
      const TrackNamespace& prefix,
      bool forward,
      const std::shared_ptr<Publisher::TracksPublishHandle>&
          tracksPublishHandle,
      const TrackNamespace* skipUnderPrefix = nullptr,
      bool includeProperties = true,
      std::optional<TrackRequestParameters> subscribeTracksSettings =
          std::nullopt);

  // Namespace-tree analog of publishExistingMatchingTracks: replays existing
  // PUBLISH_NAMESPACEs and matching PUBLISHes under `prefix` to a
  // SUBSCRIBE_NAMESPACE subscriber, honoring `options`.
  // Tracks/namespaces under `skipUnderPrefix` are skipped -- already delivered
  // via a prior prefix. Used by the initial SUBSCRIBE_NAMESPACE (no skip) and
  // by REQUEST_UPDATE prefix moves (skip the outgoing prefix's subtree).
  void publishExistingMatchingNamespaces(
      const std::shared_ptr<MoQSession>& session,
      const TrackNamespace& prefix,
      bool forward,
      SubscribeNamespaceOptions options,
      const std::shared_ptr<Publisher::NamespacePublishHandle>&
          namespacePublishHandle,
      const TrackNamespace* skipUnderPrefix = nullptr);

  void publishBlockedToTracksSubscriber(
      const TrackNamespace& trackNamespacePrefix,
      const FullTrackName& ftn,
      const std::shared_ptr<Publisher::TracksPublishHandle>&
          tracksPublishHandle) const;

  // onLargest sees the Largest in upstream's REQUEST_UPDATE_OK before
  // `largest` completes.
  folly::coro::movable_task<void> doSubscribeUpdate(
      std::shared_ptr<Publisher::SubscriptionHandle> handle,
      bool forward,
      MoQSubscriptionForwarder::LargestPromise largest = {},
      folly::Function<void(AbsoluteLocation)> onLargest = nullptr);

  folly::coro::movable_task<void> doPublishForwardUpdate(
      std::shared_ptr<Publisher::SubscriptionHandle> handle,
      bool forward);

  folly::coro::movable_task<void> doNewGroupRequestUpdate(
      std::shared_ptr<Publisher::SubscriptionHandle> handle,
      uint64_t newGroupRequestValue);

  void publishNamespaceDone(
      const TrackNamespace& trackNamespace,
      SessionId publisherId);

  struct PendingRendezvous {
    SubscribeRequest subReq;
    std::shared_ptr<TrackConsumer> consumer;
    std::shared_ptr<MoQSession> downstreamSession;

    // The baton is signaled when one of the following happens:
    // (1) A peer PUBLISHes the exact track
    // (2) A peer PUBLISH_NAMESPACEs a namespace that contains the track
    TimedBaton baton;
  };

  struct PendingRendezvousNode {
    using WaiterList = std::vector<std::shared_ptr<PendingRendezvous>>;

    bool empty() const {
      return children.empty() && waitersByTrack.empty();
    }

    folly::F14FastMap<std::string, std::unique_ptr<PendingRendezvousNode>>
        children;
    folly::F14FastMap<std::string, WaiterList> waitersByTrack;
  };

  void addPendingRendezvous(
      const FullTrackName& ftn,
      const std::shared_ptr<PendingRendezvous>& waiter);
  PendingRendezvousNode& findOrCreatePendingRendezvousNode(
      const TrackNamespace& ns);

  void erasePendingRendezvous(
      const FullTrackName& ftn,
      const std::shared_ptr<PendingRendezvous>& waiter);

  void erasePendingRendezvousFromNode(
      PendingRendezvousNode& node,
      const FullTrackName& ftn,
      size_t namespaceIndex,
      const std::shared_ptr<PendingRendezvous>& waiter);
  static void wakePendingRendezvousSubtree(
      PendingRendezvousNode& node,
      PendingRendezvousNode::WaiterList& toWake);

  void applyFnAtNamespaceNode(
      const TrackNamespace& ns,
      folly::FunctionRef<void(PendingRendezvousNode&)> onNode);

  void wakePendingRendezvousForTrack(const FullTrackName& ftn);

  void wakePendingRendezvousUnderNamespace(const TrackNamespace& ns);

  TrackNamespace allowedNamespacePrefix_;
  bool replaceDuplicateSubscriptions_{false};
  folly::F14FastMap<FullTrackName, RelaySubscription, FullTrackName::hash>
      subscriptions_;
  PendingRendezvousNode pendingRendezvousRoot_;

  std::shared_ptr<TrackConsumer> getSubscribeWriteback(
      const FullTrackName& ftn,
      std::shared_ptr<TrackConsumer> consumer);
  std::unique_ptr<MoQCache> cache_;
};

} // namespace moxygen
