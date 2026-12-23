/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include "moxygen/MoQLocation.h"
#include "moxygen/MoQSession.h"

#include <folly/container/F14Set.h>
#include <folly/futures/SharedPromise.h>
#include <folly/hash/Hash.h>

namespace moxygen {

class MoQSubscriptionForwarder : public TrackConsumer {
 public:
  explicit MoQSubscriptionForwarder(
      FullTrackName ftn,
      std::optional<AbsoluteLocation> largest = std::nullopt);

  ~MoQSubscriptionForwarder() override;
  MoQSubscriptionForwarder(const MoQSubscriptionForwarder&) = delete;
  MoQSubscriptionForwarder& operator=(const MoQSubscriptionForwarder&) = delete;
  MoQSubscriptionForwarder(MoQSubscriptionForwarder&&) = delete;
  MoQSubscriptionForwarder& operator=(MoQSubscriptionForwarder&&) = delete;

  const FullTrackName& fullTrackName() const {
    return fullTrackName_;
  }

  GroupOrder groupOrder() const {
    return groupOrder_;
  }

  // Deprecated: use setExtensions instead, which extracts group order
  // internally
  void setGroupOrder(GroupOrder order) {
    groupOrder_ = order;
  }

  // Deprecated: delivery timeout is now carried in extensions
  void setDeliveryTimeout(uint64_t timeout);

  void setExtensions(Extensions extensions);

  const Extensions& extensions() const {
    return extensions_;
  }

  // Extract the NEW_GROUP_REQUEST param from `params`, check if it should
  // be forwarded upstream, record it as outstanding, and optionally fire
  // the newGroupRequested callback.  Pass fire=false when the NGR already
  // rides an outgoing SUBSCRIBE and no extra REQUEST_UPDATE is needed.
  void tryProcessNewGroupRequest(const Parameters& params, bool fire = true);

  void setLargest(AbsoluteLocation largest);

  std::optional<AbsoluteLocation> largest() {
    applyFulfilledLargest();
    return largest_;
  }

  // The source's Largest Object once it forwards again. Resuming subscribers
  // wait until complete(). Destroying it completes it empty. complete() can
  // run on any thread. Waiters resume on their own executor.
  class LargestPromise {
   public:
    using State = folly::SharedPromise<std::optional<AbsoluteLocation>>;

    // Empty: complete() does nothing.
    LargestPromise() = default;
    explicit LargestPromise(std::shared_ptr<State> state)
        : state_(std::move(state)) {}
    LargestPromise(LargestPromise&&) noexcept = default;
    LargestPromise& operator=(LargestPromise&& other) noexcept {
      if (this != &other) {
        complete(std::nullopt);
        state_ = std::move(other.state_);
      }
      return *this;
    }
    LargestPromise(const LargestPromise&) = delete;
    LargestPromise& operator=(const LargestPromise&) = delete;
    ~LargestPromise() {
      complete(std::nullopt);
    }

    void complete(std::optional<AbsoluteLocation> largest) {
      if (auto state = std::exchange(state_, nullptr)) {
        state->setValue(largest);
      }
    }

   private:
    std::shared_ptr<State> state_;
  };

  class Callback {
   public:
    virtual ~Callback() = default;
    virtual void onEmpty(MoQSubscriptionForwarder*) = 0;
    // Fires after a subscriber is removed, before onEmpty.
    virtual void
    onSubscriberRemoved(MoQSubscriptionForwarder*, SessionId, RequestID) {}
    // Fires when the forwarder's source terminates (publishDone), before its
    // subscribers are drained. Distinct from onEmpty (last subscriber left):
    // this signals the publisher/upstream is gone, which bounds the forwarder's
    // lifetime in any owning registry.
    virtual void onPublishDone(MoQSubscriptionForwarder*) {}
    virtual void forwardChanged(
        MoQSubscriptionForwarder* fwd,
        bool /*forward*/) {
      forwardChanged(fwd);
    }
    virtual void forwardChanged(MoQSubscriptionForwarder*) {}
    // The forwarder calls this overload. largest is empty when forward is
    // false. The default destroys it, so subscribers do not wait.
    virtual void forwardChanged(
        MoQSubscriptionForwarder* fwd,
        bool forward,
        LargestPromise /*largest*/) {
      forwardChanged(fwd, forward);
    }
    // This fires whenever an unseen NGR is received
    virtual void newGroupRequested(
        MoQSubscriptionForwarder*,
        uint64_t /*group*/) {}
    // Serve `fetch` into consumer->beginFill(fetch.requestID).
    virtual void fillRequested(
        MoQSubscriptionForwarder*,
        std::shared_ptr<TrackConsumer> /*consumer*/,
        Fetch /*fetch*/) {}
  };

  void setCallback(std::shared_ptr<Callback> callback);

  // Holds PUBLISH_DONE for subscribers until the source's open subgroups
  // finish. Configure before PUBLISH_DONE. onPublishDone still fires
  // immediately, and the owner must bound the wait (e.g. tear down after its
  // own timeout). Destroying the forwarder delivers a pending PUBLISH_DONE.
  void setDeferPublishDone(bool defer) {
    deferPublishDone_ = defer;
  }

  void setReplaceDuplicateSubscriptions(bool replace) {
    replaceDuplicateSubscriptions_ = replace;
  }

  struct Subscriber;
  // Subscribers wait on it as on a resume, e.g. for upstream's reply to a
  // filter change.
  LargestPromise addPendingLargest();
  // Ready when every pending LargestPromise completes, after which largest()
  // includes their values. Empty when no promise is pending.
  std::optional<folly::SemiFuture<folly::Unit>> largestReady();
  // Ready once the forwarder sets joiningLocation for the resumes that were
  // pending when `subscriber` started forwarding. Call it until it returns
  // empty, because a resume that starts during the wait extends the batch.
  std::optional<folly::SemiFuture<folly::Unit>> joiningLocationReady(
      const Subscriber& subscriber);

  struct SubgroupIdentifier {
    uint64_t group;
    uint64_t subgroup;
    struct hash {
      size_t operator()(const SubgroupIdentifier& id) const {
        return folly::hash::hash_combine(id.group, id.subgroup);
      }
    };
    bool operator==(const SubgroupIdentifier& other) const {
      return group == other.group && subgroup == other.subgroup;
    }
  };
  class SubgroupForwarder;
  struct Subscriber : public Publisher::SubscriptionHandle {
    using SubgroupConsumerMap = folly::F14FastMap<
        SubgroupIdentifier,
        std::shared_ptr<SubgroupConsumer>,
        SubgroupIdentifier::hash>;

    Subscriber(
        MoQSubscriptionForwarder& f,
        SubscribeOk ok,
        SessionId sessId,
        RequestID sid,
        SubscribeRange r,
        std::shared_ptr<TrackConsumer> tc,
        bool shouldForwardIn);

    // Deprecated: setExtensions now internally resolves group order
    void setPublisherGroupOrder(GroupOrder pubGroupOrder);

    // Sets the Largest that SUBSCRIBE_OK reports, and resolves a Next Object or
    // relative start against it again. Once per subscription, before the OK.
    void updateLargest(AbsoluteLocation largest);

    // Deprecated: track properties are now carried in extensions
    void setParam(const TrackRequestParameter& param);

    // Deprecated: MoQSubscriptionForwarder::setExtensions now updates all
    // subscribers
    void setExtensions(Extensions extensions);

    // Constructs a PublishRequest from the forwarder's track-level state.
    // requestID and trackAlias are placeholders (overwritten by MoQSession).
    PublishRequest getPublishRequest() const;

    void onPublishOk(const PublishOk& pubOk);

    folly::coro::movable_task<folly::Expected<RequestOk, RequestError>>
    requestUpdate(RequestUpdate requestUpdate) override;

    // The fill ends at `largest`. Later objects reach the subscriber live.
    void requestFill(
        RequestID fillRequestID,
        const FillParameters& fill,
        std::optional<AbsoluteLocation> largest) {
      requestFill(fillRequestID, fill, largest, filter, priority);
    }
    void requestFill(
        RequestID fillRequestID,
        const FillParameters& fill,
        std::optional<AbsoluteLocation> largest,
        const LocationFilter& fillFilter,
        uint8_t fillPriority);

    void unsubscribe(
        ResetStreamErrorCode /*code*/ =
            ResetStreamErrorCode::CANCELLED) override;

    bool checkShouldForward();

    // A draining subscriber has been sent PUBLISH_DONE, so it takes no new
    // subgroups, objectStreams or datagrams.
    bool isDraining() const {
      return receivedPublishDone_;
    }

    // Returns true if this subscriber is draining and all subgroups are closed
    bool shouldRemove() const {
      return receivedPublishDone_ && subgroups.empty();
    }

    SessionId sessionId;
    RequestID requestID;
    SubscribeRange range;
    // What a fill inherits from the subscription.
    LocationFilter filter{LocationFilter::none()};
    uint8_t priority{kDefaultPriority};
    std::optional<GroupOrder> groupOrder;
    TrackRequestParameters params{FrameType::SUBSCRIBE};
    std::shared_ptr<TrackConsumer> trackConsumer;
    // Stores the SubgroupConsumer for this subscriber for all currently
    // publishing subgroups.  Having this state here makes it easy to remove
    // a Subscriber and all open subgroups.
    SubgroupConsumerMap subgroups;
    // Subgroups this subscriber declined, so they are not reopened. Cleared
    // when the subgroup finishes or a forward 0->1 update renews interest.
    folly::F14FastSet<SubgroupIdentifier, SubgroupIdentifier::hash>
        tombstonedSubgroups;
    MoQSubscriptionForwarder* forwarder;
    bool shouldForward;
    // Largest as of the last Forward State 0 -> 1 transition, raised to a
    // pending resume's reply. A joining FETCH ends here so that it meets the
    // subscription without a gap or overlap.
    std::optional<AbsoluteLocation> joiningLocation;
    // True from when the subscriber starts forwarding during a pending resume
    // until the forwarder applies the last pending reply.
    bool awaitingResume{false};
    bool receivedPublishDone_{false};

    void detach() {
      forwarder = nullptr;
    }

   private:
    // Updates shouldForward and keeps forwardingSubscribers_ in sync,
    // firing forwardChanged when the count crosses zero.  Shared by
    // onPublishOk and requestUpdate.
    void updateForwardState(bool newForward);

    // Resolves a Next Object or relative start against `largest`.
    void resolveStart(std::optional<AbsoluteLocation> largest);
  };

  using SubscriberMap = folly::
      F14FastMap<SessionId, std::shared_ptr<Subscriber>, SessionId::hash>;

  [[nodiscard]] bool empty() const {
    return subscribers_.empty();
  }

  std::shared_ptr<Subscriber> findSubscriber(SessionId sessionId) const {
    auto it = subscribers_.find(sessionId);
    return it == subscribers_.end() ? nullptr : it->second;
  }

  // subReq's request ID becomes the subscriber's alias, so it has to be a
  // request ID of sessionId's session.
  std::shared_ptr<MoQSubscriptionForwarder::Subscriber> addSubscriber(
      SessionId sessionId,
      const SubscribeRequest& subReq,
      std::shared_ptr<TrackConsumer> consumer);

  std::shared_ptr<MoQSubscriptionForwarder::Subscriber> addSubscriber(
      SessionId sessionId,
      bool forward);

  folly::Expected<SubscribeRange, FetchError> resolveJoiningFetch(
      SessionId sessionId,
      const JoiningFetch& joining);

  // Gracefully drains a subscriber - forwards publishDone but doesn't reset
  // open subgroups. Calls removeSubscriber() if no subgroups are open.
  void drainSubscriber(
      SessionId sessionId,
      PublishDone pubDone,
      const std::string& callsite);

  // Immediately removes a session - resets all open subgroups and removes
  // from subscribers map
  void removeSubscriber(
      SessionId sessionId,
      std::optional<PublishDone> pubDone,
      const std::string& callsite);

  template <typename Fn>
  folly::Expected<folly::Unit, MoQPublishError> forEachSubscriber(Fn&& fn);

  void updateLargest(uint64_t group, uint64_t object = 0);

  bool checkRange(const Subscriber& sub);

  // Like checkRange, but the lower bound is the delivered object's own
  // location: the track-wide Largest does not admit an older object.
  bool checkObjectRange(const Subscriber& sub, AbsoluteLocation location);

  // Returns true if largest_ has advanced past sub.range.end. As a side
  // effect this also publishDone's the subscriber; that retirement
  // probably belongs elsewhere (TODO).
  bool checkPastEnd(const Subscriber& sub);

  void removeSubscriberOnError(
      const Subscriber& sub,
      const MoQPublishError& err,
      const std::string& callsite /*for logging*/);

  // Does nothing. An alias is unique only on its own session, so addSubscriber
  // gives each subscriber its request ID instead.
  folly::Expected<folly::Unit, MoQPublishError> setTrackAlias(
      TrackAlias alias) override;

  folly::Expected<std::shared_ptr<SubgroupConsumer>, MoQPublishError>
  beginSubgroup(
      uint64_t groupID,
      uint64_t subgroupID,
      Priority priority,
      BeginSubgroupOptions options = {}) override;

  // For a caller that keeps consuming the subgroup even when no subscriber
  // currently accepts it (e.g. a cache). The returned forwarder starts with
  // cache interest set; see SubgroupForwarder::setCacheInterest.
  folly::Expected<std::shared_ptr<SubgroupForwarder>, MoQPublishError>
  beginSubgroupWithCacheInterest(
      uint64_t groupID,
      uint64_t subgroupID,
      Priority priority,
      BeginSubgroupOptions options = {});

  folly::Expected<folly::SemiFuture<folly::Unit>, MoQPublishError>
  awaitStreamCredit() override;

  folly::Expected<folly::Unit, MoQPublishError> objectStream(
      const ObjectHeader& header,
      Payload payload,
      bool lastInGroup = false) override;

  folly::Expected<folly::Unit, MoQPublishError> datagram(
      const ObjectHeader& header,
      Payload payload,
      bool lastInGroup = false) override;

  folly::Expected<folly::Unit, MoQPublishError> publishDone(
      PublishDone pubDone) override;

  class SubgroupForwarder : public SubgroupConsumer {
    std::optional<uint64_t> currentObjectLength_;
    MoQSubscriptionForwarder* forwarder_;
    SubgroupIdentifier identifier_;
    Priority priority_;
    TrackConsumer::BeginSubgroupOptions options_;
    // Set only when upstream marked this stream as starting with the original
    // first object for the logical subgroup.
    std::optional<uint64_t> firstObjectId_;
    // The object most recently started on this stream.
    std::optional<uint64_t> lastObjectId_;
    // Keeps this subgroup alive while no subscriber accepts its objects,
    // because a cache still records them.
    bool cacheInterest_{false};

    // newObjectID is the object that may open a downstream stream for a
    // subscriber without one; nullopt never opens one.
    template <typename Fn>
    folly::Expected<folly::Unit, MoQPublishError> forEachSubscriberSubgroup(
        Fn&& fn,
        std::optional<uint64_t> newObjectID,
        const std::string& callsite = "",
        TrackConsumer::BeginSubgroupOptions newSubgroupOptions = {});

    // True if a subscriber without a downstream stream could still accept a
    // later object on this subgroup.
    bool subscriberMayAcceptLaterObject() const;

    // Helper to erase subgroup from subscriber and remove subscriber if
    // draining
    void closeSubgroupForSubscriber(
        const std::shared_ptr<Subscriber>& sub,
        const std::string& callsite);

    // Removes this subgroup from the forwarder and checks if forwarder is empty
    folly::Expected<folly::Unit, MoQPublishError> removeSubgroupAndCheckEmpty();

    // Removes subgroup if result contains error, otherwise returns result
    // unchanged
    template <typename T>
    folly::Expected<T, MoQPublishError> cleanupOnError(
        const folly::Expected<T, MoQPublishError>& result);

    // Updates largest on the forwarder (no-op if detached)
    void updateLargest(uint64_t group, uint64_t object);

    bool startsWithFirstObject(uint64_t objectID);

    // Options for a subgroup stream this forwarder is about to open for a
    // subscriber, where objectID is the first object that stream will carry.
    TrackConsumer::BeginSubgroupOptions optionsForNewSubgroup(
        uint64_t objectID);

   public:
    SubgroupForwarder(
        MoQSubscriptionForwarder& forwarder,
        uint64_t group,
        uint64_t subgroup,
        Priority priority,
        TrackConsumer::BeginSubgroupOptions options = {});

    // Detach from the owning MoQSubscriptionForwarder (called from
    // MoQSubscriptionForwarder destructor)
    void detach();

    // While set, data that no subscriber accepts is a successful no-op and
    // this forwarder stays registered, so later subscribers can attach at an
    // object boundary. Cleared, the baseline CANCELLED behavior applies.
    void setCacheInterest(bool interest) {
      cacheInterest_ = interest;
    }

    [[nodiscard]] bool attached() const {
      return forwarder_ != nullptr;
    }

    folly::Expected<folly::Unit, MoQPublishError> object(
        uint64_t objectID,
        Payload payload,
        Extensions extensions,
        bool finSubgroup) override;

    folly::Expected<folly::Unit, MoQPublishError> beginObject(
        uint64_t objectID,
        uint64_t length,
        Payload initialPayload,
        Extensions extensions) override;

    folly::Expected<folly::Unit, MoQPublishError> endOfGroup(
        uint64_t endOfGroupObjectID) override;

    folly::Expected<folly::Unit, MoQPublishError> endOfTrackAndGroup(
        uint64_t endOfTrackObjectID) override;

    folly::Expected<folly::Unit, MoQPublishError> endOfSubgroup() override;

    void reset(ResetStreamErrorCode error) override;

    folly::Expected<ObjectPublishStatus, MoQPublishError> objectPayload(
        Payload payload,
        bool finSubgroup = false) override;
  };

  void addForwardingSubscriber();
  // Also sets awaitingResume on `subscriber` while a resume's reply is pending.
  void addForwardingSubscriber(Subscriber& subscriber);

  void removeForwardingSubscriber();

  uint64_t numForwardingSubscribers() const {
    return forwardingSubscribers_;
  }

 private:
  static Payload maybeClone(const Payload& payload);

  folly::Expected<std::shared_ptr<SubgroupForwarder>, MoQPublishError>
  beginSubgroupImpl(
      uint64_t groupID,
      uint64_t subgroupID,
      Priority priority,
      BeginSubgroupOptions options,
      bool cacheInterest);

  // Helper that checks if both subscribers_ and subgroups_ are empty and
  // fires onEmpty callback if so
  void checkAndFireOnEmpty();

  void drainSubscribers(const PublishDone& pubDone);

  void fireForwardChanged(bool forward);

  void applyFulfilledLargest();
  // largestReady() without applying the fulfilled replies first.
  std::optional<folly::SemiFuture<folly::Unit>> pendingResumesReady();

  // onEmpty may destroy this forwarder, so a live OnEmptyGuard defers it until
  // iteration unwinds; the outermost guard re-checks emptiness and fires once.
  // Only onEmpty is deferred; another callback that frees us still dangles.
  uint32_t deferOnEmptyDepth_{0};
  bool onEmptyPending_{false};
  struct OnEmptyGuard {
    explicit OnEmptyGuard(MoQSubscriptionForwarder* forwarder)
        : forwarder_(forwarder) {
      if (forwarder_) {
        forwarder_->deferOnEmptyDepth_++;
      }
    }
    ~OnEmptyGuard() {
      if (forwarder_ && --forwarder_->deferOnEmptyDepth_ == 0 &&
          forwarder_->onEmptyPending_) {
        forwarder_->onEmptyPending_ = false;
        forwarder_->checkAndFireOnEmpty();
      }
    }
    OnEmptyGuard(const OnEmptyGuard&) = delete;
    OnEmptyGuard& operator=(const OnEmptyGuard&) = delete;
    OnEmptyGuard(OnEmptyGuard&&) = delete;
    OnEmptyGuard& operator=(OnEmptyGuard&&) = delete;
    MoQSubscriptionForwarder* forwarder_;
  };

  // Helper that removes a subscriber given an iterator (avoids lookup)
  void removeSubscriberIt(
      SubscriberMap::iterator subIt,
      std::optional<PublishDone> pubDone,
      const std::string& callsite);

  void replaceSubscriber(
      SubscriberMap::iterator subIt,
      std::shared_ptr<Subscriber> subscriber);

  // Handles errors on a subgroup for a specific subscriber.
  // Soft errors (CANCELLED - from STOP_SENDING or delivery timeout) tombstone
  // the subgroup, preventing reopening but keeping the subscription alive.
  // Hard errors remove the entire subscription.
  void handleSubgroupError(
      Subscriber& sub,
      const SubgroupIdentifier& subgroupId,
      const MoQPublishError& err,
      const std::string& callsite);

  FullTrackName fullTrackName_;
  SubscriberMap subscribers_;
  folly::F14FastMap<
      SubgroupIdentifier,
      std::shared_ptr<SubgroupForwarder>,
      SubgroupIdentifier::hash>
      subgroups_;
  GroupOrder groupOrder_{GroupOrder::OldestFirst};
  std::optional<AbsoluteLocation> largest_;
  struct PendingResume {
    std::shared_ptr<LargestPromise::State> reply;
    // largest_ when the resume started. A correct reply is not below it.
    std::optional<AbsoluteLocation> largestBeforeResume;
  };
  // Removed once applied to largest_.
  std::vector<PendingResume> pendingResumes_;
  Extensions extensions_;
  // The NEW_GROUP_REQUEST value most recently forwarded upstream; cleared when
  // the upstream Largest Group advances (indicating the request was fulfilled).
  std::optional<uint64_t> outstandingNewGroupRequest_{};
  std::shared_ptr<Callback> callback_;
  uint64_t forwardingSubscribers_{0};
  bool draining_{false};
  bool deferPublishDone_{false};
  bool replaceDuplicateSubscriptions_{false};
  std::optional<PublishDone> pendingPublishDone_;
};

} // namespace moxygen
