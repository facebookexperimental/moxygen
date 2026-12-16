/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <proxygen/lib/http/webtransport/WebTransport.h>
#include <moxygen/MoQCodec.h>
#include <moxygen/events/MoQDeliveryTimer.h>
#include <moxygen/events/MoQExecutor.h>
#include <chrono>
#include <limits>

#include <folly/CancellationToken.h>
#include <folly/MaybeManagedPtr.h>
#include <folly/ScopeGuard.h>
#include <folly/container/F14Map.h>
#include <folly/container/F14Set.h>
#include <folly/container/IntrusiveList.h>
#include <folly/coro/Promise.h>
#include <folly/coro/Task.h>
#include <folly/logging/xlog.h>
#include <quic/mvfst-config.h>
#include <moxygen/EgressAckTracker.h>
#include <moxygen/MoQConsumers.h>
#include <moxygen/MoQExtension.h>
#include <moxygen/MoQTrackStats.h>
#include <moxygen/Publisher.h>
#include <moxygen/Subscriber.h>
#include <moxygen/UniStreamQueue.h>
#include <moxygen/stats/MoQStats.h>
#include <memory>
#include <optional>
#include <string_view>
#include "moxygen/mlog/MLogger.h"
#include "moxygen/util/TimedBaton.h"

namespace moxygen {

class BidiStreamControl;

namespace detail {
class ObjectStreamCallback;
} // namespace detail

struct BufferingThresholds {
  // A value of 0 means no threshold
  uint64_t perSubscription{0};
  uint64_t perSession{0}; // Currently unused
};

struct MoQSettings {
  BufferingThresholds bufferingThresholds{};
  // Timeout for waiting for setup to complete
  std::chrono::milliseconds setupTimeout{std::chrono::seconds(5)};
  // Timeout for waiting for unknown alias resolution
  std::chrono::milliseconds unknownAliasTimeout{std::chrono::seconds(2)};
  // Timeout for waiting for in-flight streams when PUBLISH_DONE is received
  std::chrono::milliseconds publishDoneStreamCountTimeout{
      std::chrono::seconds(2)};
  std::chrono::milliseconds requestTimeout{0};
  // Draft 18+: how long a joining FETCH waits for a SUBSCRIBE it references
  // that has not arrived yet. Once the SUBSCRIBE arrives, the FETCH follows
  // that subscription's outcome instead.
  std::chrono::milliseconds joiningDependencyTimeout{std::chrono::seconds(2)};
  // Joining FETCHes held while the SUBSCRIBE they reference is unseen.
  size_t maxDeferredJoiningFetches{16};
  bool acceptRequestUpdatesAfterReceivedGoaway{false};
  bool closeOnControlStreamFailure{false};
  // Subgroups that may wait for peer uni stream credit. beginSubgroup fails
  // with BLOCKED past this limit.
  size_t maxPendingUniStreams{64};
  // Timeout for waiting for acks once a draining session has no open requests
  std::chrono::milliseconds drainFlushTimeout{std::chrono::seconds(2)};
  bool rankOldestFirstGroups{false};
  bool releaseJoinLegsOnException{false};
};

class ReplyContext;

class MoQSession;

// Mixin for a Publisher or Subscriber that serves exactly one peer, which it
// reaches through getSession(). Construct one per session and register it;
// MoQSession binds it on the way in. The peer is held weakly, because the
// session owns the handler.
class SessionScoped {
 public:
  // Null once the session is gone. Invalid to call before the handler has been
  // registered on a session.
  std::shared_ptr<MoQSession> getSession() const;

  SessionId boundSessionId() const {
    return sessionId_;
  }

 protected:
  SessionScoped() = default;
  ~SessionScoped() = default;

 private:
  friend class MoQSession;
  // Registering the same handler on a second session is a programming error:
  // the handler would silently start answering for the wrong peer.
  void bind(const std::shared_ptr<MoQSession>& session);

  std::weak_ptr<MoQSession> session_;
  SessionId sessionId_;
  bool bound_{false};
};

class MoQSession : public Subscriber,
                   public Publisher,
                   public MoQControlCodec::ControlCallback,
                   public proxygen::WebTransportHandler,
                   public std::enable_shared_from_this<MoQSession> {
 public:
  struct CloseResult {
    SessionCloseErrorCode error;
    folly::Optional<uint32_t> wtError;
  };

  struct MoQSessionRequestData : public folly::RequestData {
    explicit MoQSessionRequestData(std::shared_ptr<MoQSession> s)
        : session(std::move(s)) {}
    bool hasCallback() noexcept override {
      return false;
    }
    std::shared_ptr<MoQSession> session;
  };

  static std::shared_ptr<MoQSession> getRequestSession();

  // Facts about the peer serving the current request. A value, so a handler
  // that only needs to know who is calling cannot call them back.
  struct RequestContext {
    SessionId sessionId;
    uint64_t version{0};
    MoQExecutor* executor{nullptr};
  };

  // Only valid while handling a request.
  static RequestContext getRequestContext();

  SessionId sessionId() const {
    return id_;
  }

  uint64_t mlogSessionId();

  // Unique within the process, so a forwarder subscriber that is not a session
  // can use one as its key.
  static SessionId makeSessionId();

  void setServerMaxTokenCacheSizeGuess(size_t size);

  class ServerSetupCallback {
   public:
    virtual ~ServerSetupCallback() = default;
    virtual folly::Try<Setup> onClientSetup(
        Setup clientSetup,
        const std::shared_ptr<MoQSession>& session) = 0;

    // Authority validation callback - returns error code if validation fails
    virtual folly::Expected<folly::Unit, SessionCloseErrorCode>
    validateAuthority(
        const Setup& clientSetup,
        uint64_t negotiatedVersion,
        std::shared_ptr<MoQSession> session) = 0;
  };

  class MoQSessionCloseCallback {
   public:
    virtual ~MoQSessionCloseCallback() = default;
    virtual void onMoQSessionClosed(
        SessionCloseErrorCode /* error */,
        folly::Optional<uint32_t> /* wtError */) {
      XLOG(DBG1) << __func__ << " sess=" << this;
    }
  };

  void setSessionCloseCallback(MoQSessionCloseCallback* cb) {
    closeCallback_ = cb;
  }

  bool isClosed() const {
    return closed_;
  }

  bool isDraining() const {
    return draining_;
  }

  bool hasReceivedGoaway() const {
    return receivedGoaway_;
  }

  const std::optional<CloseResult>& getCloseResult() const {
    return closeResult_;
  }

  void setAuthority(std::string a) {
    authority_ = std::move(a);
  }
  void setPath(std::string p) {
    path_ = std::move(p);
  }
  const std::string& getAuthority() const {
    return authority_;
  }
  const std::string& getPath() const {
    return path_;
  }

  // negotiatedVersion is the one the ALPN or WT protocol maps to.
  explicit MoQSession(
      folly::MaybeManagedPtr<proxygen::WebTransport> wt,
      uint64_t negotiatedVersion,
      std::shared_ptr<MoQExecutor> exec);

  explicit MoQSession(
      folly::MaybeManagedPtr<proxygen::WebTransport> wt,
      uint64_t negotiatedVersion,
      ServerSetupCallback& serverSetupCallback,
      std::shared_ptr<MoQExecutor> exec,
      bool authTokenCacheEnabled = true);

  // Puts the session in the post-SETUP state without a handshake.
  void markSetupCompleteForTesting() {
    markSetupComplete();
  }
  void setMoqSettings(MoQSettings settings);
  // Must be called before sendSetup().
  void addExtension(std::shared_ptr<MoQExtension> extension);

  // The SETUP this endpoint sent / the peer sent; empty until then.
  const std::optional<SetupParameters>& getLocalSetupParams() const {
    return localSetupParams_;
  }
  const std::optional<SetupParameters>& getPeerSetupParams() const {
    return peerSetupParams_;
  }
  // The message parameters negotiated for this session; empty until both
  // SETUPs are known.
  const MessageParameterExtensions& getMessageParameterExtensions() const {
    return *messageParameterExtensions_;
  }
  // Accessor used by PublisherImpl and others
  const MoQSettings& getMoqSettings() const {
    return moqSettings_;
  }
  void setPublishHandler(std::shared_ptr<Publisher> publishHandler);
  void setSubscribeHandler(std::shared_ptr<Subscriber> subscribeHandler);

  Subscriber::PublishResult publish(
      PublishRequest pub,
      std::shared_ptr<Publisher::SubscriptionHandle> handle = nullptr) override;

  virtual uint64_t getNegotiatedVersion() const {
    return negotiatedVersion_;
  }

  [[nodiscard]] MoQExecutor* getExecutor() const {
    return exec_.get();
  }

  folly::CancellationToken getCancelToken() const {
    return cancellationSource_.getToken();
  }

  folly::SocketAddress getPeerAddress() const {
    if (wt_) {
      return wt_->getPeerAddress();
    }
    return folly::SocketAddress();
  }

  // After close(), the last info read while the session was open.
  [[nodiscard]] quic::TransportInfo getTransportInfo() const {
    if (!wt_) {
      return cachedTransportInfo_;
    }

    // Rate limit getTransportInfo calls to at most once per second
    auto now = std::chrono::steady_clock::now();
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        now - lastTransportInfoUpdate_);

    if (elapsed >= std::chrono::seconds(1)) {
      cachedTransportInfo_ = wt_->getTransportInfo();
      lastTransportInfoUpdate_ = now;
    }

    return cachedTransportInfo_;
  }

  ~MoQSession() override;

  void start();

  // Refuses new requests. Once the open requests end, waits up to
  // MoQSettings::drainFlushTimeout for the peer to ack everything written,
  // then closes with NO_ERROR.
  void drain();

  void close(
      SessionCloseErrorCode error,
      folly::Optional<uint32_t> wtError = folly::none);

  void goaway(Goaway goaway) override;

  // Draft-18 request-stream GOAWAY (per-request migration): ask the peer to
  // migrate the single established request `requestID` to `newSessionUri`
  // (empty = current session). Writes a GOAWAY on that request's reply stream;
  // does NOT drain the session or tear down the request.
  void requestStreamGoaway(
      RequestID requestID,
      std::string newSessionUri,
      std::chrono::milliseconds timeout);

  folly::coro::Task<Setup> setup(Setup setup);
  folly::Expected<folly::Unit, quic::TransportErrorCode> sendSetup(Setup setup);
  folly::coro::Task<Setup> awaitPeerSetup();

  void setMaxConcurrentRequests(uint64_t maxConcurrent);

  uint64_t maxRequestID() const {
    return maxRequestID_;
  }

  void setNextGroupRankForTesting(uint64_t rank) {
    nextGroupRank_ = rank;
  }

  static GroupOrder resolveGroupOrder(
      GroupOrder pubOrder,
      std::optional<GroupOrder> subOrder);

  static std::string getMoQTImplementationString(uint64_t version);

  folly::coro::Task<TrackStatusResult> trackStatus(
      TrackStatus trackStatus) override;

  folly::coro::Task<SubscribeResult> subscribe(
      SubscribeRequest sub,
      std::shared_ptr<TrackConsumer> callback) override;

  folly::coro::Task<FetchResult> fetch(
      Fetch fetch,
      std::shared_ptr<FetchConsumer> fetchy) override;

  struct JoinResult {
    SubscribeResult subscribeResult;
    FetchResult fetchResult;
  };
  folly::coro::Task<JoinResult> join(
      SubscribeRequest subscribe,
      std::shared_ptr<TrackConsumer> subscribeCallback,
      uint64_t joiningStart,
      uint8_t fetchPri,
      GroupOrder fetchOrder,
      std::vector<Parameter> fetchParams,
      std::shared_ptr<FetchConsumer> fetchCallback,
      FetchType fetchType);

  void setPublisherStatsCallback(
      std::shared_ptr<MoQPublisherStatsCallback> publisherStatsCallback) {
    publisherStatsCallback_ = publisherStatsCallback;
  }

  void setSubscriberStatsCallback(
      std::shared_ptr<MoQSubscriberStatsCallback> subscriberStatsCallback) {
    subscriberStatsCallback_ = subscriberStatsCallback;
  }

  void onSubscriptionStreamOpenedByPeer() {
    MOQ_SUBSCRIBER_STATS(subscriberStatsCallback_, onSubscriptionStreamOpened);
  }

  void onSubscriptionStreamClosedByPeer() {
    MOQ_SUBSCRIBER_STATS(subscriberStatsCallback_, onSubscriptionStreamClosed);
  }

  void onSubscriptionStreamOpened() {
    MOQ_PUBLISHER_STATS(publisherStatsCallback_, onSubscriptionStreamOpened);
  }

  void onSubscriptionStreamClosed() {
    MOQ_PUBLISHER_STATS(publisherStatsCallback_, onSubscriptionStreamClosed);
  }

  class PublisherImpl : public std::enable_shared_from_this<PublisherImpl> {
   public:
    PublisherImpl(
        MoQSession* session,
        FullTrackName ftn,
        RequestID requestID,
        Priority subPriority,
        GroupOrder groupOrder,
        uint64_t version,
        uint64_t bytesBufferedThreshold);

    virtual ~PublisherImpl();

    const FullTrackName& fullTrackName() const {
      return fullTrackName_;
    }
    RequestID requestID() const {
      return requestID_;
    }
    uint8_t subPriority() const {
      return subPriority_;
    }
    void setSubPriority(uint8_t subPriority) {
      subPriority_ = subPriority;
    }
    void setGroupOrder(GroupOrder groupOrder) {
      groupOrder_ = groupOrder;
    }

    GroupOrder getGroupOrder() const {
      return groupOrder_;
    }

    virtual std::optional<uint8_t> getPublisherPriority() const {
      return publisherPriority_;
    }

    void setPublisherPriority(uint8_t priority) {
      publisherPriority_ = priority;
    }

    void setSession(MoQSession* session) {
      if (!session) {
        cancelGoawayResetTimer();
      }
      session_ = session;
    }

    // Priority for one schedulable element of this request, encoded from the
    // subscriber priority, publisher priority and group order.
    quic::PriorityQueue::Priority elementPriority(
        uint64_t groupId,
        uint64_t subgroupId,
        uint8_t pubPri,
        std::optional<uint64_t> groupRank = std::nullopt) const;

    virtual void terminatePublish(
        PublishDone pubDone,
        ResetStreamErrorCode error = ResetStreamErrorCode::INTERNAL_ERROR) = 0;

    // Tear down during session close. The entry is already out of pubTracks_,
    // so reset the data streams and do not answer the peer.
    virtual void sessionClosed(ResetStreamErrorCode code) = 0;

    // End the request after a draft-18 request-stream GOAWAY timeout.
    // Subscriptions use PUBLISH_DONE; FETCH resets its request and data
    // streams.
    virtual void resetForGoaway(ResetStreamErrorCode code) = 0;

    virtual void onStreamCreated() {}

    virtual void onRequestStreamFin() {}

    // A fill reports failure by opening and resetting its stream.
    virtual bool isFill() const {
      return false;
    }

    // Advance the tracked largest published object as objects are written.
    virtual void updateLargest(const AbsoluteLocation& /*location*/) {}

    // resetError is set when the stream ended by a reset rather than a FIN.
    virtual void onStreamComplete(
        const ObjectHeader& finalHeader,
        std::optional<ResetStreamErrorCode> resetError) = 0;

    // While this is true the publisher must stay in MoQSession::pubTracks_:
    // its data streams still route buffer accounting, stats and stream-close
    // notifications through session_.
    virtual bool hasOpenDataStreams() const = 0;

    virtual void onTooManyBytesBuffered() = 0;

    bool canBufferBytes(uint64_t numBytes) {
      if (bytesBufferedThreshold_ == 0) {
        return true;
      }
      return (bytesBuffered_ + numBytes <= bytesBufferedThreshold_);
    }

    void fetchComplete();

    proxygen::WebTransport* getWebTransport() const {
      if (session_) {
        return session_->wt_;
      }
      return nullptr;
    }

    std::optional<uint64_t> requestUniStream(
        quic::PriorityQueue::Priority priority,
        UniStreamQueue::Grant grant) {
      if (!session_) {
        return std::nullopt;
      }
      return session_->uniStreamQueue_.request(priority, std::move(grant));
    }

    void cancelUniStreamRequest(uint64_t id) {
      if (session_) {
        session_->uniStreamQueue_.cancel(id);
      }
    }

    size_t numUniStreamRequests() const {
      return session_ ? session_->uniStreamQueue_.size() : 0;
    }

    uint64_t getVersion() const {
      return version_;
    }

    void onBytesBuffered(uint64_t amount) {
      bytesBuffered_ += amount;
    }

    void onBytesUnbuffered(uint64_t amount) {
      bytesBuffered_ -= amount;
    }

    const MoQSettings* getMoqSettings() const {
      if (session_) {
        return &session_->getMoqSettings();
      }
      return nullptr;
    }

    std::shared_ptr<MoQExecutor> getExecutor() const {
      return session_ ? session_->exec_ : nullptr;
    }

    std::shared_ptr<EgressAckTracker> getEgressTracker() const {
      return session_ ? session_->egressTracker_ : nullptr;
    }

    quic::TransportInfo getTransportInfo() const {
      return session_ ? session_->getTransportInfo() : quic::TransportInfo();
    }

    MoQPublisherStatsCallback* getPublisherStatsCallback() const {
      return session_ ? session_->publisherStatsCallback_.get() : nullptr;
    }

    // A fill shares its subscription's stats.
    const std::shared_ptr<MoQTrackStats>& trackStats() const {
      return trackStats_;
    }
    void setTrackStats(std::shared_ptr<MoQTrackStats> stats) {
      trackStats_ = std::move(stats);
    }

    void setReplyContext(std::shared_ptr<ReplyContext> ctx) {
      replyContext_ = std::move(ctx);
    }

    ReplyContext* replyContext() const {
      return replyContext_.get();
    }

    // Lets cleanup() disarm the sender close callback before teardown.
    void setBidiControl(std::shared_ptr<BidiStreamControl> control) {
      bidiControl_ = std::move(control);
    }
    const std::shared_ptr<BidiStreamControl>& bidiControl() const {
      return bidiControl_;
    }

    // Only ESTABLISHED holds a +1 on the active-subscription gauge; FETCH
    // publishers never leave PENDING.
    enum class State { PENDING, ESTABLISHED, DONE };

    State state() const {
      return state_;
    }
    bool isDone() const {
      return state_ == State::DONE;
    }
    // True on the PENDING -> ESTABLISHED edge, so begin fires exactly once.
    bool markEstablished() {
      if (state_ != State::PENDING) {
        return false;
      }
      state_ = State::ESTABLISHED;
      return true;
    }
    // True only if the subscription was counted, so teardown can't decrement
    // one that never went active.
    bool markDone() {
      bool wasEstablished = (state_ == State::ESTABLISHED);
      state_ = State::DONE;
      return wasEstablished;
    }

    // Whether sendPublishDone has run, so the peer is owed no further reply
    // even if the write failed. Distinct from isDone(), which teardown sets
    // without writing anything; those publishers still owe a PUBLISH_DONE.
    bool publishDoneSent() const {
      return publishDoneSent_;
    }
    void markPublishDoneSent() {
      publishDoneSent_ = true;
    }

    bool markRequestStreamGoawaySent() {
      return !std::exchange(requestStreamGoawaySent_, true);
    }

    // Expire an established request after its request-stream GOAWAY timeout.
    // Arming is the caller's responsibility (only when timeout > 0), and
    // logical request completion cancels the timer.
    void armGoawayResetTimer(std::chrono::milliseconds timeout);
    void cancelGoawayResetTimer();

   protected:
    MoQSession* session_{nullptr};
    FullTrackName fullTrackName_;
    RequestID requestID_;
    uint8_t subPriority_;
    GroupOrder groupOrder_;
    MoQFrameWriter moqFrameWriter_;
    uint64_t version_;
    uint64_t bytesBuffered_{0};
    uint64_t bytesBufferedThreshold_{0};
    std::optional<uint8_t> publisherPriority_;
    std::shared_ptr<ReplyContext> replyContext_;
    std::shared_ptr<BidiStreamControl> bidiControl_;
    State state_{State::PENDING};
    bool publishDoneSent_{false};
    bool requestStreamGoawaySent_{false};
    bool goawayResetPending_{false};
    std::shared_ptr<MoQTrackStats> trackStats_{
        std::make_shared<MoQTrackStats>()};

   private:
    class GoawayResetTimeoutCallback;
    void onGoawayResetTimerExpired();
    std::unique_ptr<GoawayResetTimeoutCallback> goawayResetTimer_;
  };

  // The transport destroys a StreamReadHandle as soon as a read yields a FIN
  // or an exception, so identity is captured while it is live.  The destructor
  // sends STOP_SENDING if the stream is still open.
  class ReadHandleRef {
   public:
    ReadHandleRef() = default;
    ReadHandleRef(
        MoQSession* session,
        proxygen::WebTransport::StreamReadHandle* handle)
        : session_(session),
          frameObserver_(session->logger_),
          handle_(handle),
          id_(handle->getID()),
          cancelToken_(handle->getCancelToken()) {}

    // The callback captures this, so it cannot travel with the move.
    ReadHandleRef(ReadHandleRef&& other) noexcept
        : session_(other.session_),
          frameObserver_(std::move(other.frameObserver_)),
          handle_(std::exchange(other.handle_, nullptr)),
          id_(other.id_),
          cancelToken_(std::move(other.cancelToken_)),
          stopSendingCode_(other.stopSendingCode_) {
      other.cancelCallback_.reset();
    }

    // Moved once at handoff, never reassigned.
    ReadHandleRef& operator=(ReadHandleRef&&) = delete;
    ReadHandleRef(const ReadHandleRef&) = delete;
    ReadHandleRef& operator=(const ReadHandleRef&) = delete;

    ~ReadHandleRef() {
      stopSending(stopSendingCode_);
    }

    // The code the destructor sends if the read side is still open.
    void setStopSendingCode(uint32_t code) {
      stopSendingCode_ = code;
    }

    uint64_t id() const {
      return id_;
    }

    const folly::CancellationToken& cancelToken() const {
      return cancelToken_;
    }

    // Not const: the first check arms the cancel callback.
    explicit operator bool() {
      return liveHandle() != nullptr;
    }

    // Requires a live handle. A FIN or an error frees the handle before exec
    // resumes the reader, so handle_ is cleared inline at completion.
    folly::Future<proxygen::WebTransport::StreamData> read(
        folly::Executor* exec) {
      return liveHandle()
          ->readStreamData()
          .toUnsafeFuture()
          .thenTryInline(
              [this](folly::Try<proxygen::WebTransport::StreamData>&& data) {
                onReadComplete(data);
                return std::move(data);
              })
          .via(exec);
    }

    void stopSending(uint32_t error) {
      if (auto* handle = liveHandle()) {
        handle_ = nullptr;
        XLOG(DBG1) << "Sending STOP_SENDING id=" << id_ << " code=" << error
                   << " sess=" << session_;
        handle->stopSending(error);
        if (frameObserver_) {
          frameObserver_->onStopSending(
              MoQFrameObserver::Direction::Sent, id_, uint64_t(error));
        }
      }
    }

   private:
    // Arms on first use; the callback ctor fires inline if cancellation
    // already happened, so this also catches a stream that died before it.
    proxygen::WebTransport::StreamReadHandle* liveHandle() {
      if (handle_ && !cancelCallback_) {
        cancelCallback_.emplace(cancelToken_, [this] { handle_ = nullptr; });
      }
      return handle_;
    }

    // A FIN frees the handle without requesting cancellation, so it is the one
    // invalidation the callback cannot see.
    void onReadComplete(
        const folly::Try<proxygen::WebTransport::StreamData>& streamData) {
      if (streamData.hasException() || streamData->fin) {
        handle_ = nullptr;
      }
    }

    void* session_{nullptr}; // opaque, only streamed as "sess="
    std::shared_ptr<MoQFrameObserver> frameObserver_;
    proxygen::WebTransport::StreamReadHandle* handle_{nullptr};
    uint64_t id_{0};
    folly::CancellationToken cancelToken_;
    std::optional<folly::CancellationCallback> cancelCallback_;
    uint32_t stopSendingCode_{0};
  };

  void onNewUniStream(
      proxygen::WebTransport::StreamReadHandle* rh) noexcept override;
  void onNewBidiStream(
      proxygen::WebTransport::BidiStreamHandle bh) noexcept override;

  void handleClientSetup(
      ReadHandleRef readHandle,
      proxygen::WebTransport::StreamWriteHandle* writeHandle,
      proxygen::WebTransport::StreamData initialData) noexcept;

  // Used to tease apart the control stream from subscribe namespace streams.
  folly::coro::Task<void> bidiStreamDemuxer(
      ReadHandleRef readHandle,
      proxygen::WebTransport::StreamWriteHandle* writeHandle) noexcept;

  struct BidiStreamConfig {
    std::vector<FrameType> allowedFrames;
    folly::Function<void(RequestID, std::optional<ResetStreamErrorCode>)>
        onPeerTermination;
    // Drafts 16-17 let a peer FIN unsubscribe from a namespace. Draft 18
    // cancels only by RST or STOP_SENDING.
    bool finIsCancellation{false};
  };
  std::optional<BidiStreamConfig> getBidiStreamConfig(FrameType frameType);

  void onDatagrams(
      std::vector<std::unique_ptr<folly::IOBuf>> datagrams) noexcept override;
  void onSessionEnd(folly::Optional<uint32_t> err) noexcept override;
  void onSessionDrain() noexcept override {
    XLOG(DBG1) << __func__ << " sess=" << this;
  }

  class TrackReceiveStateBase;
  class SubscribeTrackReceiveState;
  class FetchTrackReceiveState;
  friend class FetchTrackReceiveState;
  friend class SubNsStreamCallback;
  friend class SubTracksStreamCallback;

  std::shared_ptr<SubscribeTrackReceiveState> getSubscribeTrackReceiveState(
      TrackAlias alias);
  // For a FETCH_HEADER: the FETCH or fill this stream serves. Opening a fill's
  // stream counts it toward its subscription.
  std::shared_ptr<FetchTrackReceiveState> openFetchTrackReceiveState(
      RequestID requestID);

  // Registers receive state for a fill whose request ID matches a
  // subscription, using its beginFill(). Returns nullptr otherwise.
  std::shared_ptr<FetchTrackReceiveState> beginFillReceiveState(
      RequestID requestID);

  // The subscription for a request ID, before or after its SUBSCRIBE_OK.
  std::shared_ptr<SubscribeTrackReceiveState> findSubscribeStateByRequestID(
      RequestID requestID);

  // Files receive state for a REQUEST_UPDATE's fill, using the subscription's
  // consumer. Returns false if there is nothing to deliver the fill to.
  bool registerUpdateFill(
      RequestID subscribeID,
      RequestID updateID,
      const FillParameters& fill);

  // Counts a fill toward its subscription's PUBLISH_DONE Stream Count.
  void countFillStream(const FetchTrackReceiveState& fill);

  // Files a fill's receive state under its FETCH_HEADER's request ID.
  std::shared_ptr<FetchTrackReceiveState> registerFillReceiveState(
      const FullTrackName& fullTrackName,
      RequestID requestID,
      std::shared_ptr<FetchConsumer> consumer,
      GroupOrder groupOrder,
      RequestID owningSubscribeID);

  // Serves a subscription's fill below draft 22, as a standalone FETCH for an
  // absolute range and a Joining FETCH otherwise.
  folly::coro::Task<void> sendFetchForFill(
      std::shared_ptr<MoQSession> session,
      RequestID subscribeID,
      SubscribeRequest sub,
      std::shared_ptr<FetchConsumer> consumer);

  // Call before start(). Streams that are already open keep their old logger.
  void setLogger(const std::shared_ptr<MLogger>& logger);
  std::shared_ptr<MLogger> getLogger() const;

  // Reported as the request ID when a local request is rejected before it is
  // sent, so it never got one. Request IDs are allocated upward from zero, so
  // the maximum can never be one of them.
  static RequestID failedLocalRequestID() {
    return RequestID(std::numeric_limits<uint64_t>::max());
  }

  // Making this public temporarily until we have param management in a single
  // place
  static std::optional<uint64_t> getDeliveryTimeoutIfPresent(
      const TrackRequestParameters& params,
      uint64_t version);

  // Single callback class for all bidi stream request types.
  // Overrides all onXxx methods; the codec's allowedFrames filter ensures
  // only the matching one fires.
  class BidiRequestCallback : public MoQControlCodec::ControlCallback {
   public:
    BidiRequestCallback(
        MoQSession* session,
        std::shared_ptr<BidiStreamControl> control,
        folly::Function<void(RequestID, std::optional<ResetStreamErrorCode>)>
            onPeerTermination)
        : session_(session),
          control_(std::move(control)),
          onPeerTerminationFn_(std::move(onPeerTermination)) {}

    void onConnectionError(ErrorCode error) override;
    void onRequestUpdate(RequestUpdate requestUpdate) override;
    void onRequestOk(RequestOk requestOk, FrameType frameType) override;
    void onRequestError(RequestError requestError, FrameType frameType)
        override;
    void onSubscribe(SubscribeRequest sub) override;
    void onFetch(Fetch fetch) override;
    void onPublish(PublishRequest pub) override;
    void onPublishDone(PublishDone publishDone) override;
    void onPublishNamespace(PublishNamespace pubNs) override;
    void onTrackStatus(TrackStatus ts) override;
    void onSubscribeNamespace(SubscribeNamespace subNs) override;
    void onSubscribeTracks(SubscribeTracks subTracks) override;

    std::optional<RequestID> requestID() const {
      return requestID_;
    }

   private:
    bool handleFirstFrame(RequestID reqId);

    MoQSession* session_;
    std::shared_ptr<BidiStreamControl> control_;
    folly::Function<void(RequestID, std::optional<ResetStreamErrorCode>)>
        onPeerTerminationFn_;
    std::optional<RequestID> requestID_;
    std::shared_ptr<ReplyContext> replyContext_;
  };

  // Create a ReplyContext that wraps the given BidiStreamControl (draft 18+)
  // or returns the control stream reply context (null control / legacy).
  std::shared_ptr<ReplyContext> makeReplyContext(
      std::shared_ptr<BidiStreamControl> control);

  struct SendRequestError {
    std::optional<proxygen::WebTransport::ErrorCode> webTransportError;
    std::string reasonPhrase;
  };

  using SendRequestResult =
      folly::Expected<std::shared_ptr<BidiStreamControl>, SendRequestError>;

  // Writes a request frame. The writer passed in belongs to the stream that
  // carries the request.
  using RequestSerializer = folly::FunctionRef<
      WriteResult(const MoQFrameWriter&, folly::IOBufQueue&)>;

  // Send a request. In draft >= minBidiDraftVersion, this opens a bidi stream,
  // serializes the request onto it, and starts a read loop. Otherwise it
  // serializes the request onto the control stream. Returns the control, which
  // is null on the control-stream path.
  // onPeerTermination fires on peer-initiated close after the terminal reply;
  // early close (before terminal) is handled by failPendingRequestOnEarlyClose.
  // In draft 18+ every response stream's first frame MUST be a terminal: the
  // caller's typed `okType` or `REQUEST_ERROR`. `postTerminal` lists any
  // frames the peer may send after the terminal (e.g. PUBLISH_DONE on a
  // SUBSCRIBE).
  SendRequestResult sendRequest(
      RequestSerializer serialize,
      FrameType okType,
      std::vector<FrameType> postTerminal,
      RequestID requestID,
      uint64_t minBidiDraftVersion = 18,
      std::unique_ptr<MoQControlCodec::ControlCallback> senderCallback =
          nullptr,
      folly::Function<void(RequestID, std::optional<ResetStreamErrorCode>)>
          onPeerTermination = nullptr);

  // For a request stream opened at either end: appTeardown (may be null) runs
  // first, then every request that can only be answered on the stream fails.
  void setOnPeerTermination(
      const std::shared_ptr<BidiStreamControl>& control,
      folly::Function<void(RequestID, std::optional<ResetStreamErrorCode>)>
          appTeardown);

  // Fail every request that can only be answered on this bidi -- the stream's
  // own request plus any REQUEST_UPDATE queued for a response on it. Called
  // for each peer-initiated close (FIN, RST, STOP_SENDING); repeat calls for
  // the same stream are no-ops. The error text comes from control.peerClose().
  void failRequestsOnStreamClose(BidiStreamControl& control);

  // Fail a pending sender request when its bidi closes before the terminal
  // reply. No-op if the entry is already gone.
  void failPendingRequestOnEarlyClose(
      RequestID requestID,
      std::string_view reason);

 private:
  static const folly::RequestToken& sessionRequestToken();

  void handleDatagram(std::unique_ptr<folly::IOBuf> datagram) noexcept;

  const SessionId id_{makeSessionId()};
  std::optional<uint64_t> mlogSessionId_;

  folly::coro::Task<void> controlWriteLoop(
      proxygen::WebTransport::StreamWriteHandle* writeHandle);

  folly::coro::Task<void> dataStreamReadLoop(
      std::shared_ptr<MoQSession> session,
      ReadHandleRef readHandle,
      proxygen::WebTransport::StreamData initialBufferedData = {
          nullptr,
          false});

  void startControlWriteLoop(
      proxygen::WebTransport::StreamWriteHandle* writeHandle);
  void launchControlWriteLoop(
      proxygen::WebTransport::StreamWriteHandle* writeHandle);
  // Closes the session with PROTOCOL_VIOLATION after a grace period, since a
  // peer that closes the session resets its streams before the close arrives.
  void onControlStreamLost();
  void onControlStreamLossTimeoutExpired();

  void replayBufferedUniStreams();

  folly::coro::Task<void> handlePreSetupUniStream(
      std::shared_ptr<MoQSession> session,
      ReadHandleRef readHandle);

  std::shared_ptr<BidiStreamControl> makeBidiStreamControl(
      proxygen::WebTransport::StreamWriteHandle* writeHandle,
      bool finIsCancellation,
      MoQFrameWriter writer);
  // makeReplyContext for a non-null control, without its write-handle check.
  std::shared_ptr<ReplyContext> makeBidiReplyContext(
      std::shared_ptr<BidiStreamControl> control);

  class TrackPublisherImpl;
  class FetchPublisherImpl;

  std::shared_ptr<TrackPublisherImpl> makeTrackPublisher(
      const FullTrackName& fullTrackName,
      RequestID requestID,
      std::optional<TrackAlias> trackAlias,
      Priority subPriority,
      GroupOrder groupOrder,
      bool forward,
      std::optional<std::chrono::milliseconds> deliveryTimeout = std::nullopt);
  std::shared_ptr<FetchPublisherImpl> makeFetchPublisher(
      const FullTrackName& fullTrackName,
      RequestID requestID,
      Priority subPriority,
      GroupOrder groupOrder);

  folly::coro::Task<void> handleTrackStatus(
      TrackStatus trackStatus,
      std::shared_ptr<ReplyContext> replyContext);
  void trackStatusOk(
      const TrackStatusOk& trackStatusOk,
      ReplyContext& replyContext);
  void trackStatusError(
      const TrackStatusError& trackStatusError,
      ReplyContext& replyContext);

  folly::coro::Task<void> handleSubscribe(
      SubscribeRequest sub,
      std::shared_ptr<TrackPublisherImpl> trackPublisher,
      std::shared_ptr<ReplyContext> replyContext);

  folly::Expected<std::shared_ptr<FetchConsumer>, MoQPublishError>
  openFillStream(
      const std::shared_ptr<TrackPublisherImpl>& trackPublisher,
      RequestID requestID,
      const FillParameters& fill);

  void sendSubscribeOk(const SubscribeOk& subOk, ReplyContext& replyContext);
  void subscribeError(const SubscribeError& subErr, ReplyContext& replyContext);
  void unsubscribe(
      const Unsubscribe& unsubscribe,
      const std::shared_ptr<BidiStreamControl>& control = nullptr);
  // Backward compatibility forwarders
  void subscribeUpdate(const SubscribeUpdate& subUpdate) {
    requestUpdate(subUpdate);
  }
  void subscribeUpdateOk(const RequestOk& reqOk, RequestID existingReqID) {
    requestUpdateOk(reqOk, existingReqID);
  }
  void subscribeUpdateError(
      const SubscribeUpdateError& reqError,
      RequestID existingReqID) {
    requestUpdateError(reqError, existingReqID);
  }
  void sendPublishDone(const PublishDone& pubDone);

  void beginSubscriptionStat(PublisherImpl& pubTrack);
  void endSubscriptionStat(PublisherImpl& pubTrack);

  // A joining FETCH held for the SUBSCRIBE it references.
  struct JoiningDependency;
  class JoiningDependencyTimeout;
  using JoiningDependencyResult = folly::Expected<FullTrackName, FetchError>;

  folly::coro::Task<void> handleFetch(
      Fetch fetch,
      std::shared_ptr<FetchPublisherImpl> fetchPublisher,
      std::shared_ptr<ReplyContext> replyContext,
      std::shared_ptr<JoiningDependency> dependency);
  // Defers an unseen draft 18 ID, rejects an invalid ID, or returns null so an
  // active joining FETCH can proceed.
  folly::Expected<std::shared_ptr<JoiningDependency>, folly::Unit>
  prepareJoiningFetch(
      Fetch& fetch,
      const JoiningFetch& joining,
      ReplyContext& replyContext);
  bool isDeferrableUnseenJoiningID(RequestID joiningID, RequestID fetchID)
      const;
  folly::Expected<std::shared_ptr<JoiningDependency>, folly::Unit>
  deferJoiningFetch(
      RequestID fetchID,
      RequestID joiningID,
      ReplyContext& replyContext);
  void removeJoiningDependency(
      const std::shared_ptr<JoiningDependency>& dependency);
  // The SUBSCRIBE these FETCHes reference was read; its handler releases them.
  void bindJoiningDependencies(RequestID subscriptionID);
  void resolveJoiningDependencies(
      RequestID subscriptionID,
      const JoiningDependencyResult& result);
  void failJoiningDependencies(RequestID subscriptionID);
  void onJoiningDependencyTimeout(
      const std::shared_ptr<JoiningDependency>& dependency);

  void fetchOk(const FetchOk& fetchOk, ReplyContext& replyContext);
  void fetchError(const FetchError& fetchError, ReplyContext& replyContext);
  void fetchCancel(
      const FetchCancel& fetchCancel,
      const std::shared_ptr<BidiStreamControl>& control = nullptr);
  void onFetchStalled(RequestID requestID);

  class ReceiverSubscriptionHandle;
  folly::coro::Task<void> handlePublish(
      PublishRequest publish,
      std::shared_ptr<ReceiverSubscriptionHandle> publishHandle,
      std::shared_ptr<ReplyContext> replyContext);
  // publish: the peer PUBLISHed the track rather than this end SUBSCRIBing.
  std::shared_ptr<SubscribeTrackReceiveState> makeSubscribeTrackReceiveState(
      const FullTrackName& fullTrackName,
      RequestID requestID,
      std::shared_ptr<TrackConsumer> callback,
      TrackAlias alias,
      bool publish);
  // Returns false if the peer reused a live track alias.
  bool installPublishReceiveState(
      const FullTrackName& fullTrackName,
      RequestID requestID,
      TrackAlias alias,
      std::optional<uint64_t> publisherPriority,
      const std::shared_ptr<TrackConsumer>& consumer,
      std::shared_ptr<MoQTrackStats> trackStats);
  void publishOk(const PublishOk& pubOk, ReplyContext& replyContext);
  void publishError(
      const PublishError& publishError,
      ReplyContext& replyContext);

  class ReceiverFetchHandle;

  void onClientSetup(Setup clientSetup) override;
  void onServerSetup(Setup setup) override;
  void onSubscribe(SubscribeRequest subscribeRequest) override;
  void onSubscribeOk(SubscribeOk subscribeOk) override;
  void onRequestOk(RequestOk requestOk, FrameType frameType) override;
  void onRequestError(RequestError requestError, FrameType frameType) override;
  void onUnsubscribe(Unsubscribe unsubscribe) override;
  void onPublish(PublishRequest publish) override;
  void onPublishOk(PublishOk publishOk) override;
  void onPublishDone(PublishDone publishDone) override;
  void onMaxRequestID(MaxRequestID maxSubId) override;
  void onRequestsBlocked(RequestsBlocked requestsBlocked) override;
  void onFetch(Fetch fetch) override;
  void onFetchCancel(FetchCancel fetchCancel) override;
  void onFetchOk(FetchOk fetchOk) override;
  void onTrackStatus(TrackStatus trackStatus) override;
  void onTrackStatusOk(TrackStatusOk trackStatusOk) override;
  void onTrackStatusError(TrackStatusError trackStatusError) override;
  void onGoaway(Goaway goaway) override;
  void onRequestStreamGoaway(RequestID requestID, Goaway goaway) override;
  void onConnectionError(ErrorCode error) override;

  // PublishNamespace callback methods - default implementations for simple
  // clients
  void onPublishNamespace(PublishNamespace publishNamespace) override;
  void onPublishNamespaceDone(
      PublishNamespaceDone publishNamespaceDone) override;
  void onPublishNamespaceCancel(
      PublishNamespaceCancel publishNamespaceCancel) override;
  void onSubscribeNamespace(SubscribeNamespace subscribeNamespace) override;
  void onUnsubscribeNamespace(
      UnsubscribeNamespace unsubscribeNamespace) override;
  // synthesized: the subscriber made it up instead of receiving it.
  void handlePublishDone(PublishDone publishDone, bool synthesized);
  void removeSubscriptionState(TrackAlias alias, RequestID id);
  void endUnopenedFill(RequestID id);
  void checkForCloseOnDrain();

  void sendMaxRequestID(bool signalWriteLoop);
  void fetchComplete(RequestID requestID);

  // Retire a publisher's write-side state once it has no open data streams
  // left. Idempotent: several teardown paths can reach retirement.
  void publisherDrained(RequestID requestID);

  // Drop a SUBSCRIBE publisher's state after its request stream was reset for a
  // request-stream GOAWAY timeout. Mirrors onUnsubscribe's accounting but emits
  // no PUBLISH_DONE, since the reset itself signals the subscriber.
  void cleanupSubscribePublisherAfterGoawayReset(RequestID requestID);

  // Get the max requestID from the setup params. If MAX_REQUEST_ID key
  // is not present, we default to 0 as specified. 0 means that the peer
  // MUST NOT create any subscriptions
  static uint64_t getMaxRequestIDIfPresent(const SetupParameters& params);
  static uint64_t getMaxAuthTokenCacheSizeIfPresent(
      const SetupParameters& params,
      uint64_t version);
  static std::optional<std::string> getMoQTImplementationIfPresent(
      const SetupParameters& params);
  void setPublisherPriorityFromParams(
      const TrackRequestParameters& params,
      const Extensions& trackProperties,
      const std::shared_ptr<TrackPublisherImpl>& trackPublisher);
  void setPublisherPriorityFromParams(
      const TrackRequestParameters& params,
      const Extensions& trackProperties,
      const std::shared_ptr<SubscribeTrackReceiveState>& trackPublisher);
  void applyResolvedPublisherPriority(
      std::optional<uint64_t> advertised,
      const std::shared_ptr<SubscribeTrackReceiveState>& trackReceiveState);

 protected:
  // Protected members and methods for MoQRelaySession subclass access

  // Returns the shared ReplyContext for the control stream
  std::shared_ptr<ReplyContext> controlStreamReplyContext();

  // Impl methods - take ReplyContext so bidi stream callbacks can call them
  void onSubscribeImpl(
      SubscribeRequest subscribeRequest,
      std::shared_ptr<ReplyContext> replyContext);
  void onFetchImpl(Fetch fetch, std::shared_ptr<ReplyContext> replyContext);
  void onTrackStatusImpl(
      TrackStatus trackStatus,
      std::shared_ptr<ReplyContext> replyContext);
  void onPublishImpl(
      PublishRequest publish,
      std::shared_ptr<ReplyContext> replyContext,
      std::shared_ptr<BidiStreamControl> control = nullptr);
  virtual void onPublishNamespaceImpl(
      PublishNamespace publishNamespace,
      std::shared_ptr<ReplyContext> replyContext);

  // Returns false if nothing was sent, so no reply will arrive.
  bool requestUpdate(
      const RequestUpdate& reqUpdate,
      const std::shared_ptr<BidiStreamControl>& control = nullptr);

  folly::coro::Task<void> controlReadLoop(
      ReadHandleRef readHandle,
      proxygen::WebTransport::StreamData initialData,
      std::unique_ptr<MoQControlCodec> codec = nullptr,
      std::unique_ptr<BidiRequestCallback> bidiCallback = nullptr,
      std::shared_ptr<BidiStreamControl> control = nullptr,
      std::unique_ptr<MoQControlCodec::ControlCallback> senderCallback =
          nullptr);

  std::unique_ptr<MoQControlCodec> makeBidiCodec(
      MoQControlCodec::ControlCallback* callback,
      std::vector<FrameType> allowedFrames,
      std::optional<RequestID> requestID = std::nullopt,
      std::optional<FrameType> okType = std::nullopt,
      quic::CircularDeque<RequestID>* responseIDQueue = nullptr);

  // Core session state
  MoQControlCodec::Direction dir_;
  folly::MaybeManagedPtr<proxygen::WebTransport> wt_;
  std::shared_ptr<MoQExecutor> exec_;
  std::shared_ptr<MLogger> logger_ = nullptr;

  // Control channel state
  folly::IOBufQueue controlWriteBuf_{folly::IOBufQueue::cacheChainLength()};
  moxygen::TimedBaton controlWriteEvent_;
  std::shared_ptr<ReplyContext> controlStreamReplyContext_;

  std::unique_ptr<MoQControlCodec> controlCodec_;

  // Track management maps
  folly::F14FastMap<
      TrackAlias,
      std::shared_ptr<SubscribeTrackReceiveState>,
      TrackAlias::hash>
      subTracks_;
  folly::F14FastMap<
      RequestID,
      std::shared_ptr<FetchTrackReceiveState>,
      RequestID::hash>
      fetches_;
  folly::F14FastMap<RequestID, TrackAlias, RequestID::hash> reqIdToTrackAlias_;

  // Protected utility methods
  bool closeSessionIfRequestIDInvalid(
      RequestID requestID,
      bool skipCheck,
      bool isNewRequest,
      bool parityMatters = true);
  bool shouldRejectNewPeerRequestDueToGoaway() const;
  bool shouldFailNewLocalRequestDueToGoaway() const;
  // Before draft 22, a session holds one subscription per track each way.
  bool oneSubscriptionPerTrack() const;
  // The error for a new local request that must not start: the session is
  // closed, or draining unless allowedWhileDraining, or got a GOAWAY.
  std::optional<RequestError> refuseNewLocalRequest(
      bool allowedWhileDraining = false) const;
  uint8_t getRequestIDMultiplier() const {
    return 2;
  }
  // Initialize request-ID flow control limits. On draft-18+ these are
  // unbounded (the QUIC bidi stream limit governs instead).
  void initLocalMaxRequestID(uint64_t fromParam);
  void initPeerMaxRequestID(const Parameters& peerParams);
  void deliverBufferedData(TrackAlias trackAlias);
  void aliasifyAuthTokens(Parameters& params);
  RequestID getNextRequestID();
  // Cancels the request unless dismissed once its reply arrives. It runs where
  // the awaiting coroutine resumes, on the session executor.
  auto cancelOnExit(RequestID requestID) {
    return folly::makeGuard(
        [this, requestID] { cancelLocalRequest(requestID); });
  }
  // Runs the handler for a peer's request. Its cancellation token fires when
  // the peer cancels the request or the session closes, and the request stays
  // registered until the handler returns, whichever path it takes.
  void spawnInboundHandler(
      RequestID requestID,
      folly::coro::Task<void> handler);
  // Starts task on the session executor under token. onDone runs when the task
  // ends, however it ends.
  void startDetached(
      folly::CancellationToken token,
      folly::coro::Task<void> task);
  void startDetached(
      folly::CancellationToken token,
      folly::coro::Task<void> task,
      folly::Function<void()> onDone);
  // Returns whether a handler was still running.
  bool cancelInboundRequest(RequestID requestID);

  // Drops a pending request we sent and cancels it at the peer.
  virtual void cancelLocalRequest(RequestID requestID);
  // A reply can still arrive for a request that was cancelled and erased.
  bool isLocallyIssuedRequestID(RequestID requestID) const {
    return requestID.value < nextRequestID_ &&
        requestID.value % getRequestIDMultiplier() ==
        nextRequestID_ % getRequestIDMultiplier();
  }
  // Resolves joining.joiningRequestID (including the std::nullopt auto-resolve
  // case) and validates the resulting state against fullTrackName.  Sets
  // joining.joiningRequestID to the resolved value when std::nullopt is passed.
  folly::Expected<std::shared_ptr<SubscribeTrackReceiveState>, FetchError>
  resolveJoiningFetch(
      RequestID requestID,
      JoiningFetch& joining,
      const FullTrackName& fullTrackName);
  void setRequestSession() {
    folly::RequestContext::get()->setContextData(
        sessionRequestToken(),
        std::make_unique<MoQSessionRequestData>(shared_from_this()));
  }
  void retireRequestID(bool signalWriteLoop);

  // Virtual cleanup method for proper inheritance pattern (moved from private)
  virtual void cleanup();

  // PublishNamespace response methods - available for responding to
  // incoming publishNamespaces
  void publishNamespaceError(
      const PublishNamespaceError& publishNamespaceError,
      ReplyContext& replyContext);
  void subscribeNamespaceError(
      const SubscribeNamespaceError& subscribeNamespaceError,
      ReplyContext& replyContext);

  void subscribeTracksError(
      const SubscribeTracksError& subscribeTracksError,
      ReplyContext& replyContext);

  virtual void onSubscribeNamespaceImpl(
      const SubscribeNamespace& subscribeNamespace,
      std::shared_ptr<ReplyContext> replyContext);

  virtual void onSubscribeTracksImpl(
      const SubscribeTracks& subscribeTracks,
      std::shared_ptr<ReplyContext> replyContext);

  virtual void onSubscribeTracksStreamClosed(
      RequestID /*requestID*/,
      ResetStreamErrorCode /*code*/) {}

  // REQUEST_UPDATE error response - available for subclass handlers
  void requestUpdateError(
      const SubscribeUpdateError& requestError,
      RequestID existingRequestID,
      bool terminateExisting = true);

  // Tear down the request whose REQUEST_UPDATE failed. For SUBSCRIBE/PUBLISH
  // tracks this terminates the subscription with PUBLISH_DONE(UPDATE_FAILED)
  // and resets its subgroups; for FETCH it resets the FETCH data stream.
  // MoQRelaySession overrides this to close the bidi stream of a failed
  // SUBSCRIBE_NAMESPACE / PUBLISH_NAMESPACE update.
  virtual void terminateExistingRequest(
      RequestID existingRequestID,
      const SubscribeUpdateError& requestError);

  // REQUEST_UPDATE ok response - available for subclass handlers
  void requestUpdateOk(const RequestOk& requestOk, RequestID existingRequestID);

  // Returns the reply context for REQUEST_UPDATE responses: the responder's
  // bidi reply context in draft 18+, otherwise the shared control stream.
  // Returns nullptr only when the request can no longer be found.
  virtual ReplyContext* getRequestUpdateReplyContext(
      RequestID existingRequestID);

  // Priority for a control or request stream.
  quic::PriorityQueue::Priority controlPriority() const;

  // REQUEST_UPDATE handler (protected for subclass access)
  void onRequestUpdate(RequestUpdate requestUpdate) override;

  // Type-specific REQUEST_UPDATE handlers
  virtual void handleSubscribeRequestUpdate(
      RequestUpdate requestUpdate,
      std::shared_ptr<TrackPublisherImpl> trackPublisher);
  virtual void handleFetchRequestUpdate(
      const RequestUpdate& requestUpdate,
      const std::shared_ptr<FetchPublisherImpl>& fetchPublisher);

  // A copy of moqFrameWriter_ that reports its frames on streamID.
  MoQFrameWriter makeStreamWriter(uint64_t streamID) const;

  // Core frame writer and stats callbacks needed by MoQRelaySession.
  // moqFrameWriter_ serializes control-stream frames.
  MoQFrameWriter moqFrameWriter_;
  std::shared_ptr<MoQPublisherStatsCallback> publisherStatsCallback_{nullptr};
  std::shared_ptr<MoQSubscriberStatsCallback> subscriberStatsCallback_{nullptr};

  // Handlers and cancellation needed by MoQRelaySession
  folly::CancellationSource cancellationSource_;
  folly::F14FastMap<RequestID, folly::CancellationSource, RequestID::hash>
      inboundRequests_;
  std::shared_ptr<Subscriber> subscribeHandler_;
  std::shared_ptr<Publisher> publishHandler_;

  // The reply to a local PUBLISH, TRACK_STATUS or REQUEST_UPDATE. The pending
  // entry owns the promise, so erasing it unanswered breaks the waiter; the
  // reply travels through the shared result slot, which the waiter reads once
  // the promise is fulfilled.
  template <typename T>
  struct LocalReply {
    using Result = folly::Expected<T, RequestError>;

    // Returns the reply and the future its waiter awaits.
    static std::pair<LocalReply, folly::coro::Future<void>> make() {
      auto [promise, future] = folly::coro::makePromiseContract<void>();
      return {
          LocalReply{
              std::move(promise), std::make_shared<std::optional<Result>>()},
          std::move(future)};
    }

    void setResult(Result value) {
      if (!promise.isFulfilled()) {
        *result = std::move(value);
        promise.setValue();
      }
    }

    folly::coro::Promise<void> promise;
    std::shared_ptr<std::optional<Result>> result;
  };

  // Consolidated pending request state using bespoke discriminated union
  class PendingRequestState {
   public:
    enum class Type : uint8_t {
      SUBSCRIBE_TRACK,
      PUBLISH,
      TRACK_STATUS,
      FETCH,
      REQUEST_UPDATE,
      // PublishNamespace types - only handled by MoQRelaySession subclass
      PUBLISH_NAMESPACE,
      SUBSCRIBE_NAMESPACE,
      SUBSCRIBE_TRACKS // draft 18+
    };

    // Make polymorphic for subclassing - destructor implemented below

   protected:
    Type type_{Type::SUBSCRIBE_TRACK};
    union Storage {
      Storage() {}
      ~Storage() {}

      std::shared_ptr<SubscribeTrackReceiveState> subscribeTrack_;
      LocalReply<PublishOk> publish_;
      LocalReply<TrackStatusOk> trackStatus_;
      std::shared_ptr<FetchTrackReceiveState> fetchTrack_;
      LocalReply<RequestOk> requestUpdate_;
    } storage_;

   public:
    // Factory methods for type-safe construction returning unique_ptr
    static std::unique_ptr<PendingRequestState> makeSubscribeTrack(
        std::shared_ptr<SubscribeTrackReceiveState> state) {
      auto result = std::make_unique<PendingRequestState>();
      result->type_ = Type::SUBSCRIBE_TRACK;
      new (&result->storage_.subscribeTrack_) auto(std::move(state));
      return result;
    }

    static std::unique_ptr<PendingRequestState> makePublish(
        LocalReply<PublishOk> reply) {
      auto result = std::make_unique<PendingRequestState>();
      result->type_ = Type::PUBLISH;
      new (&result->storage_.publish_) auto(std::move(reply));
      return result;
    }

    static std::unique_ptr<PendingRequestState> makeTrackStatus(
        LocalReply<TrackStatusOk> reply) {
      auto result = std::make_unique<PendingRequestState>();
      result->type_ = Type::TRACK_STATUS;
      new (&result->storage_.trackStatus_) auto(std::move(reply));
      return result;
    }

    static std::unique_ptr<PendingRequestState> makeFetch(
        std::shared_ptr<FetchTrackReceiveState> state) {
      auto result = std::make_unique<PendingRequestState>();
      result->type_ = Type::FETCH;
      new (&result->storage_.fetchTrack_) auto(std::move(state));
      return result;
    }

    static std::unique_ptr<PendingRequestState> makeRequestUpdate(
        LocalReply<RequestOk> reply) {
      auto result = std::make_unique<PendingRequestState>();
      result->type_ = Type::REQUEST_UPDATE;
      new (&result->storage_.requestUpdate_) auto(std::move(reply));
      return result;
    }

    // Delete copy/move operations as this is held in unique_ptr
    PendingRequestState(const PendingRequestState&) = delete;
    PendingRequestState(PendingRequestState&&) = delete;
    PendingRequestState& operator=(const PendingRequestState&) = delete;
    PendingRequestState& operator=(PendingRequestState&&) = delete;

    // Virtual destructor implementation
    virtual ~PendingRequestState() {
      switch (type_) {
        case Type::SUBSCRIBE_TRACK:
          storage_.subscribeTrack_.~shared_ptr();
          break;
        case Type::PUBLISH:
          storage_.publish_.~LocalReply();
          break;
        case Type::TRACK_STATUS:
          storage_.trackStatus_.~LocalReply();
          break;
        case Type::FETCH:
          // If FETCH storage is added, destroy it here, e.g.:
          storage_.fetchTrack_.~shared_ptr<FetchTrackReceiveState>();
          break;
        case Type::REQUEST_UPDATE:
          storage_.requestUpdate_.~LocalReply();
          break;
        case Type::PUBLISH_NAMESPACE:
        case Type::SUBSCRIBE_NAMESPACE:
        case Type::SUBSCRIBE_TRACKS:
          // These types are handled by MoQRelaySession subclass destructor
          break;
      }
    }

    // Duck typing access - overloaded functions for each type
    std::shared_ptr<SubscribeTrackReceiveState>* tryGetSubscribeTrack() {
      return type_ == Type::SUBSCRIBE_TRACK ? &storage_.subscribeTrack_
                                            : nullptr;
    }

    FrameType getFrameType(bool ok) const {
      switch (type_) {
        case Type::SUBSCRIBE_TRACK:
          return ok ? FrameType::SUBSCRIBE_OK : FrameType::SUBSCRIBE_ERROR;
        case Type::PUBLISH:
          return ok ? FrameType::PUBLISH_OK : FrameType::PUBLISH_ERROR;
        case Type::TRACK_STATUS:
          return ok ? FrameType::TRACK_STATUS_OK : FrameType::TRACK_STATUS;
        case Type::FETCH:
          return ok ? FrameType::FETCH_OK : FrameType::FETCH_ERROR;
        case Type::REQUEST_UPDATE:
          return ok ? FrameType::REQUEST_OK : FrameType::REQUEST_ERROR;
        case Type::PUBLISH_NAMESPACE:
          return ok ? FrameType::PUBLISH_NAMESPACE_OK
                    : FrameType::PUBLISH_NAMESPACE_ERROR;
        case Type::SUBSCRIBE_NAMESPACE:
          return ok ? FrameType::SUBSCRIBE_NAMESPACE_OK
                    : FrameType::SUBSCRIBE_NAMESPACE_ERROR;
        case Type::SUBSCRIBE_TRACKS:
          // Draft 18 uses unified REQUEST_OK / REQUEST_ERROR.
          return ok ? FrameType::REQUEST_OK : FrameType::REQUEST_ERROR;
      }
      folly::assume_unreachable();
    }
    FrameType getOkFrameType() const {
      return getFrameType(true);
    }

    FrameType getErrorFrameType() const {
      return getFrameType(false);
    }

    Type type() const {
      return type_;
    }

    virtual folly::Expected<Type, folly::Unit> setError(
        RequestError error,
        FrameType frameType);

    const std::shared_ptr<SubscribeTrackReceiveState>* tryGetSubscribeTrack()
        const {
      return type_ == Type::SUBSCRIBE_TRACK ? &storage_.subscribeTrack_
                                            : nullptr;
    }

    LocalReply<PublishOk>* tryGetPublish() {
      return type_ == Type::PUBLISH ? &storage_.publish_ : nullptr;
    }

    LocalReply<TrackStatusOk>* tryGetTrackStatus() {
      return type_ == Type::TRACK_STATUS ? &storage_.trackStatus_ : nullptr;
    }

    std::shared_ptr<FetchTrackReceiveState>* tryGetFetch() {
      return type_ == Type::FETCH ? &storage_.fetchTrack_ : nullptr;
    }

    LocalReply<RequestOk>* tryGetRequestUpdate() {
      return type_ == Type::REQUEST_UPDATE ? &storage_.requestUpdate_ : nullptr;
    }

    Type getType() const {
      return type_;
    }

    // For SUBSCRIBE_TRACK / FETCH the held track owns the control; set on
    // the track instead — bidiControl() delegates.
    void setBidiControl(std::shared_ptr<BidiStreamControl> control) {
      bidiControl_ = std::move(control);
    }
    const std::shared_ptr<BidiStreamControl>& bidiControl() const;

   public:
    // Default constructor - only use via factory methods
    PendingRequestState() = default;

   private:
    std::shared_ptr<BidiStreamControl> bidiControl_;
  };

  // Pending requests map - declared after PendingRequestState class
  folly::F14FastMap<
      RequestID,
      std::unique_ptr<PendingRequestState>,
      RequestID::hash>
      pendingRequests_;

  // Type alias for pending request iterator
  using PendingRequestIterator = folly::F14FastMap<
      RequestID,
      std::unique_ptr<PendingRequestState>,
      RequestID::hash>::iterator;

  // Drop the per-request bookkeeping (track maps, pending-track sets) for a
  // request that ended without an OK: an error reply, an early stream close,
  // or a local cancel.
  void cleanupUnansweredRequest(
      PendingRequestState& pendingState,
      RequestID requestID);

  void handleTrackStatusOkFromRequestOk(const RequestOk& requestOk);
  void handlePublishOkFromRequestOk(const RequestOk& requestOk);
  void handleSubscribeUpdateOkFromRequestOk(
      const RequestOk& requestOk,
      PendingRequestIterator reqIt);

  // Draft 18+: Track Properties on REQUEST_OK are only permitted for
  // TRACK_STATUS_OK. For all other shorthands receiving Track Properties is a
  // PROTOCOL_VIOLATION (spec section 10.5). Returns true if the frame is
  // valid; if it returns false the session has already been closed.
  bool validateRequestOkTrackProperties(
      const RequestOk& requestOk,
      FrameType resolvedFrameType);

  // Draft 18+: the delivery-timeout params accept REQUEST_OK at parse time (so
  // PUBLISH_OK, sent as REQUEST_OK, is accepted), but among REQUEST_OK
  // responses they are valid only for PUBLISH_OK. Once the shorthand resolves,
  // reject them for any other response. Returns true if valid; if it returns
  // false the session has already been closed.
  bool validateRequestOkParams(
      const RequestOk& requestOk,
      FrameType resolvedFrameType);

 protected:
  const uint64_t negotiatedVersion_;

  // Shared receive-side auth token cache. All codecs that parse auth tokens
  // (control stream, SUBSCRIBE_NAMESPACE bidi streams, etc.) point to
  // this cache so that aliases registered on one stream are visible on all
  // others and the total budget is enforced once rather than per-codec.
  static constexpr uint64_t kMaxReceiveTokenCacheSize{4096};
  MoQTokenCache receiveTokenCache_;

 private:
  class GoawayTimeoutCallback;
  class ControlStreamLossTimeoutCallback;

  // A data stream read loop that is waiting for an unknown track alias.  The
  // waiting coroutine frame owns it, so any unwind deregisters it.
  struct AliasWaiter {
    AliasWaiter(MoQSession& session, TrackAlias alias)
        : session_(session), alias_(alias) {}
    ~AliasWaiter();

    void deliver();

    TimedBaton baton;
    folly::IntrusiveListHook hook;

   private:
    MoQSession& session_;
    TrackAlias alias_;
  };
  using AliasWaiterList = folly::IntrusiveList<AliasWaiter, &AliasWaiter::hook>;

  // A bidi stream that arrived before SETUP completed.  The waiting coroutine
  // frame owns it, so any unwind deregisters it.
  struct SetupWaiter {
    TimedBaton baton;
    folly::IntrusiveListHook hook;
  };

  // Private implementation methods
  void initializeVersionState();
  // Returns false if an extension rejected the SETUPs and closed the session.
  bool negotiateMessageParameters();
  void markSetupComplete();
  void pruneBufferedSubgroups(TrackAlias alias);
  void scheduleGoawayTimeout(uint64_t timeoutMs);
  void cancelGoawayTimeout();
  void onGoawayTimeoutExpired();
  bool hasOpenRequests() const;
  bool egressIdle() const;
  void addPublisher(
      RequestID requestID,
      std::shared_ptr<PublisherImpl> publisher);

  // Maps each subscribed track to its request. Empty unless
  // oneSubscriptionPerTrack().
  class TrackSubscriptions {
   public:
    bool contains(const FullTrackName& ftn) const {
      return requests_.contains(ftn);
    }
    void add(const FullTrackName& ftn, RequestID requestID) {
      requests_.try_emplace(ftn, requestID);
    }
    void remove(const FullTrackName& ftn, RequestID requestID) {
      auto it = requests_.find(ftn);
      if (it != requests_.end() && it->second == requestID) {
        requests_.erase(it);
      }
    }
    void clear() {
      requests_.clear();
    }

   private:
    folly::F14FastMap<FullTrackName, RequestID, FullTrackName::hash> requests_;
  };

  // Private session state
  folly::F14FastMap<RequestID, std::shared_ptr<PublisherImpl>, RequestID::hash>
      pubTracks_;
  // SUBSCRIBEs this session serves and PUBLISHes it sends.
  TrackSubscriptions publishedTracks_;
  // SUBSCRIBEs this session sends and PUBLISHes it accepts.
  TrackSubscriptions subscribedTracks_;
  folly::F14FastSet<FullTrackName, FullTrackName::hash> pendingPublishTracks_;
  folly::F14FastSet<FullTrackName, FullTrackName::hash> pendingSubscribeTracks_;
  // Datagrams that arrived before their track alias was known. handleDatagram
  // keeps at most kMaxBufferedTracks + 1 tracks.
  std::vector<std::pair<TrackAlias, std::vector<Payload>>> bufferedDatagrams_;
  folly::F14FastMap<
      RequestID,
      std::vector<std::shared_ptr<JoiningDependency>>,
      RequestID::hash>
      joiningDependencies_;
  size_t numJoiningDependencies_{0};

  // QuicWebTransport allows one uni stream credit waiter at a time, so every
  // request on the session shares a single transport wait.
  folly::SemiFuture<folly::Unit> awaitUniStreamCredit();
  std::vector<folly::Promise<folly::Unit>> uniStreamCreditWaiters_;
  bool waitingForUniStreamCredit_{false};
  UniStreamQueue uniStreamQueue_{
      wt_.get(),
      exec_.get(),
      [this] { return awaitUniStreamCredit(); },
      cancellationSource_.getToken()};
  // F14Node: moving an intrusive list head would relink every waiter.
  folly::F14NodeMap<TrackAlias, AliasWaiterList, TrackAlias::hash>
      bufferedSubgroups_;

  uint64_t closedRequests_{0};
  uint64_t maxConcurrentRequests_{100};
  uint64_t peerMaxRequestID_{0};

  folly::coro::Promise<Setup> setupPromise_;
  folly::coro::Future<Setup> setupFuture_;
  std::optional<SetupParameters> localSetupParams_;
  std::optional<SetupParameters> peerSetupParams_;
  std::shared_ptr<MessageParameterExtensions> messageParameterExtensions_{
      std::make_shared<MessageParameterExtensions>()};
  std::vector<std::shared_ptr<MoQExtension>> extensions_;
  bool setupComplete_{false};
  folly::IntrusiveList<SetupWaiter, &SetupWaiter::hook> setupWaiters_;
  bool peerControlStreamReceived_{false};
  struct BufferedUniStream {
    ReadHandleRef readHandle;
    proxygen::WebTransport::StreamData initialData;
  };
  std::vector<BufferedUniStream> bufferedPreSetupUniStreams_;
  bool draining_{false};
  bool drainFlushing_{false};
  std::shared_ptr<EgressAckTracker> egressTracker_{
      std::make_shared<EgressAckTracker>()};
  bool receivedGoaway_{false};
  std::optional<RequestID> receivedGoawayRequestID_;

  uint64_t nextRequestID_{0};
  uint64_t nextPeerRequestIDForGoaway_{0};
  uint64_t maxRequestID_{0};

  ServerSetupCallback* serverSetupCallback_{nullptr};
  MoQSessionCloseCallback* closeCallback_{nullptr};
  MoQSettings moqSettings_;
  uint64_t nextGroupRank_{0};

  bool authTokenCacheEnabled_{true};

  // Send-side auth token cache (for aliasifyAuthTokens).
  MoQTokenCache tokenCache_{1024};

  // Cached transport info to avoid expensive getTransportInfo calls
  mutable quic::TransportInfo cachedTransportInfo_;
  mutable std::chrono::steady_clock::time_point lastTransportInfoUpdate_{};
  std::unique_ptr<GoawayTimeoutCallback> goawayTimeout_;
  std::unique_ptr<ControlStreamLossTimeoutCallback> controlStreamLossTimeout_;
  std::optional<CloseResult> closeResult_;
  bool closed_{false};
  std::string authority_;
  std::string path_;
};
} // namespace moxygen
