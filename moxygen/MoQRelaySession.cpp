/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <folly/CppAttributes.h>
#include <folly/coro/Collect.h>
#include <folly/coro/FutureUtil.h>
#include <folly/logging/xlog.h>
#include <moxygen/BidiStreamControl.h>
#include <moxygen/MoQRelaySession.h>
#include <moxygen/ReplyContext.h>

#include <utility>

using folly::coro::co_awaitTry;
using folly::coro::co_error;

namespace moxygen {

std::function<std::shared_ptr<MoQSession>(
    folly::MaybeManagedPtr<proxygen::WebTransport>,
    uint64_t,
    std::shared_ptr<MoQExecutor>)>
MoQRelaySession::createRelaySessionFactory() {
  static auto factory = [](folly::MaybeManagedPtr<proxygen::WebTransport> wt,
                           uint64_t negotiatedVersion,
                           std::shared_ptr<MoQExecutor> exec) {
    return std::static_pointer_cast<MoQSession>(
        std::make_shared<MoQRelaySession>(
            wt, negotiatedVersion, std::move(exec)));
  };
  return factory;
}

// Inner class implementations (moved from MoQSession.cpp)

class MoQRelaySession::SubscriberPublishNamespaceCallback
    : public Subscriber::PublishNamespaceCallback {
 public:
  SubscriberPublishNamespaceCallback(
      std::weak_ptr<MoQRelaySession> session,
      RequestID requestID,
      std::shared_ptr<ReplyContext> replyContext)
      : session_(std::move(session)),
        requestID_(requestID),
        replyContext_(std::move(replyContext)) {}

  void publishNamespaceCancel(
      std::optional<ResetStreamErrorCode> error = std::nullopt) override {
    auto session = session_.lock();
    if (!session) {
      return;
    }
    PublishNamespaceCancel pubNsCan;
    pubNsCan.requestID = requestID_;
    pubNsCan.errorCode = PublishNamespaceErrorCode::INTERNAL_ERROR;
    if (error) {
      error = appResetStreamErrorCode(*error);
    }
    session->publishNamespaceCancel(pubNsCan, std::move(replyContext_), error);
  }

 private:
  std::weak_ptr<MoQRelaySession> session_;
  RequestID requestID_;
  std::shared_ptr<ReplyContext> replyContext_;
};

class MoQRelaySession::PublisherPublishNamespaceHandle
    : public Subscriber::PublishNamespaceHandle {
 public:
  PublisherPublishNamespaceHandle(
      std::shared_ptr<MoQRelaySession> session,
      PublishNamespaceOk pubNsOk,
      std::shared_ptr<ReplyContext> replyCtx)
      : Subscriber::PublishNamespaceHandle(std::move(pubNsOk)),
        session_(std::move(session)),
        replyCtx_(std::move(replyCtx)) {}
  PublisherPublishNamespaceHandle(const PublisherPublishNamespaceHandle&) =
      delete;
  PublisherPublishNamespaceHandle& operator=(
      const PublisherPublishNamespaceHandle&) = delete;
  PublisherPublishNamespaceHandle(PublisherPublishNamespaceHandle&&) = delete;
  PublisherPublishNamespaceHandle& operator=(
      PublisherPublishNamespaceHandle&&) = delete;
  ~PublisherPublishNamespaceHandle() override {
    publishNamespaceDone();
  }

  void publishNamespaceDone(
      ResetStreamErrorCode code = ResetStreamErrorCode::CANCELLED) override {
    if (session_) {
      PublishNamespaceDone pubNsDone{
          publishNamespaceOk().requestID, appResetStreamErrorCode(code)};
      session_->publishNamespaceDone(pubNsDone, std::move(replyCtx_));
      session_.reset();
    }
  }

  folly::coro::Task<RequestUpdateResult> requestUpdate(
      RequestUpdate reqUpdate) override {
    co_return folly::makeUnexpected(
        RequestError{
            reqUpdate.requestID,
            RequestErrorCode::NOT_SUPPORTED,
            "REQUEST_UPDATE not supported for PUBLISH_NAMESPACE"});
  }

 private:
  std::shared_ptr<MoQRelaySession> session_;
  std::shared_ptr<ReplyContext> replyCtx_;
};

class MoQRelaySession::SubscribeNamespaceHandle
    : public Publisher::SubscribeNamespaceHandle {
 public:
  SubscribeNamespaceHandle(
      std::shared_ptr<MoQRelaySession> session,
      SubscribeNamespaceOk subNsOk,
      std::shared_ptr<BidiStreamControl> control)
      : Publisher::SubscribeNamespaceHandle(std::move(subNsOk)),
        session_(std::move(session)),
        control_(std::move(control)) {}
  SubscribeNamespaceHandle(const SubscribeNamespaceHandle&) = delete;
  SubscribeNamespaceHandle& operator=(const SubscribeNamespaceHandle&) = delete;
  SubscribeNamespaceHandle(SubscribeNamespaceHandle&&) = delete;
  SubscribeNamespaceHandle& operator=(SubscribeNamespaceHandle&&) = delete;
  ~SubscribeNamespaceHandle() override {
    unsubscribeNamespace();
  }

  void unsubscribeNamespace(
      ResetStreamErrorCode code = ResetStreamErrorCode::CANCELLED) override {
    if (session_) {
      if (session_->isClosed()) {
        session_.reset();
        return;
      }
      session_->consumerEnds_.erase(subscribeNamespaceOk_->requestID);
      // The spec accepts either FIN or RESET_STREAM as the cancel signal; RST
      // matches SUBSCRIBE / FETCH / SUBSCRIBE_TRACKS.
      MOQ_SUBSCRIBER_STATS(
          session_->subscriberStatsCallback_, onUnsubscribeNamespace);
      control_->cancel(appResetStreamErrorCode(code));
      session_.reset();
    }
  }

  folly::coro::Task<RequestUpdateResult> requestUpdate(
      RequestUpdate reqUpdate) override {
    if (!session_) {
      co_return folly::makeUnexpected(
          RequestError{
              reqUpdate.requestID,
              RequestErrorCode::INTERNAL_ERROR,
              "SUBSCRIBE_NAMESPACE subscription no longer active"});
    }
    // Forward the update to the peer on this subscription's own bidi stream.
    // The prefix (or other mutable state) is carried in reqUpdate.params and
    // decoded by the responder; this side is a pure forwarder.
    co_return co_await session_->sendRequestUpdateOnBidi(
        std::move(reqUpdate), subscribeNamespaceOk_->requestID, control_);
  }

 private:
  std::shared_ptr<MoQRelaySession> session_;
  std::shared_ptr<BidiStreamControl> control_;
};

// Draft 18+: handle returned to subscribers from
// MoQRelaySession::subscribeTracks
class MoQRelaySession::SubscribeTracksHandle
    : public Publisher::SubscribeTracksHandle {
 public:
  SubscribeTracksHandle(
      std::shared_ptr<MoQRelaySession> session,
      RequestOk subTracksOk,
      std::shared_ptr<BidiStreamControl> control)
      : Publisher::SubscribeTracksHandle(std::move(subTracksOk)),
        session_(session),
        control_(std::move(control)) {}

  SubscribeTracksHandle(const SubscribeTracksHandle&) = delete;
  SubscribeTracksHandle& operator=(const SubscribeTracksHandle&) = delete;
  SubscribeTracksHandle(SubscribeTracksHandle&&) = delete;
  SubscribeTracksHandle& operator=(SubscribeTracksHandle&&) = delete;

  ~SubscribeTracksHandle() override {
    unsubscribeTracks();
  }

  void unsubscribeTracks(
      ResetStreamErrorCode code = ResetStreamErrorCode::CANCELLED) override {
    auto session = session_.lock();
    if (!session || session->isClosed()) {
      session_.reset();
      control_.reset();
      return;
    }
    session->consumerEnds_.erase(subscribeTracksOk_->requestID);
    if (control_) {
      // No UNSUBSCRIBE_TRACKS wire frame — cancel via RST. FIN means
      // "no more REQUEST_UPDATE", not cancel.
      control_->cancel(appResetStreamErrorCode(code));
    }
    control_.reset();
    session_.reset();
  }

  folly::coro::Task<RequestUpdateResult> requestUpdate(
      RequestUpdate reqUpdate) override {
    auto session = session_.lock();
    if (!session) {
      co_return folly::makeUnexpected(
          RequestError{
              reqUpdate.requestID,
              RequestErrorCode::INTERNAL_ERROR,
              "SUBSCRIBE_TRACKS subscription no longer active"});
    }
    // Forward the update to the peer on this subscription's own bidi stream.
    // The new prefix is carried in reqUpdate.params and decoded by the
    // responder; this side is a pure forwarder.
    co_return co_await session->sendRequestUpdateOnBidi(
        std::move(reqUpdate), subscribeTracksOk_->requestID, control_);
  }

 private:
  std::weak_ptr<MoQRelaySession> session_;
  std::shared_ptr<BidiStreamControl> control_;
};

// MoQRelayPendingRequestState - extends base PendingRequestState with
// publishNamespace support
class MoQRelaySession::MoQRelayPendingRequestState
    : public PendingRequestState {
 public:
  // Constructor for publishNamespace types
  explicit MoQRelayPendingRequestState(
      PendingPublishNamespace publishNamespace) {
    type_ = Type::PUBLISH_NAMESPACE;
    new (&publishNamespaceStorage_)
        PendingPublishNamespace(std::move(publishNamespace));
  }

  MoQRelayPendingRequestState(const MoQRelayPendingRequestState&) = delete;
  MoQRelayPendingRequestState& operator=(const MoQRelayPendingRequestState&) =
      delete;
  MoQRelayPendingRequestState(MoQRelayPendingRequestState&&) = delete;
  MoQRelayPendingRequestState& operator=(MoQRelayPendingRequestState&&) =
      delete;

  // Tag for disambiguating SUBSCRIBE_TRACKS construction; the promise type is
  // identical to SUBSCRIBE_NAMESPACE's, so we use a tag rather than
  // overloading.
  struct SubscribeTracksTag {};

  explicit MoQRelayPendingRequestState(
      folly::coro::Promise<
          folly::Expected<SubscribeNamespaceOk, SubscribeNamespaceError>>
          promise) {
    type_ = Type::SUBSCRIBE_NAMESPACE;
    new (&subscribeNamespaceStorage_) auto(std::move(promise));
  }

  MoQRelayPendingRequestState(
      folly::coro::Promise<folly::Expected<RequestOk, RequestError>> promise,
      SubscribeTracksTag) {
    type_ = Type::SUBSCRIBE_TRACKS;
    new (&subscribeNamespaceStorage_) auto(std::move(promise));
  }

  folly::Expected<Type, folly::Unit> setError(
      RequestError error,
      FrameType frameType) override {
    switch (type_) {
      case Type::PUBLISH_NAMESPACE:
        if (auto* publishNamespacePtr = tryGetPublishNamespace(this)) {
          publishNamespacePtr->promise.setValue(
              folly::makeUnexpected(std::move(error)));
          return type_;
        }
        return folly::makeUnexpected(folly::unit);
      case Type::SUBSCRIBE_NAMESPACE:
        if (auto* subscribeNamespacePtr = tryGetSubscribeNamespace(this)) {
          subscribeNamespacePtr->setValue(
              folly::makeUnexpected(std::move(error)));
          return type_;
        }
        return folly::makeUnexpected(folly::unit);
      case Type::SUBSCRIBE_TRACKS:
        if (auto* subscribeTracksPtr = tryGetSubscribeTracks(this)) {
          subscribeTracksPtr->setValue(folly::makeUnexpected(std::move(error)));
          return type_;
        }
        return folly::makeUnexpected(folly::unit);
      default:
        return PendingRequestState::setError(std::move(error), frameType);
    }
  }

  // Factory methods for publishNamespace types
  static std::unique_ptr<MoQRelayPendingRequestState> makePublishNamespace(
      PendingPublishNamespace pendingPublishNamespace) {
    return std::make_unique<MoQRelayPendingRequestState>(
        std::move(pendingPublishNamespace));
  }

  static std::unique_ptr<MoQRelayPendingRequestState> makeSubscribeNamespace(
      folly::coro::Promise<
          folly::Expected<SubscribeNamespaceOk, SubscribeNamespaceError>>
          promise) {
    return std::make_unique<MoQRelayPendingRequestState>(std::move(promise));
  }

  static std::unique_ptr<MoQRelayPendingRequestState> makeSubscribeTracks(
      folly::coro::Promise<folly::Expected<RequestOk, RequestError>> promise) {
    return std::make_unique<MoQRelayPendingRequestState>(
        std::move(promise), SubscribeTracksTag{});
  }

  // Override destructor to handle publishNamespace storage
  ~MoQRelayPendingRequestState() override {
    switch (getType()) {
      case Type::PUBLISH_NAMESPACE:
        publishNamespaceStorage_.~PendingPublishNamespace();
        break;
      case Type::SUBSCRIBE_NAMESPACE:
      case Type::SUBSCRIBE_TRACKS:
        subscribeNamespaceStorage_.~Promise();
        break;
      default:
        // Base class handles other types
        break;
    }
  }

  // Additional tryGet methods for publishNamespace types
  static PendingPublishNamespace* FOLLY_NULLABLE
  tryGetPublishNamespace(PendingRequestState* base) {
    if (base && base->getType() == Type::PUBLISH_NAMESPACE) {
      auto* relay = static_cast<MoQRelayPendingRequestState*>(base);
      return &relay->publishNamespaceStorage_;
    }
    return nullptr;
  }

  static folly::coro::Promise<
      folly::Expected<SubscribeNamespaceOk, SubscribeNamespaceError>>*
      FOLLY_NULLABLE
      tryGetSubscribeNamespace(PendingRequestState* base) {
    if (base && base->getType() == Type::SUBSCRIBE_NAMESPACE) {
      auto* relay = static_cast<MoQRelayPendingRequestState*>(base);
      return &relay->subscribeNamespaceStorage_;
    }
    return nullptr;
  }

  static folly::coro::Promise<folly::Expected<RequestOk, RequestError>>*
      FOLLY_NULLABLE
      tryGetSubscribeTracks(PendingRequestState* base) {
    if (base && base->getType() == Type::SUBSCRIBE_TRACKS) {
      auto* relay = static_cast<MoQRelayPendingRequestState*>(base);
      // Underlying promise type is identical to SUBSCRIBE_NAMESPACE's.
      return &relay->subscribeNamespaceStorage_;
    }
    return nullptr;
  }

 private:
  // Extended storage for publishNamespace types (separate from base union)
  union {
    PendingPublishNamespace publishNamespaceStorage_;
    folly::coro::Promise<
        folly::Expected<SubscribeNamespaceOk, SubscribeNamespaceError>>
        subscribeNamespaceStorage_;
  };
};

void MoQRelaySession::cleanupRelayState() {
  // Clean up publishNamespace maps
  for (auto& pubNs : publishNamespaceCallbacks_) {
    if (pubNs.second) {
      pubNs.second->publishNamespaceCancel(
          ResetStreamErrorCode::SESSION_CLOSED);
    }
  }
  publishNamespaceCallbacks_.clear();

  for (auto& pubNs : publishNamespaceHandles_) {
    pubNs.second->publishNamespaceDone(ResetStreamErrorCode::SESSION_CLOSED);
  }
  publishNamespaceHandles_.clear();

  // Clean up subscribeNamespace handles
  for (auto& subNs : subscribeNamespaceHandles_) {
    if (subNs.second) {
      subNs.second->unsubscribeNamespace(ResetStreamErrorCode::SESSION_CLOSED);
    }
  }
  subscribeNamespaceHandles_.clear();
  requestUpdateReplyContexts_.clear();

  // Draft 18+: drop subscribeTracks handles too.
  for (auto& subTracks : subscribeTracksHandles_) {
    if (subTracks.second) {
      subTracks.second->unsubscribeTracks(ResetStreamErrorCode::SESSION_CLOSED);
    }
  }
  subscribeTracksHandles_.clear();

  // A request still waiting for its OK fails in MoQSession::cleanup() instead.
  auto consumerEnds = std::exchange(consumerEnds_, {});
  for (auto& [requestID, consumerEnd] : consumerEnds) {
    if (!pendingRequests_.contains(requestID)) {
      consumerEnd(ResetStreamErrorCode::SESSION_CLOSED);
    }
  }
}

void MoQRelaySession::cleanup() {
  // Set up request context so publishNamespaceDone() can identify this session.
  // This is needed because cleanup() is called directly (not from a message
  // handler) and MoQRelay::publishNamespaceDone() uses getRequestSession() to
  // verify ownership.
  folly::RequestContextScopeGuard guard;
  setRequestSession();

  cleanupRelayState();

  // Call parent cleanup to handle base class cleanup
  MoQSession::cleanup();
}

void MoQRelaySession::onRequestUpdate(RequestUpdate requestUpdate) {
  auto existingRequestID = requestUpdate.existingRequestID;
  auto requestID = requestUpdate.requestID;

  // Check publishNamespaceHandles_ for PUBLISH_NAMESPACE (formerly ANNOUNCE)
  auto pubNsIt = publishNamespaceHandles_.find(existingRequestID);
  if (pubNsIt != publishNamespaceHandles_.end()) {
    if (closeSessionIfRequestIDInvalid(requestID, false, true)) {
      return;
    }
    retireRequestID(/*signalWriteLoop=*/true);
    if (shouldRejectNewPeerRequestDueToGoaway()) {
      XLOG(DBG1)
          << "Rejecting publishNamespace request update, GOAWAY/draining sess="
          << this;
      requestUpdateError(
          RequestError{
              requestID, RequestErrorCode::GOING_AWAY, "Session going away"},
          existingRequestID);
      return;
    }
    if (closeSessionIfRequestIDInvalid(
            existingRequestID, false, false, false)) {
      return;
    }
    handlePublishNamespaceRequestUpdate(requestUpdate, pubNsIt->second);
    return;
  }

  // Check subscribeNamespaceHandles_ for SUBSCRIBE_NAMESPACE (formerly
  // SUBSCRIBE_ANNOUNCES)
  auto subNsIt = subscribeNamespaceHandles_.find(existingRequestID);
  if (subNsIt != subscribeNamespaceHandles_.end()) {
    if (closeSessionIfRequestIDInvalid(requestID, false, true)) {
      return;
    }
    retireRequestID(/*signalWriteLoop=*/true);
    if (shouldRejectNewPeerRequestDueToGoaway()) {
      XLOG(DBG1)
          << "Rejecting subscribeNamespace request update, GOAWAY/draining sess="
          << this;
      requestUpdateError(
          RequestError{
              requestID, RequestErrorCode::GOING_AWAY, "Session going away"},
          existingRequestID);
      return;
    }
    if (closeSessionIfRequestIDInvalid(
            existingRequestID, false, false, false)) {
      return;
    }
    handleSubscribeNamespaceRequestUpdate(requestUpdate, subNsIt->second);
    return;
  }

  // Check subscribeTracksHandles_ for SUBSCRIBE_TRACKS
  auto subTracksIt = subscribeTracksHandles_.find(existingRequestID);
  if (subTracksIt != subscribeTracksHandles_.end()) {
    if (closeSessionIfRequestIDInvalid(requestID, false, true)) {
      return;
    }
    retireRequestID(/*signalWriteLoop=*/true);
    if (shouldRejectNewPeerRequestDueToGoaway()) {
      XLOG(DBG1)
          << "Rejecting subscribeTracks request update, GOAWAY/draining sess="
          << this;
      requestUpdateError(
          RequestError{
              requestID, RequestErrorCode::GOING_AWAY, "Session going away"},
          existingRequestID);
      return;
    }
    if (closeSessionIfRequestIDInvalid(
            existingRequestID, false, false, false)) {
      return;
    }
    handleSubscribeTracksRequestUpdate(requestUpdate, subTracksIt->second);
    return;
  }

  // Delegate to base class for all other cases
  MoQSession::onRequestUpdate(std::move(requestUpdate));
}

void MoQRelaySession::handlePublishNamespaceRequestUpdate(
    RequestUpdate requestUpdate,
    std::shared_ptr<Subscriber::PublishNamespaceHandle> pubNsHandle) {
  XLOG(DBG1) << __func__ << " requestID=" << requestUpdate.existingRequestID
             << " sess=" << this;

  auto existingRequestID = requestUpdate.existingRequestID;
  auto updateRequestID = requestUpdate.requestID;

  // Handle asynchronously with shared ownership to prevent use-after-free
  co_withExecutor(
      getExecutor(),
      co_withCancellation(
          cancellationSource_.getToken(),
          folly::coro::co_invoke(
              [this,
               token = cancellationSource_.getToken(),
               pubNsHandle = std::move(pubNsHandle),
               update = std::move(requestUpdate),
               existingRequestID,
               updateRequestID]() mutable -> folly::coro::Task<void> {
                co_await folly::coro::co_safe_point;
                // Call the handle's requestUpdate
                auto updateResult = co_await co_awaitTry(co_withCancellation(
                    token, pubNsHandle->requestUpdate(std::move(update))));
                // Once cancelled, the session can already be destroyed.
                if (token.isCancellationRequested()) {
                  co_return;
                }

                if (updateResult.hasException()) {
                  XLOG(ERR) << "Exception in requestUpdate ex="
                            << updateResult.exception().what();
                  requestUpdateError(
                      RequestError{
                          updateRequestID,
                          RequestErrorCode::INTERNAL_ERROR,
                          "Exception in requestUpdate"},
                      existingRequestID);
                } else if (updateResult->hasError()) {
                  auto updateErr = updateResult->error();
                  updateErr.requestID =
                      updateRequestID; // In case app got it wrong
                  requestUpdateError(updateErr, existingRequestID);
                } else {
                  RequestOk requestOk{
                      .requestID = updateRequestID,
                      .requestSpecificParams = {},
                      .trackProperties = {}};
                  requestUpdateOk(requestOk, existingRequestID);
                }
              })))
      .start();
}

folly::coro::Task<folly::Expected<RequestOk, RequestError>>
MoQRelaySession::sendRequestUpdateOnBidi(
    RequestUpdate reqUpdate,
    RequestID existingRequestID,
    std::shared_ptr<BidiStreamControl> control) {
  if (auto refusal = refuseNewLocalRequest(/*allowedWhileDraining=*/true)) {
    co_return folly::makeUnexpected(std::move(*refusal));
  }
  // Draft 18+ carries the update on the subscription's own bidi request stream.
  // Pre-18 there are no per-request bidi streams, so it rides the shared
  // control stream instead; the REQUEST_OK / REQUEST_ERROR reply comes back
  // there too (getRequestUpdateReplyContext falls back to the control stream
  // pre-18) and is correlated by the on-wire requestID.
  const bool onBidi = getDraftMajorVersion(negotiatedVersion_) >= 18;
  auto* writeHandle = control ? control->writeHandle() : nullptr;
  // onBidi needs a live request stream for the reply to come back on. A null
  // write handle (peer STOP_SENDING / local close) or a read loop that has
  // already exited (peer FIN/RST processed before this call) means no
  // REQUEST_OK / REQUEST_ERROR can ever arrive, so registering a pending below
  // would dangle forever. Fail fast instead. Race-free: nothing between here
  // and the co_await at the end suspends, so the read loop cannot exit in the
  // gap after this check passes.
  if (onBidi && (!writeHandle || control->readLoopExited())) {
    co_return folly::makeUnexpected(
        RequestError{
            failedLocalRequestID(),
            RequestErrorCode::INTERNAL_ERROR,
            "No request stream for REQUEST_UPDATE"});
  }

  reqUpdate.existingRequestID = existingRequestID;
  reqUpdate.requestID = getNextRequestID();

  const auto& writer = onBidi ? control->writer() : moqFrameWriter_;
  folly::IOBufQueue buf{folly::IOBufQueue::cacheChainLength()};
  auto writeRes = writer.writeRequestUpdate(buf, reqUpdate);
  if (!writeRes) {
    XLOG(ERR) << "writeRequestUpdate failed sess=" << this;
    co_return folly::makeUnexpected(
        RequestError{
            reqUpdate.requestID,
            RequestErrorCode::INTERNAL_ERROR,
            "writeRequestUpdate failed"});
  }

  MOQ_SUBSCRIBER_STATS(subscriberStatsCallback_, onRequestUpdate);

  // Register the pending state before writing so the REQUEST_OK / REQUEST_ERROR
  // response can never race ahead of the promise. onRequestOk /
  // handleSubscribeUpdateOkFromRequestOk (and setError for REQUEST_ERROR) route
  // the response back to this promise.
  auto contract = folly::coro::makePromiseContract<
      folly::Expected<RequestOk, RequestError>>();
  pendingRequests_.emplace(
      reqUpdate.requestID,
      PendingRequestState::makeRequestUpdate(std::move(contract.first)));

  if (onBidi) {
    // Draft 18+: REQUEST_OK / REQUEST_ERROR carry no requestID on the wire; the
    // response codec correlates them FIFO from this queue.
    control->responseIDQueue().push_back(reqUpdate.requestID);
    control->write(buf.move(), /*fin=*/false);
  } else {
    // Pre-draft-18: ride the shared control stream.
    controlWriteBuf_.append(buf.move());
    controlWriteEvent_.signal();
  }

  auto cancelGuard = cancelOnExit(reqUpdate.requestID);
  auto result = co_await std::move(contract.second);
  cancelGuard.dismiss();
  co_return result;
}

void MoQRelaySession::handleSubscribeNamespaceRequestUpdate(
    RequestUpdate requestUpdate,
    std::shared_ptr<Publisher::SubscribeNamespaceHandle>
        subscribeNamespaceHandle) {
  XLOG(DBG1) << __func__ << " requestID=" << requestUpdate.existingRequestID
             << " sess=" << this;

  auto existingRequestID = requestUpdate.existingRequestID;
  auto updateRequestID = requestUpdate.requestID;

  // Handle asynchronously with shared ownership to prevent use-after-free
  co_withExecutor(
      getExecutor(),
      co_withCancellation(
          cancellationSource_.getToken(),
          folly::coro::co_invoke(
              [this,
               token = cancellationSource_.getToken(),
               subscribeNamespaceHandle = std::move(subscribeNamespaceHandle),
               update = std::move(requestUpdate),
               existingRequestID,
               updateRequestID]() mutable -> folly::coro::Task<void> {
                co_await folly::coro::co_safe_point;
                // Call the handle's requestUpdate
                auto updateResult = co_await co_awaitTry(co_withCancellation(
                    token,
                    subscribeNamespaceHandle->requestUpdate(
                        std::move(update))));
                // Once cancelled, the session can already be destroyed.
                if (token.isCancellationRequested()) {
                  co_return;
                }

                if (updateResult.hasException()) {
                  XLOG(ERR) << "Exception in requestUpdate ex="
                            << updateResult.exception().what();
                  requestUpdateError(
                      RequestError{
                          updateRequestID,
                          RequestErrorCode::INTERNAL_ERROR,
                          "Exception in requestUpdate"},
                      existingRequestID);
                } else if (updateResult->hasError()) {
                  auto updateErr = updateResult->error();
                  updateErr.requestID =
                      updateRequestID; // In case app got it wrong
                  requestUpdateError(updateErr, existingRequestID);
                } else {
                  RequestOk requestOk{
                      .requestID = updateRequestID,
                      .requestSpecificParams = {},
                      .trackProperties = {}};
                  requestUpdateOk(requestOk, existingRequestID);
                }
              })))
      .start();
}

ReplyContext* MoQRelaySession::getRequestUpdateReplyContext(
    RequestID existingRequestID) {
  auto it = requestUpdateReplyContexts_.find(existingRequestID);
  if (it != requestUpdateReplyContexts_.end()) {
    return it->second.get();
  }
  return MoQSession::getRequestUpdateReplyContext(existingRequestID);
}

void MoQRelaySession::terminateExistingRequest(
    RequestID existingRequestID,
    const SubscribeUpdateError& requestError) {
  const bool isSubNs = subscribeNamespaceHandles_.contains(existingRequestID);
  const bool isPubNs = publishNamespaceHandles_.contains(existingRequestID);
  const bool isSubTracks = subscribeTracksHandles_.contains(existingRequestID);
  if (!isSubNs && !isPubNs && !isSubTracks) {
    // SUBSCRIBE / PUBLISH / FETCH: PUBLISH_DONE(UPDATE_FAILED) or stream reset.
    MoQSession::terminateExistingRequest(existingRequestID, requestError);
    return;
  }

  // SUBSCRIBE_NAMESPACE / PUBLISH_NAMESPACE / SUBSCRIBE_TRACKS. On draft <18
  // these ride the shared control stream with no bidi to close; the
  // REQUEST_ERROR already went out there, so there is nothing more to do (and
  // no subscription-style state to tear down).
  auto it = requestUpdateReplyContexts_.find(existingRequestID);
  if (it == requestUpdateReplyContexts_.end()) {
    return;
  }
  // Draft 18+: FIN the request's bidi to close it (REQUEST_ERROR was already
  // written by requestUpdateError), then tear it down via the same path a
  // peer-initiated close would take (which also erases the reply context).
  it->second->flushFinal();
  if (isSubNs) {
    onUnsubscribeNamespace(UnsubscribeNamespace{existingRequestID});
  } else if (isPubNs) {
    PublishNamespaceDone done;
    done.requestID = existingRequestID;
    onPublishNamespaceDone(done);
  } else {
    onSubscribeTracksStreamClosed(
        existingRequestID, ResetStreamErrorCode::CANCELLED);
  }
}

void MoQRelaySession::handleSubscribeTracksRequestUpdate(
    RequestUpdate requestUpdate,
    std::shared_ptr<Publisher::SubscribeTracksHandle> subscribeTracksHandle) {
  XLOG(DBG1) << __func__ << " requestID=" << requestUpdate.existingRequestID
             << " sess=" << this;

  auto existingRequestID = requestUpdate.existingRequestID;
  auto updateRequestID = requestUpdate.requestID;

  // Handle asynchronously with shared ownership to prevent use-after-free
  co_withExecutor(
      getExecutor(),
      co_withCancellation(
          cancellationSource_.getToken(),
          folly::coro::co_invoke(
              [this,
               token = cancellationSource_.getToken(),
               subscribeTracksHandle = std::move(subscribeTracksHandle),
               update = std::move(requestUpdate),
               existingRequestID,
               updateRequestID]() mutable -> folly::coro::Task<void> {
                co_await folly::coro::co_safe_point;
                // Call the handle's requestUpdate
                auto updateResult = co_await co_awaitTry(co_withCancellation(
                    token,
                    subscribeTracksHandle->requestUpdate(std::move(update))));
                // Once cancelled, the session can already be destroyed.
                if (token.isCancellationRequested()) {
                  co_return;
                }

                if (updateResult.hasException()) {
                  XLOG(ERR) << "Exception in requestUpdate ex="
                            << updateResult.exception().what();
                  requestUpdateError(
                      RequestError{
                          updateRequestID,
                          RequestErrorCode::INTERNAL_ERROR,
                          "Exception in requestUpdate"},
                      existingRequestID);
                } else if (updateResult->hasError()) {
                  auto updateErr = updateResult->error();
                  updateErr.requestID =
                      updateRequestID; // In case app got it wrong
                  requestUpdateError(updateErr, existingRequestID);
                } else {
                  RequestOk requestOk{
                      .requestID = updateRequestID,
                      .requestSpecificParams = {},
                      .trackProperties = {}};
                  requestUpdateOk(requestOk, existingRequestID);
                }
              })))
      .start();
}

// PublishNamespace publisher methods
folly::coro::Task<Subscriber::PublishNamespaceResult>
MoQRelaySession::publishNamespace(
    PublishNamespace pubNs,
    std::shared_ptr<PublishNamespaceCallback> publishNamespaceCallback) {
  XLOG(DBG1) << __func__ << " ns=" << pubNs.trackNamespace << " sess=" << this;

  auto publishNamespaceStartTime = std::chrono::steady_clock::now();
  SCOPE_EXIT {
    auto duration =
        (std::chrono::steady_clock::now() - publishNamespaceStartTime);
    auto durationMsec =
        std::chrono::duration_cast<std::chrono::milliseconds>(duration);
    MOQ_PUBLISHER_STATS(
        publisherStatsCallback_,
        recordPublishNamespaceLatency,
        durationMsec.count());
  };
  if (auto refusal = refuseNewLocalRequest()) {
    co_return folly::makeUnexpected(std::move(*refusal));
  }
  aliasifyAuthTokens(pubNs.params);
  pubNs.requestID = getNextRequestID();

  auto sendResult = sendRequest(
      [&](const MoQFrameWriter& writer, folly::IOBufQueue& buf) {
        return writer.writePublishNamespace(buf, pubNs);
      },
      FrameType::REQUEST_OK,
      /*postTerminal=*/{FrameType::REQUEST_OK, FrameType::REQUEST_ERROR},
      pubNs.requestID,
      /*minBidiDraftVersion=*/18,
      /*senderCallback=*/nullptr,
      [this](RequestID id, std::optional<ResetStreamErrorCode> error) {
        endPublishNamespace(id, error);
      });
  if (sendResult.hasError()) {
    co_return folly::makeUnexpected(PublishNamespaceError(
        {pubNs.requestID,
         PublishNamespaceErrorCode::INTERNAL_ERROR,
         std::move(sendResult.error().reasonPhrase)}));
  }
  auto control = sendResult.value();
  auto replyCtx = makeReplyContext(control);
  auto contract = folly::coro::makePromiseContract<
      folly::Expected<PublishNamespaceOk, PublishNamespaceError>>();
  auto pending = MoQRelayPendingRequestState::makePublishNamespace(
      PendingPublishNamespace{
          std::move(contract.first), std::move(publishNamespaceCallback)});
  pending->setBidiControl(std::move(control));
  pendingRequests_.emplace(pubNs.requestID, std::move(pending));
  auto cancelGuard = cancelOnExit(pubNs.requestID);
  auto publishNamespaceResult = co_await std::move(contract.second);
  cancelGuard.dismiss();
  if (publishNamespaceResult.hasError()) {
    MOQ_PUBLISHER_STATS(
        publisherStatsCallback_,
        onPublishNamespaceError,
        publishNamespaceResult.error().errorCode);
    co_return folly::makeUnexpected(publishNamespaceResult.error());
  } else {
    MOQ_PUBLISHER_STATS(publisherStatsCallback_, onPublishNamespaceSuccess);
    co_return std::make_shared<PublisherPublishNamespaceHandle>(
        std::static_pointer_cast<MoQRelaySession>(shared_from_this()),
        std::move(publishNamespaceResult.value()),
        std::move(replyCtx));
  }
}

void MoQRelaySession::onRequestOk(RequestOk requestOk, FrameType frameType) {
  XLOG(DBG1) << __func__ << " id=" << requestOk.requestID << " sess=" << this;

  auto reqID = requestOk.requestID;
  auto reqIt = pendingRequests_.find(reqID);
  bool shouldErasePendingRequest = true;

  if (reqIt == pendingRequests_.end()) {
    if (isLocallyIssuedRequestID(reqID)) {
      XLOG(DBG1) << "REQUEST_OK for cancelled reqID=" << reqID
                 << " sess=" << this;
      return;
    }
    XLOG(ERR) << "No matching publishNamespace reqID=" << reqID
              << " sess=" << this;
    close(SessionCloseErrorCode::PROTOCOL_VIOLATION);
    return;
  }
  frameType = reqIt->second->getOkFrameType();
  if (!validateRequestOkTrackProperties(requestOk, frameType)) {
    // Session was closed; do not erase pending state - close() will tear down.
    return;
  }
  if (!validateRequestOkParams(requestOk, frameType)) {
    // Session was closed; do not erase pending state - close() will tear down.
    return;
  }
  switch (frameType) {
    case moxygen::FrameType::TRACK_STATUS_OK: {
      // Use base class helper
      handleTrackStatusOkFromRequestOk(requestOk);
      shouldErasePendingRequest = false;
      break;
    }
    case moxygen::FrameType::PUBLISH_OK: {
      handlePublishOkFromRequestOk(requestOk);
      shouldErasePendingRequest = false;
      break;
    }
    case moxygen::FrameType::SUBSCRIBE_NAMESPACE_OK:
    case moxygen::FrameType::REQUEST_OK: {
      // PUBLISH_NAMESPACE_OK is an alias for REQUEST_OK (both = 0x7)
      switch (reqIt->second->getType()) {
        case PendingRequestState::Type::PUBLISH_NAMESPACE:
          shouldErasePendingRequest =
              handlePublishNamespaceOkFromRequestOk(requestOk, reqIt);
          break;
        case PendingRequestState::Type::SUBSCRIBE_NAMESPACE:
          shouldErasePendingRequest =
              handleSubscribeNamespaceOkFromRequestOk(requestOk, reqIt);
          break;
        case PendingRequestState::Type::SUBSCRIBE_TRACKS:
          shouldErasePendingRequest =
              handleSubscribeTracksOkFromRequestOk(requestOk, reqIt);
          break;
        case PendingRequestState::Type::REQUEST_UPDATE:
          // Use base class helper
          handleSubscribeUpdateOkFromRequestOk(requestOk, reqIt);
          shouldErasePendingRequest = false;
          break;
        default:
          XLOG(ERR) << "Unexpected REQUEST_OK for type "
                    << folly::to_underlying(reqIt->second->getType())
                    << ", sess=" << this;
          close(SessionCloseErrorCode::PROTOCOL_VIOLATION);
          break;
      }
      break;
    }
    default:
      break;
  }
  if (shouldErasePendingRequest) {
    pendingRequests_.erase(reqIt);
  }
}

void MoQRelaySession::onPublishNamespaceCancel(
    PublishNamespaceCancel publishNamespaceCancel) {
  XCHECK(publishNamespaceCancel.requestID.has_value());
  endPublishNamespace(
      *publishNamespaceCancel.requestID, ResetStreamErrorCode::CANCELLED);
}

void MoQRelaySession::endPublishNamespace(
    RequestID requestID,
    std::optional<ResetStreamErrorCode> error) {
  MOQ_PUBLISHER_STATS(publisherStatsCallback_, onPublishNamespaceCancel);
  XLOG(DBG1) << __func__ << " requestID=" << requestID << " sess=" << this;

  auto it = publishNamespaceCallbacks_.find(requestID);
  if (it == publishNamespaceCallbacks_.end()) {
    XLOG(ERR) << "Invalid publishNamespace cancel requestID=" << requestID;
    return;
  }
  auto cb = std::move(it->second);
  publishNamespaceCallbacks_.erase(it);
  if (cb) {
    cb->publishNamespaceCancel(error);
  }
}

// A PUBLISH_NAMESPACE cancelled before its OK is not counted or logged as a
// PUBLISH_NAMESPACE_DONE. On draft 18 the base resets its stream.
void MoQRelaySession::cancelLocalRequest(RequestID requestID) {
  auto it = pendingRequests_.find(requestID);
  if (it == pendingRequests_.end() ||
      it->second->getType() != PendingRequestState::Type::PUBLISH_NAMESPACE ||
      it->second->bidiControl()) {
    MoQSession::cancelLocalRequest(requestID);
    return;
  }
  pendingRequests_.erase(it);
  PublishNamespaceDone pubNsDone;
  pubNsDone.requestID = requestID;
  if (moqFrameWriter_.writePublishNamespaceDone(controlWriteBuf_, pubNsDone)) {
    controlWriteEvent_.signal();
  }
}

void MoQRelaySession::publishNamespaceDone(
    const PublishNamespaceDone& pubNsDone,
    std::shared_ptr<ReplyContext> replyCtx) {
  MOQ_PUBLISHER_STATS(publisherStatsCallback_, onPublishNamespaceDone);

  // Lambda helper to fail a pending publishNamespace and erase it
  auto failPendingPublishNamespace = [this](auto pendingIt, RequestID reqId) {
    if (auto* publishNamespacePtr =
            MoQRelayPendingRequestState::tryGetPublishNamespace(
                pendingIt->second.get())) {
      publishNamespacePtr->promise.setValue(
          folly::makeUnexpected(PublishNamespaceError(
              {reqId,
               PublishNamespaceErrorCode::INTERNAL_ERROR,
               "PublishNamespaceDone before PublishNamespaceOK"})));
    }
    pendingRequests_.erase(pendingIt);
  };

  bool found = false;
  XCHECK(pubNsDone.requestID.has_value());
  XLOG(DBG1) << __func__ << " requestID=" << *pubNsDone.requestID
             << " sess=" << this;
  RequestID reqId = *pubNsDone.requestID;

  // Find and remove publishNamespace
  {
    auto it = publishNamespaceCallbacks_.find(reqId);
    if (it != publishNamespaceCallbacks_.end()) {
      publishNamespaceCallbacks_.erase(it);
      found = true;
    } else {
      // Check pending requests by RequestID
      auto pendingIt = pendingRequests_.find(reqId);
      if (pendingIt != pendingRequests_.end()) {
        failPendingPublishNamespace(pendingIt, reqId);
        found = true;
      }
    }
  }

  if (!found) {
    XLOG(ERR) << "PublishNamespaceDone for unknown publishNamespace, sess="
              << this;
    return;
  }
  if (getDraftMajorVersion(negotiatedVersion_) < 18) {
    auto res = replyCtx->writer().writePublishNamespaceDone(
        replyCtx->writeBuf(), pubNsDone);
    if (!res) {
      XLOG(ERR) << "writePublishNamespaceDone failed sess=" << this;
      return;
    }
    replyCtx->flushFinal();
  } else {
    // Draft 18+ has no PUBLISH_NAMESPACE_DONE; withdrawing cancels the stream.
    replyCtx->cancel(pubNsDone.errorCode);
  }
}

// PublishNamespace subscriber methods
void MoQRelaySession::onPublishNamespace(PublishNamespace pubNs) {
  onPublishNamespaceImpl(std::move(pubNs), controlStreamReplyContext());
}

void MoQRelaySession::onPublishNamespaceImpl(
    PublishNamespace pubNs,
    std::shared_ptr<ReplyContext> replyContext) {
  XLOG(DBG1) << __func__ << " ns=" << pubNs.trackNamespace << " sess=" << this;

  if (closeSessionIfRequestIDInvalid(pubNs.requestID, false, true)) {
    return;
  }
  if (shouldRejectNewPeerRequestDueToGoaway()) {
    XLOG(DBG1) << "Rejecting publishNamespace request, GOAWAY/draining sess="
               << this;
    publishNamespaceError(
        PublishNamespaceError{
            pubNs.requestID,
            PublishNamespaceErrorCode::GOING_AWAY,
            "Session going away"},
        *replyContext);
    return;
  }

  if (!subscribeHandler_) {
    XLOG(DBG1) << __func__ << "No subscriber callback set";
    publishNamespaceError(
        PublishNamespaceError{
            pubNs.requestID,
            PublishNamespaceErrorCode::NOT_SUPPORTED,
            "Not a subscriber"},
        *replyContext);
    return;
  }
  auto requestID = pubNs.requestID;
  spawnInboundHandler(
      requestID,
      handlePublishNamespace(std::move(pubNs), std::move(replyContext)));
}

folly::coro::Task<void> MoQRelaySession::handlePublishNamespace(
    PublishNamespace publishNamespace,
    std::shared_ptr<ReplyContext> replyContext) {
  co_await folly::coro::co_safe_point;
  folly::RequestContextScopeGuard guard;
  setRequestSession();
  // The application can clear the handler while this request is queued.
  if (!subscribeHandler_) {
    publishNamespaceError(
        PublishNamespaceError{
            publishNamespace.requestID,
            PublishNamespaceErrorCode::NOT_SUPPORTED,
            "Not a subscriber"},
        *replyContext);
    co_return;
  }
  auto pubNsCb = std::make_shared<SubscriberPublishNamespaceCallback>(
      std::static_pointer_cast<MoQRelaySession>(shared_from_this()),
      publishNamespace.requestID,
      replyContext);
  auto token = co_await folly::coro::co_current_cancellation_token;
  auto publishNamespaceResult =
      co_await co_awaitTry(subscribeHandler_->publishNamespace(
          publishNamespace, std::move(pubNsCb)));
  if (token.isCancellationRequested()) {
    // The publisher withdrew before this handle was installed.
    if (publishNamespaceResult.hasValue() &&
        publishNamespaceResult->hasValue()) {
      publishNamespaceResult->value()->publishNamespaceDone();
    }
    co_return;
  }
  if (publishNamespaceResult.hasException()) {
    XLOG(ERR) << "Exception in Subscriber callback ex="
              << publishNamespaceResult.exception().what().toStdString();
    publishNamespaceError(
        PublishNamespaceError{
            publishNamespace.requestID,
            PublishNamespaceErrorCode::INTERNAL_ERROR,
            publishNamespaceResult.exception().what().toStdString()},
        *replyContext);
    co_return;
  }
  if (publishNamespaceResult->hasError()) {
    XLOG(DBG1) << "Application publishNamespace error err="
               << publishNamespaceResult->error().reasonPhrase;
    auto pubNsErr = std::move(publishNamespaceResult->error());
    pubNsErr.requestID = publishNamespace.requestID; // In case app got it wrong
    // trackNamespace removed from unified RequestError
    publishNamespaceError(pubNsErr, *replyContext);
  } else {
    auto handle = std::move(publishNamespaceResult->value());
    auto publishNamespaceOkMsg = handle->publishNamespaceOk();
    publishNamespaceOk(publishNamespaceOkMsg, *replyContext);
    publishNamespaceHandles_[publishNamespace.requestID] = std::move(handle);
    if (getDraftMajorVersion(negotiatedVersion_) >= 18) {
      // Retain the bidi reply context so a failed REQUEST_UPDATE can close it.
      requestUpdateReplyContexts_[publishNamespace.requestID] = replyContext;
    }
  }
}

void MoQRelaySession::publishNamespaceOk(
    const PublishNamespaceOk& pubNsOk,
    ReplyContext& replyContext) {
  XLOG(DBG1) << __func__ << " reqID=" << pubNsOk.requestID << " sess=" << this;

  MOQ_SUBSCRIBER_STATS(subscriberStatsCallback_, onPublishNamespaceSuccess);
  auto res = replyContext.writer().writePublishNamespaceOk(
      replyContext.writeBuf(), pubNsOk);
  if (!res) {
    XLOG(ERR) << "writePublishNamespaceOk failed sess=" << this;
    return;
  }
  replyContext.flush();
}

void MoQRelaySession::publishNamespaceCancel(
    const PublishNamespaceCancel& pubNsCancel,
    std::shared_ptr<ReplyContext> replyContext,
    std::optional<ResetStreamErrorCode> error) {
  MOQ_SUBSCRIBER_STATS(subscriberStatsCallback_, onPublishNamespaceCancel);
  if (useUniControlStreams(negotiatedVersion_)) {
    // Draft 18 removed PUBLISH_NAMESPACE_CANCEL; ending the request stream
    // takes its place.
    if (replyContext) {
      if (error) {
        replyContext->cancel(*error);
      } else {
        replyContext->flushFinal();
      }
    }
  } else {
    auto res = moqFrameWriter_.writePublishNamespaceCancel(
        controlWriteBuf_, pubNsCancel);
    if (!res) {
      XLOG(ERR) << "writePublishNamespaceCancel failed sess=" << this;
    }
    controlWriteEvent_.signal();
  }

  if (pubNsCancel.requestID.has_value()) {
    publishNamespaceHandles_.erase(*pubNsCancel.requestID);
    requestUpdateReplyContexts_.erase(*pubNsCancel.requestID);
  }
  retireRequestID(/*signalWriteLoop=*/false);
}

void MoQRelaySession::onPublishNamespaceDone(PublishNamespaceDone pubNsDone) {
  MOQ_SUBSCRIBER_STATS(subscriberStatsCallback_, onPublishNamespaceDone);

  // Set up request context so publishNamespaceDone() can identify this
  // session. This is needed because MoQRelay::publishNamespaceDone() uses
  // getRequestSession() to verify ownership.
  folly::RequestContextScopeGuard guard;
  setRequestSession();

  std::shared_ptr<Subscriber::PublishNamespaceHandle> handle;

  XCHECK(pubNsDone.requestID.has_value());
  XLOG(DBG1) << __func__ << " requestID=" << *pubNsDone.requestID
             << " sess=" << this;
  RequestID reqId = *pubNsDone.requestID;

  auto it = publishNamespaceHandles_.find(reqId);
  if (it == publishNamespaceHandles_.end()) {
    // The publisher withdrew while the handler was still answering.
    if (cancelInboundRequest(reqId)) {
      retireRequestID(/*signalWriteLoop=*/true);
      return;
    }
    XLOG(ERR) << "PublishNamespaceDone for unknown requestID=" << reqId;
    return;
  }
  handle = std::move(it->second);
  publishNamespaceHandles_.erase(it);
  requestUpdateReplyContexts_.erase(reqId);

  // Common action
  handle->publishNamespaceDone(pubNsDone.errorCode);
  retireRequestID(/*signalWriteLoop=*/true);
}

// This is an adapter class that forwards messages to the MoQSession.
class SubNsStreamCallback : public MoQControlCodec::ControlCallback {
 public:
  explicit SubNsStreamCallback(
      MoQSession* session,
      std::shared_ptr<Publisher::NamespacePublishHandle> namespacePublishHandle)
      : session_(session), namespacePublishHandle_(namespacePublishHandle) {}

  // The read loop that holds this callback runs until the peer closes its half.
  void releaseHandleOnCancel(const folly::CancellationToken& readCancelToken) {
    releaseHandle_.emplace(
        readCancelToken, [this] { namespacePublishHandle_.reset(); });
  }

  void onConnectionError(ErrorCode error) override {
    session_->close(SessionCloseErrorCode::PROTOCOL_VIOLATION);
  }

  void onNamespace(Namespace ns) override {
    if (namespacePublishHandle_) {
      namespacePublishHandle_->namespaceMsg(ns);
    }
  }

  void onNamespaceDone(NamespaceDone namespaceDone) override {
    if (namespacePublishHandle_) {
      namespacePublishHandle_->namespaceDoneMsg(
          namespaceDone.trackNamespaceSuffix);
    }
  }

  void onRequestOk(RequestOk ok, FrameType frameType) override {
    session_->onRequestOk(ok, FrameType::SUBSCRIBE_NAMESPACE_OK);
  }

  void onRequestError(RequestError error, FrameType frameType) override {
    session_->onRequestError(error, FrameType::SUBSCRIBE_NAMESPACE_ERROR);
  }

 private:
  MoQSession* session_;
  std::shared_ptr<Publisher::NamespacePublishHandle> namespacePublishHandle_;
  // Declared last so the callback unregisters before the handle is destroyed.
  std::optional<folly::CancellationCallback> releaseHandle_;
};

class SubTracksStreamCallback : public MoQControlCodec::ControlCallback {
 public:
  SubTracksStreamCallback(
      MoQSession* session,
      std::shared_ptr<Publisher::TracksPublishHandle> tracksPublishHandle)
      : session_(session),
        tracksPublishHandle_(std::move(tracksPublishHandle)) {}

  void releaseHandleOnCancel(const folly::CancellationToken& readCancelToken) {
    releaseHandle_.emplace(
        readCancelToken, [this] { tracksPublishHandle_.reset(); });
  }

  void onConnectionError(ErrorCode error) override {
    session_->close(SessionCloseErrorCode::PROTOCOL_VIOLATION);
  }

  void onPublishBlocked(PublishBlocked publishBlocked) override {
    if (tracksPublishHandle_) {
      tracksPublishHandle_->publishBlocked(
          publishBlocked.trackNamespaceSuffix, publishBlocked.trackName);
    }
  }

  void onRequestOk(RequestOk ok, FrameType /*frameType*/) override {
    session_->onRequestOk(std::move(ok), FrameType::REQUEST_OK);
  }

  void onRequestError(RequestError error, FrameType /*frameType*/) override {
    session_->onRequestError(std::move(error), FrameType::REQUEST_ERROR);
  }

 private:
  MoQSession* session_;
  std::shared_ptr<Publisher::TracksPublishHandle> tracksPublishHandle_;
  std::optional<folly::CancellationCallback> releaseHandle_;
};

// SubscribeNamespace subscriber methods
folly::coro::Task<Publisher::SubscribeNamespaceResult>
MoQRelaySession::subscribeNamespace(
    SubscribeNamespace sa,
    std::shared_ptr<NamespacePublishHandle> namespacePublishHandle) {
  XLOG(DBG1) << __func__ << " prefix=" << sa.trackNamespacePrefix
             << " sess=" << this;
  if (auto refusal = refuseNewLocalRequest()) {
    co_return folly::makeUnexpected(std::move(*refusal));
  }
  aliasifyAuthTokens(sa.params);
  sa.requestID = getNextRequestID();
  // The publisher can end the request as soon as its OK is out, before this
  // coroutine resumes.
  if (namespacePublishHandle) {
    consumerEnds_[sa.requestID] =
        [handle = namespacePublishHandle](
            std::optional<ResetStreamErrorCode> error) {
          handle->subscribeNamespaceDone(error);
        };
  }
  auto consumerGuard = folly::makeGuard(
      [this, requestID = sa.requestID] { consumerEnds_.erase(requestID); });
  auto streamCallback =
      std::make_unique<SubNsStreamCallback>(this, namespacePublishHandle);
  // The read loop that owns it only starts once this coroutine suspends.
  auto* streamCallbackPtr = streamCallback.get();

  auto sendResult = sendRequest(
      [&](const MoQFrameWriter& writer, folly::IOBufQueue& buf) {
        return writer.writeSubscribeNamespace(buf, sa);
      },
      FrameType::REQUEST_OK,
      /*postTerminal=*/
      {FrameType::NAMESPACE,
       FrameType::NAMESPACE_DONE,
       FrameType::REQUEST_OK,
       FrameType::REQUEST_ERROR},
      sa.requestID,
      /*minBidiDraftVersion=*/16,
      std::move(streamCallback),
      [this](RequestID id, std::optional<ResetStreamErrorCode> error) {
        endConsumer(id, error);
      });
  if (sendResult.hasError()) {
    co_return folly::makeUnexpected(SubscribeNamespaceError(
        {RequestID(0),
         SubscribeNamespaceErrorCode::INTERNAL_ERROR,
         std::move(sendResult.error().reasonPhrase)}));
  }
  if (const auto& control = sendResult.value()) {
    streamCallbackPtr->releaseHandleOnCancel(control->getReadCancelToken());
  }

  auto contract = folly::coro::makePromiseContract<
      folly::Expected<SubscribeNamespaceOk, SubscribeNamespaceError>>();
  auto pending = MoQRelayPendingRequestState::makeSubscribeNamespace(
      std::move(contract.first));
  pending->setBidiControl(sendResult.value());
  pendingRequests_.emplace(sa.requestID, std::move(pending));

  auto cancelGuard = cancelOnExit(sa.requestID);
  auto subNsResult = co_await std::move(contract.second);
  cancelGuard.dismiss();
  if (subNsResult.hasError()) {
    MOQ_SUBSCRIBER_STATS(
        subscriberStatsCallback_,
        onSubscribeNamespaceError,
        subNsResult.error().errorCode);
    co_return folly::makeUnexpected(subNsResult.error());
  } else {
    MOQ_SUBSCRIBER_STATS(subscriberStatsCallback_, onSubscribeNamespaceSuccess);
    consumerGuard.dismiss();
    co_return std::make_shared<SubscribeNamespaceHandle>(
        std::static_pointer_cast<MoQRelaySession>(shared_from_this()),
        std::move(subNsResult.value()),
        std::move(sendResult.value()));
  }
}

void MoQRelaySession::endConsumer(
    RequestID requestID,
    std::optional<ResetStreamErrorCode> error) {
  auto it = consumerEnds_.find(requestID);
  if (it == consumerEnds_.end()) {
    return;
  }
  auto consumerEnd = std::move(it->second);
  consumerEnds_.erase(it);
  // Before the OK, the pending request fails instead.
  if (pendingRequests_.contains(requestID)) {
    return;
  }
  folly::RequestContextScopeGuard guard;
  setRequestSession();
  consumerEnd(error);
}

// SubscribeNamespace publisher methods
void MoQRelaySession::onSubscribeNamespaceImpl(
    const SubscribeNamespace& sa,
    std::shared_ptr<ReplyContext> replyContext) {
  XLOG(DBG1) << __func__ << " prefix=" << sa.trackNamespacePrefix
             << " sess=" << this;
  auto subNsReply = std::make_shared<SubNSReply>(std::move(replyContext));
  if (closeSessionIfRequestIDInvalid(sa.requestID, false, true)) {
    return;
  }
  if (shouldRejectNewPeerRequestDueToGoaway()) {
    XLOG(DBG1) << "Rejecting subscribeNamespace request, GOAWAY/draining sess="
               << this;
    subscribeNamespaceError(
        SubscribeNamespaceError{
            sa.requestID,
            SubscribeNamespaceErrorCode::GOING_AWAY,
            "Session going away"},
        std::move(subNsReply));
    return;
  }
  if (!publishHandler_) {
    XLOG(DBG1) << __func__ << "No publisher callback set";
    subscribeNamespaceError(
        SubscribeNamespaceError{
            sa.requestID,
            SubscribeNamespaceErrorCode::NOT_SUPPORTED,
            "Not a publisher"},
        std::move(subNsReply));
    return;
  }
  spawnInboundHandler(sa.requestID, handleSubscribeNamespace(sa, subNsReply));
}

class MoQNamespacePublishHandle : public Publisher::NamespacePublishHandle {
 public:
  MoQNamespacePublishHandle(
      std::shared_ptr<SubNSReply> subNsReply,
      MessageParameterExtensions extensions)
      : subNsReply_(std::move(subNsReply)),
        extensions_(std::move(extensions)) {}

  // Drops params not negotiated on this session for NAMESPACE, so one
  // NAMESPACE can go to sessions with different extensions.
  void namespaceMsg(const Namespace& ns) override {
    Namespace negotiated;
    negotiated.trackNamespaceSuffix = ns.trackNamespaceSuffix;
    for (const auto& param : ns.params) {
      auto it = extensions_.find(param.key);
      if (it != extensions_.end() &&
          it->second.explicitlyAllows(FrameType::NAMESPACE)) {
        negotiated.params.insertParam(param);
      }
    }
    auto writeResult = subNsReply_->namespaceMsg(negotiated);
    if (!writeResult) {
      XLOG(ERR) << "writeNamespace failed";
      return;
    }
  }

  void namespaceMsg(const TrackNamespace& trackNamespaceSuffix) override {
    Namespace ns;
    ns.trackNamespaceSuffix = trackNamespaceSuffix;
    namespaceMsg(ns);
  }

  void namespaceDoneMsg(const TrackNamespace& trackNamespaceSuffix) override {
    NamespaceDone namespaceDone;
    namespaceDone.trackNamespaceSuffix = trackNamespaceSuffix;
    auto writeResult = subNsReply_->namespaceDoneMsg(namespaceDone);
    if (!writeResult) {
      XLOG(ERR) << "writeNamespaceDone failed";
      return;
    }
  }

  void subscribeNamespaceDone(
      std::optional<ResetStreamErrorCode> error = std::nullopt) override {
    subNsReply_->end(error);
  }

 private:
  std::shared_ptr<SubNSReply> subNsReply_;
  // A copy, because the handle can outlive the session.
  MessageParameterExtensions extensions_;
};

folly::coro::Task<void> MoQRelaySession::handleSubscribeNamespace(
    SubscribeNamespace subNs,
    std::shared_ptr<SubNSReply> subNsReply) {
  co_await folly::coro::co_safe_point;
  folly::RequestContextScopeGuard guard;
  setRequestSession();
  // The application can clear the handler while this request is queued.
  if (!publishHandler_) {
    subscribeNamespaceError(
        SubscribeNamespaceError{
            subNs.requestID,
            SubscribeNamespaceErrorCode::NOT_SUPPORTED,
            "Not a publisher"},
        std::move(subNsReply));
    co_return;
  }
  auto publishHandle = std::make_shared<MoQNamespacePublishHandle>(
      subNsReply, getMessageParameterExtensions());
  auto token = co_await folly::coro::co_current_cancellation_token;
  auto subNsResult = co_await co_awaitTry(
      publishHandler_->subscribeNamespace(subNs, publishHandle));
  if (token.isCancellationRequested()) {
    // The subscriber left before this handle was installed.
    if (subNsResult.hasValue() && subNsResult->hasValue()) {
      subNsResult->value()->unsubscribeNamespace();
    }
    co_return;
  }
  if (subNsResult.hasException()) {
    XLOG(ERR) << "Exception in Publisher callback ex="
              << subNsResult.exception().what().toStdString();
    subscribeNamespaceError(
        SubscribeNamespaceError{
            subNs.requestID,
            SubscribeNamespaceErrorCode::INTERNAL_ERROR,
            subNsResult.exception().what().toStdString()},
        std::move(subNsReply));
    co_return;
  }
  if (subNsResult->hasError()) {
    XLOG(DBG1) << "Application subNs error err="
               << subNsResult->error().reasonPhrase;
    auto subNsErr = std::move(subNsResult->error());
    subNsErr.requestID = subNs.requestID; // In case app got it wrong
    // trackNamespacePrefix removed from unified RequestError
    subscribeNamespaceError(subNsErr, std::move(subNsReply));
  } else {
    auto handle = std::move(subNsResult->value());
    auto subNsOk = handle->subscribeNamespaceOk();
    if (subNsReply->responderEnd().ended()) {
      // The publisher ended the request while answering it; the end follows
      // the OK.
      subscribeNamespaceOk(subNsOk, std::move(subNsReply));
      retireRequestID(/*signalWriteLoop=*/true);
      co_return;
    }
    clearOnResponderEnd(subNsReply->responderEnd(), subNs.requestID);
    std::shared_ptr<ReplyContext> replyContext;
    if (getDraftMajorVersion(negotiatedVersion_) >= 18) {
      // Retain the bidi reply context so a failed REQUEST_UPDATE can close it.
      replyContext = subNsReply->replyContext();
    }
    subscribeNamespaceOk(subNsOk, std::move(subNsReply));

    // Store by RequestID (primary key)
    subscribeNamespaceHandles_[subNs.requestID] = std::move(handle);
    if (replyContext) {
      requestUpdateReplyContexts_[subNs.requestID] = std::move(replyContext);
    }
  }
}

void MoQRelaySession::clearOnResponderEnd(
    ResponderEnd& responderEnd,
    RequestID requestID) {
  responderEnd.setOnEnd([this, weakSession = weak_from_this(), requestID] {
    auto session = weakSession.lock();
    if (!session ||
        (subscribeNamespaceHandles_.erase(requestID) == 0 &&
         subscribeTracksHandles_.erase(requestID) == 0)) {
      return;
    }
    requestUpdateReplyContexts_.erase(requestID);
    retireRequestID(/*signalWriteLoop=*/true);
  });
}

void MoQRelaySession::subscribeNamespaceOk(
    const SubscribeNamespaceOk& saOk,
    std::shared_ptr<SubNSReply>&& subNsReply) {
  XLOG(DBG1) << __func__ << " id=" << saOk.requestID << " sess=" << this;
  MOQ_PUBLISHER_STATS(publisherStatsCallback_, onSubscribeNamespaceSuccess);
  auto res = subNsReply->ok(saOk);
  if (!res) {
    XLOG(ERR) << "writeSubscribeNamespaceOk failed sess=" << this;
    return;
  }
}

void MoQRelaySession::subscribeNamespaceError(
    const SubscribeNamespaceError& subNsError,
    std::shared_ptr<SubNSReply>&& subNsReply) {
  XLOG(DBG1) << __func__ << " reqID=" << subNsError.requestID.value
             << " sess=" << this;
  MOQ_PUBLISHER_STATS(
      publisherStatsCallback_, onSubscribeNamespaceError, subNsError.errorCode);
  auto res = subNsReply->error(subNsError);
  if (!res) {
    XLOG(ERR) << "writeSubscribeNamespaceError failed sess=" << this;
  }
}

void MoQRelaySession::onUnsubscribeNamespace(UnsubscribeNamespace unsub) {
  MOQ_PUBLISHER_STATS(publisherStatsCallback_, onUnsubscribeNamespace);
  if (!publishHandler_) {
    XLOG(DBG1) << __func__ << "No publisher callback set";
    return;
  }

  std::shared_ptr<Publisher::SubscribeNamespaceHandle> handle;
  if (!unsub.requestID.has_value()) {
    XLOG(ERR) << __func__ << " missing requestID sess=" << this;
    return;
  }
  RequestID requestID = unsub.requestID.value();
  XLOG(DBG1) << __func__ << " requestID=" << requestID << " sess=" << this;

  auto saIt = subscribeNamespaceHandles_.find(requestID);
  if (saIt == subscribeNamespaceHandles_.end()) {
    // The subscriber left while the handler was still answering.
    if (cancelInboundRequest(requestID)) {
      retireRequestID(/*signalWriteLoop=*/true);
      return;
    }
    XLOG(ERR) << "Invalid unsub publishNamespace requestID=" << requestID;
    return;
  }
  handle = saIt->second;

  // Process unsubscribe
  folly::RequestContextScopeGuard guard;
  setRequestSession();
  handle->unsubscribeNamespace(unsub.errorCode);
  subscribeNamespaceHandles_.erase(requestID);
  requestUpdateReplyContexts_.erase(requestID);

  retireRequestID(/*signalWriteLoop=*/true);
}

namespace {
// The NamespacePublishHandle for the draft 16-17 SUBSCRIBE_TRACKS fallback.
// The PUBLISH-only subscription does not receive NAMESPACE messages, so only
// the publisher's end is passed to the TracksPublishHandle.
class TracksBackedNamespacePublishHandle
    : public Publisher::NamespacePublishHandle {
 public:
  explicit TracksBackedNamespacePublishHandle(
      std::shared_ptr<Publisher::TracksPublishHandle> inner)
      : inner_(std::move(inner)) {}

  void namespaceMsg(const TrackNamespace&) override {}
  void namespaceDoneMsg(const TrackNamespace&) override {}

  void subscribeNamespaceDone(
      std::optional<ResetStreamErrorCode> error = std::nullopt) override {
    if (inner_) {
      inner_->subscribeTracksDone(error);
    }
  }

 private:
  std::shared_ptr<Publisher::TracksPublishHandle> inner_;
};

// Adapts a SUBSCRIBE_NAMESPACE handle to the SUBSCRIBE_TRACKS handle
// interface for the draft 16-17 fallback, so callers see a uniform return
// type.
class NamespaceBackedSubscribeTracksHandle
    : public Publisher::SubscribeTracksHandle {
 public:
  explicit NamespaceBackedSubscribeTracksHandle(
      std::shared_ptr<Publisher::SubscribeNamespaceHandle> inner)
      : Publisher::SubscribeTracksHandle(inner->subscribeNamespaceOk()),
        inner_(std::move(inner)) {}

  void unsubscribeTracks(
      ResetStreamErrorCode code = ResetStreamErrorCode::CANCELLED) override {
    inner_->unsubscribeNamespace(code);
  }

  folly::coro::Task<RequestUpdateResult> requestUpdate(
      RequestUpdate reqUpdate) override {
    co_return folly::makeUnexpected(
        RequestError{
            reqUpdate.requestID,
            RequestErrorCode::NOT_SUPPORTED,
            "REQUEST_UPDATE not supported"});
  }

 private:
  std::shared_ptr<Publisher::SubscribeNamespaceHandle> inner_;
};
} // namespace

// Draft 18+: SUBSCRIBE_TRACKS subscriber methods
folly::coro::Task<Publisher::SubscribeTracksResult>
MoQRelaySession::subscribeTracks(
    SubscribeTracks subTracks,
    std::shared_ptr<TracksPublishHandle> tracksPublishHandle) {
  XLOG(DBG1) << __func__ << " prefix=" << subTracks.trackNamespacePrefix
             << " sess=" << this;
  if (getDraftMajorVersion(negotiatedVersion_) < 18) {
    // SUBSCRIBE_TRACKS doesn't exist before draft 18; fall back to
    // SUBSCRIBE_NAMESPACE, which has the same effect (the publisher PUBLISHes
    // matching tracks). On draft 16-17 the PUBLISH option requests this
    // explicitly.
    SubscribeNamespace subNs;
    subNs.trackNamespacePrefix = subTracks.trackNamespacePrefix;
    subNs.forward = subTracks.forward;
    subNs.params = subTracks.params;
    subNs.options = SubscribeNamespaceOptions::PUBLISH;
    auto res = co_await subscribeNamespace(
        std::move(subNs),
        std::make_shared<TracksBackedNamespacePublishHandle>(
            std::move(tracksPublishHandle)));
    if (res.hasError()) {
      co_return folly::makeUnexpected(res.error());
    }
    co_return std::make_shared<NamespaceBackedSubscribeTracksHandle>(
        std::move(res.value()));
  }
  if (auto refusal = refuseNewLocalRequest()) {
    co_return folly::makeUnexpected(std::move(*refusal));
  }
  aliasifyAuthTokens(subTracks.params);
  subTracks.requestID = getNextRequestID();
  // The publisher can end the request as soon as its OK is out, before this
  // coroutine resumes.
  if (tracksPublishHandle) {
    consumerEnds_[subTracks.requestID] =
        [handle =
             tracksPublishHandle](std::optional<ResetStreamErrorCode> error) {
          handle->subscribeTracksDone(error);
        };
  }
  auto consumerGuard =
      folly::makeGuard([this, requestID = subTracks.requestID] {
        consumerEnds_.erase(requestID);
      });
  auto streamCallback = std::make_unique<SubTracksStreamCallback>(
      this, std::move(tracksPublishHandle));
  // The read loop that owns it only starts once this coroutine suspends.
  auto* streamCallbackPtr = streamCallback.get();

  auto sendResult = sendRequest(
      [&](const MoQFrameWriter& writer, folly::IOBufQueue& buf) {
        return writer.writeSubscribeTracks(buf, subTracks);
      },
      FrameType::REQUEST_OK,
      /*postTerminal=*/
      {FrameType::REQUEST_OK,
       FrameType::REQUEST_ERROR,
       FrameType::PUBLISH_BLOCKED},
      subTracks.requestID,
      /*minBidiDraftVersion=*/18,
      std::move(streamCallback),
      [this](RequestID id, std::optional<ResetStreamErrorCode> error) {
        endConsumer(id, error);
      });
  if (sendResult.hasError()) {
    co_return folly::makeUnexpected(SubscribeTracksError(
        {RequestID(0),
         SubscribeTracksErrorCode::INTERNAL_ERROR,
         std::move(sendResult.error().reasonPhrase)}));
  }
  if (const auto& control = sendResult.value()) {
    streamCallbackPtr->releaseHandleOnCancel(control->getReadCancelToken());
  }

  auto contract = folly::coro::makePromiseContract<
      folly::Expected<RequestOk, RequestError>>();
  auto pending = MoQRelayPendingRequestState::makeSubscribeTracks(
      std::move(contract.first));
  pending->setBidiControl(sendResult.value());
  pendingRequests_.emplace(subTracks.requestID, std::move(pending));

  auto cancelGuard = cancelOnExit(subTracks.requestID);
  auto subTracksResult = co_await std::move(contract.second);
  cancelGuard.dismiss();
  if (subTracksResult.hasError()) {
    MOQ_SUBSCRIBER_STATS(
        subscriberStatsCallback_,
        onSubscribeTracksError,
        subTracksResult.error().errorCode);
    // A peer reset without a reply leaves our half open otherwise.
    if (const auto& control = sendResult.value()) {
      control->writeFin();
    }
    co_return folly::makeUnexpected(subTracksResult.error());
  }
  MOQ_SUBSCRIBER_STATS(subscriberStatsCallback_, onSubscribeTracksSuccess);
  consumerGuard.dismiss();
  co_return std::make_shared<SubscribeTracksHandle>(
      std::static_pointer_cast<MoQRelaySession>(shared_from_this()),
      std::move(subTracksResult.value()),
      sendResult.value());
}

// Draft 18+: SUBSCRIBE_TRACKS publisher methods
void MoQRelaySession::onSubscribeTracksImpl(
    const SubscribeTracks& subTracks,
    std::shared_ptr<ReplyContext> replyContext) {
  XLOG(DBG1) << __func__ << " prefix=" << subTracks.trackNamespacePrefix
             << " sess=" << this;
  auto subTracksReply =
      std::make_shared<SubscribeTracksReply>(std::move(replyContext));
  if (closeSessionIfRequestIDInvalid(subTracks.requestID, false, true)) {
    return;
  }
  if (shouldRejectNewPeerRequestDueToGoaway()) {
    XLOG(DBG1) << "Rejecting subscribeTracks request, GOAWAY/draining sess="
               << this;
    subscribeTracksError(
        SubscribeTracksError{
            subTracks.requestID,
            SubscribeTracksErrorCode::GOING_AWAY,
            "Session going away"},
        std::move(subTracksReply));
    return;
  }
  if (!publishHandler_) {
    subscribeTracksError(
        SubscribeTracksError{
            subTracks.requestID,
            SubscribeTracksErrorCode::NOT_SUPPORTED,
            "Not a publisher"},
        std::move(subTracksReply));
    return;
  }
  spawnInboundHandler(
      subTracks.requestID,
      handleSubscribeTracks(subTracks, std::move(subTracksReply)));
}

folly::coro::Task<void> MoQRelaySession::handleSubscribeTracks(
    SubscribeTracks subTracks,
    std::shared_ptr<SubscribeTracksReply> subTracksReply) {
  co_await folly::coro::co_safe_point;
  folly::RequestContextScopeGuard guard;
  setRequestSession();
  // The application can clear the handler while this request is queued.
  if (!publishHandler_) {
    subscribeTracksError(
        SubscribeTracksError{
            subTracks.requestID,
            SubscribeTracksErrorCode::NOT_SUPPORTED,
            "Not a publisher"},
        std::move(subTracksReply));
    co_return;
  }
  std::shared_ptr<Publisher::TracksPublishHandle> tracksPublishHandle =
      subTracksReply;
  auto token = co_await folly::coro::co_current_cancellation_token;
  auto subTracksResult = co_await co_awaitTry(publishHandler_->subscribeTracks(
      subTracks, std::move(tracksPublishHandle)));
  if (token.isCancellationRequested()) {
    // The subscriber left before this handle was installed.
    // onSubscribeTracksStreamClosed already retired the request.
    if (subTracksResult.hasValue() && subTracksResult->hasValue()) {
      subTracksResult->value()->unsubscribeTracks();
    }
    co_return;
  }
  if (subTracksResult.hasException()) {
    XLOG(ERR) << "Exception in subscribeTracks publisher callback ex="
              << subTracksResult.exception().what().toStdString();
    subscribeTracksError(
        SubscribeTracksError{
            subTracks.requestID,
            SubscribeTracksErrorCode::INTERNAL_ERROR,
            subTracksResult.exception().what().toStdString()},
        std::move(subTracksReply));
    co_return;
  }
  if (subTracksResult->hasError()) {
    auto err = std::move(subTracksResult->error());
    err.requestID = subTracks.requestID; // In case the app got it wrong
    subscribeTracksError(err, std::move(subTracksReply));
    co_return;
  }
  auto handle = std::move(subTracksResult->value());
  auto subTracksOk = handle->subscribeTracksOk();
  if (subTracksReply->responderEnd().ended()) {
    // The publisher ended the request while answering it; the end follows the
    // OK.
    subscribeTracksOk(subTracksOk, std::move(subTracksReply));
    retireRequestID(/*signalWriteLoop=*/true);
    co_return;
  }
  clearOnResponderEnd(subTracksReply->responderEnd(), subTracks.requestID);
  if (getDraftMajorVersion(negotiatedVersion_) >= 18) {
    // Retain the bidi reply context so a failed REQUEST_UPDATE can close it.
    requestUpdateReplyContexts_[subTracks.requestID] =
        subTracksReply->replyContext();
  }
  subscribeTracksOk(subTracksOk, std::move(subTracksReply));
  subscribeTracksHandles_[subTracks.requestID] = std::move(handle);
}

void MoQRelaySession::subscribeTracksOk(
    const RequestOk& subTracksOk,
    std::shared_ptr<SubscribeTracksReply>&& subTracksReply) {
  XLOG(DBG1) << __func__ << " id=" << subTracksOk.requestID << " sess=" << this;
  MOQ_PUBLISHER_STATS(publisherStatsCallback_, onSubscribeTracksSuccess);
  auto res = subTracksReply->ok(subTracksOk);
  if (!res) {
    XLOG(ERR) << "writeSubscribeTracksOk failed sess=" << this;
  }
}

void MoQRelaySession::subscribeTracksError(
    const SubscribeTracksError& subTracksError,
    std::shared_ptr<SubscribeTracksReply>&& subTracksReply) {
  XLOG(DBG1) << __func__ << " reqID=" << subTracksError.requestID.value
             << " sess=" << this;
  MOQ_PUBLISHER_STATS(
      publisherStatsCallback_,
      onSubscribeTracksError,
      subTracksError.errorCode);
  auto res = subTracksReply->error(subTracksError);
  if (!res) {
    XLOG(ERR) << "writeSubscribeTracksError failed sess=" << this;
  }
}

void MoQRelaySession::onSubscribeTracksStreamClosed(
    RequestID requestID,
    ResetStreamErrorCode code) {
  XLOG(DBG1) << __func__ << " requestID=" << requestID << " sess=" << this;
  // Always retire the request, even if no handle was stored — the error
  // paths in onSubscribeTracksImpl / handleSubscribeTracks (GOING_AWAY,
  // NOT_SUPPORTED, app errors, exceptions) never insert a handle, and
  // without retiring the credit here the peer's request-ID budget would
  // leak by one for every rejected SUBSCRIBE_TRACKS.
  cancelInboundRequest(requestID);
  requestUpdateReplyContexts_.erase(requestID);
  auto it = subscribeTracksHandles_.find(requestID);
  if (it != subscribeTracksHandles_.end()) {
    auto handle = std::move(it->second);
    subscribeTracksHandles_.erase(it);
    if (handle) {
      folly::RequestContextScopeGuard guard;
      setRequestSession();
      handle->unsubscribeTracks(code);
    }
  }
  retireRequestID(/*signalWriteLoop=*/true);
}

// Helper methods for handling RequestOk
bool MoQRelaySession::handlePublishNamespaceOkFromRequestOk(
    const RequestOk& requestOk,
    PendingRequestIterator reqIt) {
  XLOG(DBG1) << __func__ << " reqID=" << requestOk.requestID
             << " sess=" << this;

  auto* publishNamespacePtr =
      MoQRelayPendingRequestState::tryGetPublishNamespace(reqIt->second.get());
  if (!publishNamespacePtr) {
    XLOG(ERR) << "Request ID " << requestOk.requestID
              << " is not an publishNamespace request, sess=" << this;
    close(SessionCloseErrorCode::PROTOCOL_VIOLATION);
    return true;
  }

  if (!publishNamespacePtr->promise.trySetValue(requestOk)) {
    return false;
  }
  publishNamespaceCallbacks_[requestOk.requestID] =
      std::move(publishNamespacePtr->callback);
  return true;
}

bool MoQRelaySession::handleSubscribeNamespaceOkFromRequestOk(
    const RequestOk& requestOk,
    PendingRequestIterator reqIt) {
  XLOG(DBG1) << __func__ << " reqID=" << requestOk.requestID
             << " sess=" << this;

  auto* subscribeNamespacePtr =
      MoQRelayPendingRequestState::tryGetSubscribeNamespace(
          reqIt->second.get());
  if (!subscribeNamespacePtr) {
    XLOG(ERR) << "Request ID " << requestOk.requestID
              << " is not a subscribe publishNamespaces request, sess=" << this;
    close(SessionCloseErrorCode::PROTOCOL_VIOLATION);
    return true;
  }

  return subscribeNamespacePtr->trySetValue(requestOk);
}

bool MoQRelaySession::handleSubscribeTracksOkFromRequestOk(
    const RequestOk& requestOk,
    PendingRequestIterator reqIt) {
  XLOG(DBG1) << __func__ << " reqID=" << requestOk.requestID
             << " sess=" << this;
  auto* subscribeTracksPtr =
      MoQRelayPendingRequestState::tryGetSubscribeTracks(reqIt->second.get());
  if (!subscribeTracksPtr) {
    XLOG(ERR) << "Request ID " << requestOk.requestID
              << " is not a SUBSCRIBE_TRACKS request, sess=" << this;
    close(SessionCloseErrorCode::PROTOCOL_VIOLATION);
    return true;
  }
  return subscribeTracksPtr->trySetValue(requestOk);
}

void ResponderEnd::end(
    std::optional<ResetStreamErrorCode> error,
    bool okSent,
    ReplyContext& ctx) {
  if (std::exchange(ended_, true)) {
    return;
  }
  if (error) {
    error_ = appResetStreamErrorCode(*error);
  }
  if (okSent) {
    endStream(ctx);
  }
  if (auto onEnd = std::exchange(onEnd_, nullptr)) {
    onEnd();
  }
}

void ResponderEnd::okSent(ReplyContext& ctx) {
  if (ended_) {
    endStream(ctx);
  }
}

void ResponderEnd::endStream(ReplyContext& ctx) {
  if (error_) {
    ctx.cancel(*error_);
  } else {
    ctx.flushFinal();
  }
}

WriteResult SubNSReply::ok(const SubscribeNamespaceOk& subNsOk) {
  if (errorSent_) {
    // We already sent an ERROR; protocol doesn't allow OK after that.
    return folly::makeUnexpected(quic::TransportErrorCode::PROTOCOL_VIOLATION);
  }
  auto res = replyContext_->writer().writeSubscribeNamespaceOk(
      replyContext_->writeBuf(), subNsOk);
  if (!res) {
    return res;
  }
  replyContext_->flush();
  okSent_ = true;
  flushPendingMessages();
  end_.okSent(*replyContext_);
  return res;
}

WriteResult SubNSReply::error(const SubscribeNamespaceError& subNsError) {
  if (okSent_) {
    // We already sent OK (SubscribeNamespaceOk) on this stream.
    // After that, the stream should only carry NAMESPACE/NAMESPACE_DONE.
    return folly::makeUnexpected(quic::TransportErrorCode::PROTOCOL_VIOLATION);
  }
  if (namespaceFrameSent_) {
    // We already sent at least one NAMESPACE frame.
    return folly::makeUnexpected(quic::TransportErrorCode::PROTOCOL_VIOLATION);
  }
  auto res = replyContext_->writer().writeRequestError(
      replyContext_->writeBuf(),
      subNsError,
      FrameType::SUBSCRIBE_NAMESPACE_ERROR);
  replyContext_->flushFinal();
  errorSent_ = true;
  return res;
}

WriteResult SubNSReply::namespaceMsg(const Namespace& msg) {
  if (errorSent_) {
    // No NAMESPACE frames allowed after we send an ERROR on this stream.
    return folly::makeUnexpected(quic::TransportErrorCode::PROTOCOL_VIOLATION);
  }
  auto res =
      replyContext_->writer().writeNamespace(replyContext_->writeBuf(), msg);
  namespaceFrameSent_ = true;
  if (okSent_) {
    replyContext_->flush();
  } else {
    pendingBuf_.append(replyContext_->writeBuf().move());
  }
  return res;
}

WriteResult SubNSReply::namespaceDoneMsg(const NamespaceDone& msg) {
  if (errorSent_) {
    // No NAMESPACE_DONE frames allowed after we send an ERROR on this stream.
    return folly::makeUnexpected(quic::TransportErrorCode::PROTOCOL_VIOLATION);
  }
  auto res = replyContext_->writer().writeNamespaceDone(
      replyContext_->writeBuf(), msg);
  if (okSent_) {
    replyContext_->flush(/*fin=*/false);
  } else {
    pendingBuf_.append(replyContext_->writeBuf().move());
    pendingFin_ = false;
  }
  return res;
}

void SubNSReply::flushPendingMessages() {
  if (errorSent_) {
    // If we sent error before OK, we should never flush queued NAMESPACE
    // frames.
    pendingBuf_.move();
    pendingFin_ = false;
    return;
  }
  if (!pendingBuf_.empty()) {
    replyContext_->writeBuf().append(pendingBuf_.move());
    replyContext_->flush(/*fin=*/pendingFin_);
  }
}

WriteResult SubscribeTracksReply::ok(const RequestOk& okMsg) {
  if (errorSent_ || okSent_) {
    return folly::makeUnexpected(quic::TransportErrorCode::PROTOCOL_VIOLATION);
  }
  auto res = replyContext_->writer().writeRequestOk(
      replyContext_->writeBuf(), okMsg, FrameType::REQUEST_OK);
  if (!res) {
    return res;
  }
  replyContext_->flush();
  okSent_ = true;
  flushPendingMessages();
  end_.okSent(*replyContext_);
  return res;
}

WriteResult SubscribeTracksReply::error(const SubscribeTracksError& errorMsg) {
  if (okSent_ || errorSent_) {
    return folly::makeUnexpected(quic::TransportErrorCode::PROTOCOL_VIOLATION);
  }
  auto res = replyContext_->writer().writeRequestError(
      replyContext_->writeBuf(), errorMsg, FrameType::REQUEST_ERROR);
  pendingBuf_.move();
  replyContext_->flush(/*fin=*/true);
  errorSent_ = true;
  return res;
}

void SubscribeTracksReply::publishBlocked(
    const TrackNamespace& trackNamespaceSuffix,
    const std::string& trackName) {
  if (errorSent_) {
    XLOG(ERR) << "Ignoring PUBLISH_BLOCKED after REQUEST_ERROR";
    return;
  }
  auto res = replyContext_->writer().writePublishBlocked(
      replyContext_->writeBuf(),
      PublishBlocked{trackNamespaceSuffix, trackName});
  if (!res) {
    XLOG(ERR) << "writePublishBlocked failed err=" << uint64_t(res.error());
    replyContext_->writeBuf().move();
    return;
  }
  if (okSent_) {
    replyContext_->flush();
  } else {
    pendingBuf_.append(replyContext_->writeBuf().move());
  }
}

void SubscribeTracksReply::flushPendingMessages() {
  if (!pendingBuf_.empty()) {
    replyContext_->writeBuf().append(pendingBuf_.move());
    replyContext_->flush();
  }
}

} // namespace moxygen
