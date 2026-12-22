/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <folly/coro/Task.h>
#include <moxygen/MoQTypes.h>

// MoQ Publisher interface
//
// This class is symmetric for the caller and callee.  MoQSession will implement
// Publisher, and an application will optionally set a Publisher callback.
//
// The caller will invoke:
//
//   auto subscribeResult = co_await session->subscribe(...);
//
//   subscribeResult.value() can be used for subscribeUpdate and unsubscribe
//
// And the remote peer will receive a callback
//
// folly::coro::movable_task<SubscribeResult> subscribe(...) {
//   verify subscribe
//   create SubscriptionHandle
//   Fill in subscribeOK
//   Current session can be obtained from folly::RequestContext
//   co_return handle;
// }
//
// Methods that cancel a request take a ResetStreamErrorCode, which the peer's
// handle receives. A peer on a version that cannot carry it receives CANCELLED.

namespace moxygen {

class FetchConsumer;
class TrackConsumer;

class SubscriptionHandle {
 public:
  SubscriptionHandle() = default;
  explicit SubscriptionHandle(SubscribeOk ok) : subscribeOk_(std::move(ok)) {}
  virtual ~SubscriptionHandle() = default;

  virtual void unsubscribe(
      ResetStreamErrorCode code = ResetStreamErrorCode::CANCELLED) = 0;

  // Cancels the fill named by the request ID given to beginFill(). The
  // subscription and other fills continue.
  virtual void cancelFill(
      RequestID /*requestID*/,
      ResetStreamErrorCode /*code*/ = ResetStreamErrorCode::CANCELLED) {}

  using RequestUpdateResult = folly::Expected<RequestOk, RequestError>;
  // Updates request parameters (start/end locations, priority, forward).
  // This is a coroutine because it may do async work, such as forwarding the
  // update to the upstream publisher in a relay scenario.
  virtual folly::coro::movable_task<RequestUpdateResult> requestUpdate(
      RequestUpdate reqUpdate) = 0;

  virtual const SubscribeOk& subscribeOk() const {
    return *subscribeOk_;
  }

  // Whether a SUBSCRIBE_OK is present. PUBLISH handles carry none, so callers
  // must check before dereferencing subscribeOk().
  bool hasSubscribeOk() const {
    return subscribeOk_.has_value();
  }

 protected:
  void setSubscribeOk(SubscribeOk subOk) {
    subscribeOk_ = std::move(subOk);
  }
  std::optional<SubscribeOk> subscribeOk_;
};

// Represents a publisher on which the caller can invoke TRACK_STATUS_REQUEST,
// SUBSCRIBE, FETCH and SUBSCRIBE_NAMESPACE.
class Publisher {
 public:
  using SubscriptionHandle = moxygen::SubscriptionHandle;
  virtual ~Publisher() = default;

  // Send/respond to TRACK_STATUS_REQUEST
  using TrackStatusResult = folly::Expected<TrackStatusOk, TrackStatusError>;
  virtual folly::coro::movable_task<TrackStatusResult> trackStatus(
      const TrackStatus trackStatus) {
    return folly::coro::makeTask<TrackStatusResult>(
        folly::makeUnexpected<TrackStatusError>(TrackStatusError{
            .requestID = trackStatus.requestID,
            .errorCode = TrackStatusErrorCode::NOT_SUPPORTED,
            .reasonPhrase = "Track status not implemented",
        }));
  }

  // On successful SUBSCRIBE, a SubscriptionHandle is returned, which the
  // caller can use to UNSUBSCRIBE or SUBSCRIBE_UPDATE.
  // Send/respond to a SUBSCRIBE
  using SubscribeResult =
      folly::Expected<std::shared_ptr<SubscriptionHandle>, SubscribeError>;
  virtual folly::coro::movable_task<SubscribeResult> subscribe(
      SubscribeRequest sub,
      std::shared_ptr<TrackConsumer> callback) {
    return folly::coro::makeTask<SubscribeResult>(folly::makeUnexpected(
        SubscribeError{
            .requestID = sub.requestID,
            .errorCode = SubscribeErrorCode::NOT_SUPPORTED,
            .reasonPhrase = "unimplemented",
        }));
  }

  // On successful FETCH, a FetchHandle is returned, which the caller can use
  // to FETCH_CANCEL.
  class FetchHandle {
   public:
    FetchHandle() = default;
    explicit FetchHandle(FetchOk ok) : fetchOk_(std::move(ok)) {}
    virtual ~FetchHandle() = default;

    virtual void fetchCancel(
        ResetStreamErrorCode code = ResetStreamErrorCode::CANCELLED) = 0;

    using RequestUpdateResult = folly::Expected<RequestOk, RequestError>;
    virtual folly::coro::movable_task<RequestUpdateResult> requestUpdate(
        RequestUpdate reqUpdate) = 0;

    virtual const FetchOk& fetchOk() const {
      return *fetchOk_;
    }

   protected:
    void setFetchOk(FetchOk fOk) {
      fetchOk_ = std::move(fOk);
    }

    std::optional<FetchOk> fetchOk_;
  };

  // Send/respond to a FETCH
  using FetchResult = folly::Expected<std::shared_ptr<FetchHandle>, FetchError>;
  virtual folly::coro::movable_task<FetchResult> fetch(
      Fetch fetch,
      std::shared_ptr<FetchConsumer> fetchCallback) {
    return folly::coro::makeTask<FetchResult>(folly::makeUnexpected(
        FetchError{
            .requestID = fetch.requestID,
            .errorCode = FetchErrorCode::NOT_SUPPORTED,
            .reasonPhrase = "unimplemented",
        }));
  }

  // On successful SUBSCRIBE_NAMESPACE, a SubscribeNamespaceHandle is returned,
  // which the caller can use to UNSUBSCRIBE_NAMESPACE
  class SubscribeNamespaceHandle {
   public:
    SubscribeNamespaceHandle() = default;
    explicit SubscribeNamespaceHandle(SubscribeNamespaceOk ok)
        : subscribeNamespaceOk_(std::move(ok)) {}
    virtual ~SubscribeNamespaceHandle() = default;

    virtual void unsubscribeNamespace(
        ResetStreamErrorCode code = ResetStreamErrorCode::CANCELLED) = 0;

    using RequestUpdateResult = folly::Expected<RequestOk, RequestError>;
    virtual folly::coro::movable_task<RequestUpdateResult> requestUpdate(
        RequestUpdate reqUpdate) = 0;

    virtual const SubscribeNamespaceOk& subscribeNamespaceOk() const {
      return *subscribeNamespaceOk_;
    }

   protected:
    void setSubscribeNamespaceOk(SubscribeNamespaceOk ok) {
      subscribeNamespaceOk_ = std::move(ok);
    }

    std::optional<SubscribeNamespaceOk> subscribeNamespaceOk_;
  };

  class NamespacePublishHandle {
   public:
    virtual ~NamespacePublishHandle() = default;

    // Override to see NAMESPACE parameters; the default drops them.
    virtual void namespaceMsg(const Namespace& ns) {
      namespaceMsg(ns.trackNamespaceSuffix);
    }

    virtual void namespaceMsg(const TrackNamespace& trackNamespaceSuffix) = 0;

    virtual void namespaceDoneMsg(
        const TrackNamespace& trackNamespaceSuffix) = 0;

    // Ends the subscription. nullopt ends it cleanly and a code cancels it.
    // The subscriber's handle receives the same value, or SESSION_CLOSED when
    // the session closes first.
    virtual void subscribeNamespaceDone(
        std::optional<ResetStreamErrorCode> /*error*/ = std::nullopt) {}
  };

  // Send/respond to SUBSCRIBE_NAMESPACE
  using SubscribeNamespaceResult = folly::Expected<
      std::shared_ptr<SubscribeNamespaceHandle>,
      SubscribeNamespaceError>;
  virtual folly::coro::movable_task<SubscribeNamespaceResult>
  subscribeNamespace(
      SubscribeNamespace subNs,
      std::shared_ptr<NamespacePublishHandle> namespacePublishHandle) {
    return folly::coro::makeTask<SubscribeNamespaceResult>(
        folly::makeUnexpected(
            SubscribeNamespaceError{
                .requestID = subNs.requestID,
                .errorCode = SubscribeNamespaceErrorCode::NOT_SUPPORTED,
                .reasonPhrase = "unimplemented",
            }));
  }

  // On successful SUBSCRIBE_TRACKS, a SubscribeTracksHandle is returned, which
  // the caller can use to unsubscribe from the tracks or to send a
  // REQUEST_UPDATE. The updatable per-request state is the Track Namespace
  // Prefix (draft section 10.9.2), carried in the TRACK_NAMESPACE_PREFIX
  // parameter and the Forward Parameter (draft section 10.2.17)
  class SubscribeTracksHandle {
   public:
    SubscribeTracksHandle() = default;
    explicit SubscribeTracksHandle(SubscribeTracksOk ok)
        : subscribeTracksOk_(std::move(ok)) {}
    virtual ~SubscribeTracksHandle() = default;

    virtual void unsubscribeTracks(
        ResetStreamErrorCode code = ResetStreamErrorCode::CANCELLED) = 0;

    using RequestUpdateResult = folly::Expected<RequestOk, RequestError>;
    virtual folly::coro::movable_task<RequestUpdateResult> requestUpdate(
        RequestUpdate reqUpdate) = 0;

    virtual const SubscribeTracksOk& subscribeTracksOk() const {
      return *subscribeTracksOk_;
    }

   protected:
    void setSubscribeTracksOk(SubscribeTracksOk ok) {
      subscribeTracksOk_ = std::move(ok);
    }

    std::optional<SubscribeTracksOk> subscribeTracksOk_;
  };

  class TracksPublishHandle {
   public:
    virtual ~TracksPublishHandle() = default;

    virtual void publishBlocked(
        const TrackNamespace& trackNamespaceSuffix,
        const std::string& trackName) = 0;

    // Ends the subscription, like NamespacePublishHandle's
    // subscribeNamespaceDone().
    virtual void subscribeTracksDone(
        std::optional<ResetStreamErrorCode> /*error*/ = std::nullopt) {}
  };

  using SubscribeTracksResult = folly::
      Expected<std::shared_ptr<SubscribeTracksHandle>, SubscribeTracksError>;
  virtual folly::coro::movable_task<SubscribeTracksResult> subscribeTracks(
      SubscribeTracks subTracks,
      std::shared_ptr<TracksPublishHandle> /*tracksPublishHandle*/ = nullptr) {
    return folly::coro::makeTask<SubscribeTracksResult>(folly::makeUnexpected(
        SubscribeTracksError{
            .requestID = subTracks.requestID,
            .errorCode = SubscribeTracksErrorCode::NOT_SUPPORTED,
            .reasonPhrase = "unimplemented",
        }));
  }

  virtual void goaway(Goaway /*goaway*/) {}
};

} // namespace moxygen
