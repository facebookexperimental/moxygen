/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "moxygen/lane_manager/ManagedSubscription.h"

#include "moxygen/MoQSession.h"

#include <folly/ScopeGuard.h>
#include <folly/coro/Timeout.h>
#include <folly/coro/WithCancellation.h>
#include <folly/futures/Future.h>
#include <folly/io/async/Request.h>
#include <folly/logging/xlog.h>

#include <algorithm>
#include <tuple>
#include <utility>

namespace moxygen::lane_manager {
namespace {

using namespace std::chrono_literals;

constexpr auto kJoiningFetchWait = 5s;
const folly::RequestToken kMoQSessionToken{"moq_session"};

const char* stateName(ManagedSubscription::State state) {
  switch (state) {
    case ManagedSubscription::State::Idle:
      return "idle";
    case ManagedSubscription::State::Pending:
      return "pending";
    case ManagedSubscription::State::Active:
      return "active";
    case ManagedSubscription::State::RetryWaiting:
      return "retry-waiting";
    case ManagedSubscription::State::Ended:
      return "ended";
    case ManagedSubscription::State::Stopped:
      return "stopped";
  }
  return "unknown";
}

bool retryable(const SubscribeError& error) {
  if (error.retryInterval && error.retryInterval->count() == 0) {
    return false;
  }
  switch (error.errorCode) {
    case RequestErrorCode::TIMEOUT:
    case RequestErrorCode::GOING_AWAY:
    case RequestErrorCode::EXCESSIVE_LOAD:
    case RequestErrorCode::DOES_NOT_EXIST:
    case RequestErrorCode::REDIRECT:
    // A re-added lane may overlap cleanup of an earlier pending subscription.
    case RequestErrorCode::DUPLICATE_SUBSCRIPTION:
    case RequestErrorCode::INTERNAL_ERROR:
      return true;
    case RequestErrorCode::UNAUTHORIZED:
    case RequestErrorCode::NOT_SUPPORTED:
    case RequestErrorCode::MALFORMED_AUTH_TOKEN:
    case RequestErrorCode::EXPIRED_AUTH_TOKEN:
    case RequestErrorCode::INVALID_RANGE:
    case RequestErrorCode::MALFORMED_TRACK:
    case RequestErrorCode::UNINTERESTED:
    case RequestErrorCode::PREFIX_OVERLAP:
    case RequestErrorCode::NAMESPACE_TOO_LARGE:
    case RequestErrorCode::INVALID_JOINING_REQUEST_ID:
    case RequestErrorCode::UNSUPPORTED_EXTENSION:
    case RequestErrorCode::CANCELLED:
      return false;
  }
  return false;
}

bool retryable(PublishDoneStatusCode code) {
  switch (code) {
    case PublishDoneStatusCode::INTERNAL_ERROR:
    case PublishDoneStatusCode::SUBSCRIPTION_ENDED:
    case PublishDoneStatusCode::GOING_AWAY:
    case PublishDoneStatusCode::TOO_FAR_BEHIND:
    case PublishDoneStatusCode::EXCESSIVE_LOAD:
    case PublishDoneStatusCode::PUBLISHER_LOST:
    case PublishDoneStatusCode::SESSION_CLOSED:
      return true;
    case PublishDoneStatusCode::UNAUTHORIZED:
    case PublishDoneStatusCode::TRACK_ENDED:
    case PublishDoneStatusCode::EXPIRED:
    case PublishDoneStatusCode::UPDATE_FAILED:
    case PublishDoneStatusCode::MALFORMED_TRACK:
      return false;
  }
  return false;
}

PublishDoneStatusCode publishDoneStatus(const SubscribeError& error) {
  switch (error.errorCode) {
    case RequestErrorCode::UNAUTHORIZED:
    case RequestErrorCode::MALFORMED_AUTH_TOKEN:
    case RequestErrorCode::EXPIRED_AUTH_TOKEN:
      return PublishDoneStatusCode::UNAUTHORIZED;
    case RequestErrorCode::MALFORMED_TRACK:
    case RequestErrorCode::INVALID_RANGE:
    case RequestErrorCode::UNSUPPORTED_EXTENSION:
      return PublishDoneStatusCode::MALFORMED_TRACK;
    case RequestErrorCode::INTERNAL_ERROR:
    case RequestErrorCode::TIMEOUT:
    case RequestErrorCode::NOT_SUPPORTED:
    case RequestErrorCode::GOING_AWAY:
    case RequestErrorCode::EXCESSIVE_LOAD:
    case RequestErrorCode::DOES_NOT_EXIST:
    case RequestErrorCode::REDIRECT:
    case RequestErrorCode::DUPLICATE_SUBSCRIPTION:
    case RequestErrorCode::UNINTERESTED:
    case RequestErrorCode::PREFIX_OVERLAP:
    case RequestErrorCode::NAMESPACE_TOO_LARGE:
    case RequestErrorCode::INVALID_JOINING_REQUEST_ID:
    case RequestErrorCode::CANCELLED:
      return PublishDoneStatusCode::INTERNAL_ERROR;
  }
  return PublishDoneStatusCode::INTERNAL_ERROR;
}

} // namespace

ManagedSubscription::ManagedSubscription(
    std::shared_ptr<Publisher> upstream,
    SubscribeRequest request,
    std::shared_ptr<TrackConsumer> downstreamLaneConsumer,
    MoQExecutor& executor,
    std::shared_ptr<ManagedSubscriptionStatsCallback> stats)
    : upstream_(std::move(upstream)),
      requestTemplate_(std::move(request)),
      downstreamLaneConsumer_(std::move(downstreamLaneConsumer)),
      executor_(executor),
      stats_(std::move(stats)),
      requestSession_(MoQSession::getRequestSession()),
      stateChanged_(std::make_shared<folly::coro::SharedPromise<void>>()),
      attemptRegistered_(std::make_shared<folly::coro::SharedPromise<bool>>()) {
}

ManagedSubscription::~ManagedSubscription() {
  unsubscribe();
}

folly::coro::movable_task<ManagedSubscription::SubscribeResult>
ManagedSubscription::subscribe() {
  if (state_ == State::Idle) {
    startAttempts(0ms);
  }
  while (true) {
    switch (state_) {
      case State::Active:
        co_return subscription_->subscribeOk();
      case State::Ended:
        if (attemptException_) {
          attemptException_.throw_exception();
        }
        co_return folly::makeUnexpected(*lastError_);
      case State::Stopped:
        co_return folly::makeUnexpected(
            SubscribeError{
                requestTemplate_.requestID,
                RequestErrorCode::CANCELLED,
                "stopped"});
      case State::Idle:
      case State::Pending:
      case State::RetryWaiting: {
        auto changed = stateChanged_;
        co_await changed->getFuture();
        break;
      }
    }
  }
}

folly::coro::movable_task<Publisher::FetchResult>
ManagedSubscription::subscribeWithJoiningFetch(
    RequestID downstreamRequestID,
    std::shared_ptr<FetchConsumer> consumer,
    FetchType fetchType) {
  auto self = shared_from_this();
  if (fetchType != FetchType::RELATIVE_JOINING) {
    co_return folly::makeUnexpected(
        FetchError{
            downstreamRequestID, FetchErrorCode::NOT_SUPPORTED, "fetch type"});
  }
  Fetch fetch(
      downstreamRequestID,
      requestTemplate_.requestID,
      0,
      fetchType,
      requestTemplate_.priority);
  for (const auto& param : requestTemplate_.params) {
    (void)fetch.params.insertParam(param);
  }
  co_return co_await fetchWhenReady(
      std::move(fetch), std::move(consumer), true);
}

folly::coro::movable_task<Publisher::FetchResult>
ManagedSubscription::subscribeWithJoiningFetch(
    Fetch fetch,
    std::shared_ptr<FetchConsumer> consumer) {
  return fetchWhenReady(std::move(fetch), std::move(consumer), false);
}

folly::coro::movable_task<Publisher::FetchResult>
ManagedSubscription::fetchWhenReady(
    Fetch fetch,
    std::shared_ptr<FetchConsumer> consumer,
    bool useSubscriptionGroupOrder) {
  auto self = shared_from_this();
  if (!std::holds_alternative<JoiningFetch>(fetch.args) ||
      std::get<JoiningFetch>(fetch.args).fetchType !=
          FetchType::RELATIVE_JOINING) {
    co_return folly::makeUnexpected(
        FetchError{
            fetch.requestID, FetchErrorCode::NOT_SUPPORTED, "fetch type"});
  }
  auto fetchable = co_await folly::coro::co_awaitTry(
      folly::coro::timeout(self->waitUntilFetchable(), kJoiningFetchWait));
  if (fetchable.hasException<folly::FutureTimeout>()) {
    co_return folly::makeUnexpected(
        FetchError{
            fetch.requestID,
            FetchErrorCode::TIMEOUT,
            "subscription unavailable"});
  }
  if (fetchable.hasException()) {
    co_yield folly::coro::co_error(std::move(fetchable).exception());
  }
  if (!fetchable->has_value()) {
    if (state_ == State::Ended && lastError_) {
      auto error = *lastError_;
      error.requestID = fetch.requestID;
      co_return folly::makeUnexpected(std::move(error));
    }
    co_return folly::makeUnexpected(
        FetchError{fetch.requestID, FetchErrorCode::CANCELLED, "stopped"});
  }
  if (useSubscriptionGroupOrder) {
    fetch.groupOrder = **fetchable;
  }
  co_return co_await self->issueJoiningFetch(
      std::move(fetch), std::move(consumer));
}

folly::coro::movable_task<std::optional<GroupOrder>>
ManagedSubscription::waitUntilFetchable() {
  if (state_ == State::Idle) {
    startAttempts(0ms);
  }
  while (true) {
    switch (state_) {
      case State::Active:
        co_return subscription_->subscribeOk().groupOrder;
      case State::Ended:
        if (attemptException_) {
          attemptException_.throw_exception();
        }
        co_return std::nullopt;
      case State::Stopped:
        co_return std::nullopt;
      case State::Pending: {
        auto registration = attemptRegistered_;
        const bool registered = co_await registration->getFuture();
        if (registered) {
          co_await folly::coro::co_reschedule_on_current_executor;
          if (registration == attemptRegistered_ &&
              (state_ == State::Pending || state_ == State::Active)) {
            co_return state_ == State::Active
                ? subscription_->subscribeOk().groupOrder
                : requestTemplate_.groupOrder.value_or(GroupOrder::OldestFirst);
          }
        }
        break;
      }
      case State::Idle:
      case State::RetryWaiting: {
        auto changed = stateChanged_;
        co_await changed->getFuture();
        break;
      }
    }
  }
}

folly::coro::movable_task<Publisher::FetchResult>
ManagedSubscription::issueJoiningFetch(
    Fetch fetch,
    std::shared_ptr<FetchConsumer> consumer) {
  const auto downstreamRequestID = fetch.requestID;
  std::get<JoiningFetch>(fetch.args).joiningRequestID =
      requestTemplate_.requestID;
  fetch.fullTrackName = requestTemplate_.fullTrackName;
  auto upstream = upstream_;
  auto requestSession = requestSession_.lock();
  if (!upstream || !requestSession) {
    co_return folly::makeUnexpected(
        FetchError{downstreamRequestID, FetchErrorCode::CANCELLED, "stopped"});
  }
  folly::RequestContextScopeGuard context;
  folly::RequestContext::get()->setContextData(
      kMoQSessionToken,
      std::make_unique<MoQSession::MoQSessionRequestData>(
          std::move(requestSession)));
  XLOG(DBG1) << "[managed_subscription] track="
             << requestTemplate_.fullTrackName
             << " joiningFetch=" << downstreamRequestID
             << " joiningRequest=" << requestTemplate_.requestID
             << " attempt=" << attemptNumber_;
  auto result = co_await upstream->fetch(std::move(fetch), std::move(consumer));
  XLOG(DBG1) << "[managed_subscription] track="
             << requestTemplate_.fullTrackName
             << " joiningFetch=" << downstreamRequestID
             << " ok=" << result.hasValue() << " error="
             << (result.hasError()
                     ? static_cast<uint64_t>(result.error().errorCode)
                     : 0);
  co_return result;
}

void ManagedSubscription::unsubscribe() {
  if (state_ == State::Stopped) {
    return;
  }
  retryEnabled_ = false;
  setState(State::Stopped);
  stopSource_.requestCancellation();
  if (auto subscription = std::exchange(subscription_, nullptr)) {
    subscription->unsubscribe();
  }
}

void ManagedSubscription::setRetryEnabled(bool enabled) {
  if (state_ == State::Ended || state_ == State::Stopped ||
      retryEnabled_ == enabled) {
    return;
  }
  retryEnabled_ = enabled;
  XLOG(DBG1) << "[managed_subscription] track="
             << requestTemplate_.fullTrackName
             << " retryEnabled=" << retryEnabled_
             << " state=" << stateName(state_);
  if (!enabled && state_ != State::Active) {
    unsubscribe();
  }
}

void ManagedSubscription::setDrainOnTrackEnd(bool enabled) {
  drainOnTrackEnd_ = enabled;
}

void ManagedSubscription::setReadyCallback(std::function<void()> callback) {
  readyCallback_ = std::move(callback);
}

void ManagedSubscription::setState(State state) {
  if (state_ == state) {
    return;
  }
  if (state == State::Active) {
    retryBackoff_.onActive(std::chrono::steady_clock::now());
  } else if (state_ == State::Active) {
    retryBackoff_.onInactive(std::chrono::steady_clock::now());
  }
  XLOG(DBG1) << "[managed_subscription] track="
             << requestTemplate_.fullTrackName
             << " request=" << requestTemplate_.requestID
             << " attempt=" << attemptNumber_ << " state=" << stateName(state_)
             << "->" << stateName(state);
  const auto previous = std::exchange(state_, state);
  if (stats_) {
    if (previous == State::Active) {
      stats_->onSubscriptionEnd();
    }
    if (state == State::Active) {
      stats_->onSubscriptionBegin();
      if (attemptNumber_ > 1) {
        stats_->onSubscriptionRecovered();
      }
    } else if (state == State::RetryWaiting) {
      stats_->onRetryScheduled();
    } else if (state == State::Ended) {
      if (trackEnded_) {
        stats_->onTrackEnded();
      } else {
        stats_->onTerminalError();
      }
    } else if (state == State::Stopped && previous != State::Ended) {
      stats_->onSubscriptionStopped();
    }
  }
  if ((state == State::Ended || state == State::Stopped) &&
      !attemptRegistered_->isFulfilled()) {
    attemptRegistered_->setValue(false);
  }
  auto changed = std::exchange(
      stateChanged_, std::make_shared<folly::coro::SharedPromise<void>>());
  changed->setValue();
  if (state == State::Active && state_ == State::Active && readyCallback_) {
    auto callback = readyCallback_;
    callback();
  }
}

void ManagedSubscription::startAttempts(std::chrono::milliseconds delay) {
  if (!retryEnabled_ || attemptInFlight_ || state_ == State::Ended ||
      state_ == State::Stopped) {
    return;
  }
  attemptInFlight_ = true;
  folly::coro::co_withExecutor(
      &executor_, runAttempts(shared_from_this(), delay))
      .start();
}

std::chrono::milliseconds ManagedSubscription::nextRetryDelay(
    std::optional<std::chrono::milliseconds> retryInterval) {
  return retryBackoff_.nextDelay(retryInterval);
}

folly::coro::movable_task<void> ManagedSubscription::runAttempts(
    std::shared_ptr<ManagedSubscription> self,
    std::chrono::milliseconds delay) {
  auto finished = folly::makeGuard([&] { self->attemptInFlight_ = false; });
  const auto token = self->stopSource_.getToken();
  while (self->retryEnabled_ && self->state_ != State::Ended &&
         self->state_ != State::Stopped) {
    if (delay.count() > 0) {
      self->setState(State::RetryWaiting);
      if (!self->retryEnabled_ || self->state_ != State::RetryWaiting) {
        co_return;
      }
      XLOG(DBG1) << "[managed_subscription] track="
                 << self->requestTemplate_.fullTrackName
                 << " retryDelayMs=" << delay.count()
                 << " previousAttempt=" << self->attemptNumber_;
      auto waited = co_await folly::coro::co_awaitTry(
          folly::coro::co_withCancellation(
              token, detail::waitForSubscriptionRetry(delay)));
      if (waited.hasException()) {
        co_return;
      }
    }
    if (!self->retryEnabled_ || self->state_ == State::Ended ||
        self->state_ == State::Stopped) {
      co_return;
    }

    auto registration = self->attemptRegistered_ =
        std::make_shared<folly::coro::SharedPromise<bool>>();
    ++self->attemptNumber_;
    self->setState(State::Pending);
    if (!self->retryEnabled_ || self->state_ != State::Pending) {
      if (!registration->isFulfilled()) {
        registration->setValue(false);
      }
      if (self->retryEnabled_ && self->state_ == State::RetryWaiting) {
        delay = self->nextRetryDelay();
        continue;
      }
      co_return;
    }
    auto requestSession = self->requestSession_.lock();
    if (!requestSession) {
      self->setState(State::Stopped);
      co_return;
    }
    auto request = self->requestTemplate_;
    if (self->wasActive_) {
      request.filter = LocationFilter::relativeStart(0);
    }
    XLOG(DBG1) << "[managed_subscription] track="
               << self->requestTemplate_.fullTrackName
               << " subscribeAttempt=" << self->attemptNumber_
               << " recovery=" << self->wasActive_;
    folly::Try<Publisher::SubscribeResult> attempted;
    {
      folly::RequestContextScopeGuard context;
      folly::RequestContext::get()->setContextData(
          kMoQSessionToken,
          std::make_unique<MoQSession::MoQSessionRequestData>(
              std::move(requestSession)));
      if (self->stats_) {
        self->stats_->onSubscribeAttempt();
        if (self->attemptNumber_ > 1) {
          self->stats_->onRetryAttempt();
        }
      }
      attempted = co_await folly::coro::co_awaitTry(
          folly::coro::co_withCancellation(
              token,
              self->upstream_->subscribe(
                  std::move(request), std::shared_ptr<TrackConsumer>(self))));
    }
    if (!registration->isFulfilled()) {
      registration->setValue(false);
    }
    if (self->state_ == State::Ended && self->trackEnded_ &&
        self->drainOnTrackEnd_) {
      if (attempted.hasValue() && attempted->hasValue()) {
        self->subscription_ = std::move(attempted->value());
      }
      co_return;
    }
    if (!self->retryEnabled_ || self->state_ == State::Stopped) {
      if (attempted.hasValue() && attempted->hasValue()) {
        attempted->value()->unsubscribe();
      }
      co_return;
    }
    if (self->state_ == State::Ended || self->state_ == State::RetryWaiting) {
      if (attempted.hasValue() && attempted->hasValue()) {
        attempted->value()->unsubscribe();
      }
      if (self->state_ == State::Ended) {
        co_return;
      }
      delay = self->nextRetryDelay();
      continue;
    }
    if (attempted.hasException<folly::FutureTimeout>()) {
      self->lastError_ = SubscribeError{
          self->requestTemplate_.requestID,
          RequestErrorCode::TIMEOUT,
          "subscription timeout",
          1ms};
      delay = self->nextRetryDelay(self->lastError_->retryInterval);
      XLOG(DBG1) << "[managed_subscription] track="
                 << self->requestTemplate_.fullTrackName
                 << " subscribeTimeout retryDelayMs=" << delay.count();
      continue;
    }
    if (attempted.hasException()) {
      self->attemptException_ = std::move(attempted).exception();
      self->lastError_ = SubscribeError{
          self->requestTemplate_.requestID,
          RequestErrorCode::INTERNAL_ERROR,
          "subscription exception",
          0ms};
      self->setState(State::Ended);
      if (self->state_ != State::Ended) {
        co_return;
      }
      std::ignore = self->downstreamLaneConsumer_->publishDone(
          PublishDone{
              self->requestTemplate_.requestID,
              PublishDoneStatusCode::INTERNAL_ERROR,
              0,
              "subscription exception"});
      co_return;
    }

    auto result = std::move(attempted).value();
    if (result.hasValue()) {
      self->subscription_ = std::move(result.value());
      self->lastError_.reset();
      self->attemptException_ = {};
      self->wasActive_ = true;
      self->setState(State::Active);
      if (self->retryEnabled_ && self->state_ == State::RetryWaiting) {
        delay = self->nextRetryDelay();
        continue;
      }
      co_return;
    }
    self->lastError_ = std::move(result.error());
    XLOG(DBG1) << "[managed_subscription] track="
               << self->requestTemplate_.fullTrackName << " subscribeError="
               << static_cast<uint64_t>(self->lastError_->errorCode)
               << " retryable=" << retryable(*self->lastError_);
    if (!retryable(*self->lastError_)) {
      self->setState(State::Ended);
      if (self->state_ != State::Ended) {
        co_return;
      }
      std::ignore = self->downstreamLaneConsumer_->publishDone(
          PublishDone{
              self->requestTemplate_.requestID,
              publishDoneStatus(*self->lastError_),
              0,
              self->lastError_->reasonPhrase});
      co_return;
    }
    delay = self->nextRetryDelay(self->lastError_->retryInterval);
  }
}

folly::Expected<folly::Unit, MoQPublishError>
ManagedSubscription::setTrackAlias(TrackAlias alias) {
  auto result = downstreamLaneConsumer_->setTrackAlias(alias);
  if (result.hasValue() && !attemptRegistered_->isFulfilled()) {
    attemptRegistered_->setValue(true);
  }
  return result;
}

folly::Expected<std::shared_ptr<SubgroupConsumer>, MoQPublishError>
ManagedSubscription::beginSubgroup(
    uint64_t groupID,
    uint64_t subgroupID,
    Priority priority,
    BeginSubgroupOptions options) {
  return downstreamLaneConsumer_->beginSubgroup(
      groupID, subgroupID, priority, options);
}

folly::Expected<folly::SemiFuture<folly::Unit>, MoQPublishError>
ManagedSubscription::awaitStreamCredit() {
  return downstreamLaneConsumer_->awaitStreamCredit();
}

folly::Expected<folly::Unit, MoQPublishError> ManagedSubscription::objectStream(
    const ObjectHeader& header,
    Payload payload,
    bool lastInGroup) {
  return downstreamLaneConsumer_->objectStream(
      header, std::move(payload), lastInGroup);
}

folly::Expected<folly::Unit, MoQPublishError> ManagedSubscription::datagram(
    const ObjectHeader& header,
    Payload payload,
    bool lastInGroup) {
  return downstreamLaneConsumer_->datagram(
      header, std::move(payload), lastInGroup);
}

folly::Expected<folly::Unit, MoQPublishError> ManagedSubscription::publishDone(
    PublishDone pubDone) {
  auto self = shared_from_this();
  XLOG(DBG1) << "[managed_subscription] track="
             << requestTemplate_.fullTrackName
             << " publishDone=" << static_cast<uint64_t>(pubDone.statusCode)
             << " retryable=" << retryable(pubDone.statusCode)
             << " retryEnabled=" << retryEnabled_
             << " state=" << stateName(state_) << " attempt=" << attemptNumber_;
  if (state_ != State::Active && state_ != State::Pending) {
    return folly::unit;
  }
  if (pubDone.statusCode == PublishDoneStatusCode::TRACK_ENDED) {
    trackEnded_ = true;
  }
  auto subscription = trackEnded_ && drainOnTrackEnd_
      ? nullptr
      : std::exchange(subscription_, nullptr);
  if (!retryEnabled_ &&
      pubDone.statusCode != PublishDoneStatusCode::TRACK_ENDED) {
    unsubscribe();
    return downstreamLaneConsumer_->publishDone(std::move(pubDone));
  }
  if (retryable(pubDone.statusCode)) {
    setState(State::RetryWaiting);
    auto result = downstreamLaneConsumer_->publishDone(std::move(pubDone));
    if (retryEnabled_ && !attemptInFlight_ && state_ == State::RetryWaiting) {
      startAttempts(nextRetryDelay());
    }
    return result;
  }
  lastError_ = SubscribeError{
      requestTemplate_.requestID,
      RequestErrorCode::DOES_NOT_EXIST,
      pubDone.reasonPhrase,
      0ms};
  auto drainingUpstream =
      pubDone.statusCode == PublishDoneStatusCode::TRACK_ENDED && subscription
      ? std::move(upstream_)
      : nullptr;
  setState(State::Ended);
  auto result = downstreamLaneConsumer_->publishDone(std::move(pubDone));
  return result;
}

void ManagedSubscription::setDeliveryCallback(
    std::shared_ptr<DeliveryCallback> callback) {
  downstreamLaneConsumer_->setDeliveryCallback(std::move(callback));
}

} // namespace moxygen::lane_manager
