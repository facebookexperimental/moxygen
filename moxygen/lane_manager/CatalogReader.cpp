/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "moxygen/lane_manager/CatalogReader.h"

#include "moxygen/MoQSession.h"
#include "moxygen/ObjectReceiver.h"
#include "moxygen/lane_manager/ManagedSubscription.h"
#include "moxygen/lane_manager/SubscriptionRetryBackoff.h"
#include "moxygen/msf/MediaCatalog.h"

#include <folly/CancellationToken.h>
#include <folly/base64.h>
#include <folly/coro/Error.h>
#include <folly/coro/SharedPromise.h>
#include <folly/coro/Timeout.h>
#include <folly/coro/WithCancellation.h>
#include <folly/io/IOBuf.h>
#include <folly/logging/xlog.h>

#include <algorithm>
#include <chrono>
#include <utility>

namespace moxygen::lane_manager {

namespace {

using namespace std::chrono_literals;

constexpr auto kCatalogFetchTimeout = 5s;

bool retryableCatalogFetch(const FetchError& error) {
  if (error.retryInterval && error.retryInterval->count() == 0) {
    return false;
  }
  return error.errorCode == FetchErrorCode::INTERNAL_ERROR ||
      error.errorCode == FetchErrorCode::TIMEOUT ||
      error.errorCode == FetchErrorCode::GOING_AWAY ||
      error.errorCode == FetchErrorCode::EXCESSIVE_LOAD ||
      error.errorCode == FetchErrorCode::DOES_NOT_EXIST ||
      error.errorCode == FetchErrorCode::REDIRECT ||
      error.errorCode == FetchErrorCode::CANCELLED;
}

template <typename T, typename S>
std::optional<T> positive(std::optional<S> value) {
  if (value && *value > 0) {
    return static_cast<T>(*value);
  }
  return std::nullopt;
}

std::shared_ptr<const folly::IOBuf> decodeInit(
    const MediaCatalog& catalog,
    const std::string& initRef) {
  for (const auto& init : catalog.initDataList) {
    if (init.id == initRef && init.type == "inline") {
      try {
        return folly::IOBuf::copyBuffer(folly::base64Decode(init.data));
      } catch (const std::exception& ex) {
        XLOG(ERR) << "[lane_manager] bad init " << initRef << ": " << ex.what();
      }
    }
  }
  return nullptr;
}

LaneInfo makeLane(const MediaCatalog& catalog, const CatalogTrack& track) {
  LaneInfo lane;
  lane.trackName = track.name;
  lane.codec = track.codec;
  lane.bitrateBps = positive<uint64_t>(track.bitrate);
  lane.avgBitrateBps = positive<uint64_t>(track.avgBitrate);
  lane.width = positive<uint32_t>(track.width);
  lane.height = positive<uint32_t>(track.height);
  lane.sampleRate = positive<uint32_t>(track.samplerate);
  lane.init = decodeInit(catalog, track.initRef);
  return lane;
}

uint64_t size(const LaneInfo& lane) {
  if (lane.width && lane.height) {
    return uint64_t{*lane.width} * *lane.height;
  }
  return lane.sampleRate.value_or(0);
}

bool hasBitrate(const LaneInfo& lane) {
  return lane.bitrateBps.has_value();
}

bool lessByBitrate(const LaneInfo& left, const LaneInfo& right) {
  return *left.bitrateBps < *right.bitrateBps;
}

bool lessBySize(const LaneInfo& left, const LaneInfo& right) {
  return size(left) < size(right);
}

bool equalInit(
    const std::shared_ptr<const folly::IOBuf>& left,
    const std::shared_ptr<const folly::IOBuf>& right) {
  return (!left && !right) ||
      (left && right && folly::IOBufEqualTo{}(*left, *right));
}

bool equalLane(const LaneInfo& left, const LaneInfo& right) {
  return left.trackName == right.trackName && left.codec == right.codec &&
      left.bitrateBps == right.bitrateBps &&
      left.avgBitrateBps == right.avgBitrateBps && left.width == right.width &&
      left.height == right.height && left.sampleRate == right.sampleRate &&
      equalInit(left.init, right.init);
}

bool equalLanes(
    const std::vector<LaneInfo>& left,
    const std::vector<LaneInfo>& right) {
  return left.size() == right.size() &&
      std::equal(left.begin(), left.end(), right.begin(), equalLane);
}

bool equalSet(
    const std::optional<SwitchingSet>& left,
    const std::optional<SwitchingSet>& right) {
  if (!left || !right) {
    return left.has_value() == right.has_value();
  }
  return left->id == right->id &&
      left->audioAllowanceBps == right->audioAllowanceBps &&
      equalLanes(left->lanes, right->lanes);
}

} // namespace

std::optional<SwitchingSet> CatalogReader::makeSet(
    const MediaCatalog& catalog,
    std::string_view role,
    std::optional<CohortSelection>& selection) const {
  std::optional<SwitchingSet> set;
  for (const auto& track : catalog.tracks) {
    if (track.role != role ||
        (!includePassthroughTracks_ &&
         track.name.find("-pst-") != std::string::npos)) {
      continue;
    }
    if (!selection) {
      selection.emplace(CohortSelection{track.altGroup, track.name});
    }
    if (selection->altGroup) {
      if (track.altGroup != selection->altGroup) {
        continue;
      }
    } else if (track.altGroup || track.name != selection->ungroupedTrack) {
      continue;
    }
    if (!set) {
      set.emplace();
      set->id = selection->altGroup.value_or(0);
    }
    set->lanes.push_back(makeLane(catalog, track));
  }
  if (!set) {
    return set;
  }
  const auto comparator =
      std::all_of(set->lanes.begin(), set->lanes.end(), hasBitrate)
      ? lessByBitrate
      : lessBySize;
  std::stable_sort(set->lanes.begin(), set->lanes.end(), comparator);
  return set;
}

struct CatalogReader::Acquisition {
  explicit Acquisition(std::shared_ptr<LaneManagerStatsCallback> stats)
      : stats(std::move(stats)) {}

  bool needsCatalog() const {
    return !closed && !ready.isFulfilled();
  }

  void cancelFetch() {
    if (auto handle = std::exchange(fetch, nullptr)) {
      handle->fetchCancel();
    }
  }

  std::shared_ptr<ManagedSubscription> subscription;
  std::shared_ptr<LaneManagerStatsCallback> stats;
  std::shared_ptr<Publisher::FetchHandle> fetch;
  std::optional<FetchError> error;
  folly::coro::SharedPromise<void> ready;
  folly::CancellationSource cancelled;
  bool opened{false};
  bool closed{false};
};

class CatalogReader::Callback : public ObjectReceiverCallback {
 public:
  explicit Callback(CatalogReader* reader) : reader(reader) {}

  FlowControlState onObject(
      std::optional<TrackAlias> /*trackAlias*/,
      const ObjectHeader& header,
      Payload payload) override {
    if (reader) {
      reader->onCatalog(
          AbsoluteLocation{header.group, header.id}, std::move(payload));
    }
    return FlowControlState::UNBLOCKED;
  }
  void onObjectStatus(
      std::optional<TrackAlias> /*trackAlias*/,
      const ObjectHeader& /*header*/) override {}
  void onEndOfStream() override {}
  void onError(ResetStreamErrorCode /*error*/) override {}
  void onPublishDone(PublishDone done) override {
    if (reader) {
      reader->onSubscriptionDone(done.statusCode);
    }
  }

  CatalogReader* reader;
};

CatalogReader::CatalogReader(
    std::shared_ptr<Publisher> proxy,
    TrackNamespace broadcast,
    std::chrono::milliseconds firstCatalogWait,
    Mode mode,
    std::shared_ptr<LaneManagerStatsCallback> stats,
    bool includePassthroughTracks)
    : proxy_(std::move(proxy)),
      track_{std::move(broadcast), std::string(kCatalogTrackName)},
      callback_(std::make_shared<Callback>(this)),
      acquisition_(std::make_shared<Acquisition>(std::move(stats))),
      firstCatalogWait_(firstCatalogWait),
      mode_(mode),
      includePassthroughTracks_(includePassthroughTracks) {}

CatalogReader::~CatalogReader() {
  close();
}

folly::coro::movable_task<bool> CatalogReader::subscribe(
    RequestID requestID,
    TrackRequestParameters params) {
  auto acquisition = acquisition_;
  const auto wait = firstCatalogWait_;
  if (acquisition->closed) {
    co_return false;
  }
  if (!acquisition->opened) {
    acquisition->opened = true;
    if (mode_ == Mode::ImmutableSnapshot) {
      Fetch fetch(
          requestID, track_, AbsoluteLocation{0, 0}, AbsoluteLocation{0, 1});
      for (const auto& param : params) {
        (void)fetch.params.insertParam(param);
      }
      folly::coro::co_withExecutor(
          co_await folly::coro::co_current_executor,
          folly::coro::co_withCancellation(
              acquisition->cancelled.getToken(),
              fetchSnapshot(proxy_, acquisition, callback_, std::move(fetch))))
          .start();
    } else {
      startSubscription(requestID, params);
    }
  }
  co_await folly::coro::timeout(acquisition->ready.getFuture(), wait);
  co_return !acquisition->closed;
}

void CatalogReader::startSubscription(
    RequestID requestID,
    const TrackRequestParameters& params) {
  auto acquisition = acquisition_;
  auto& executor = *MoQSession::getRequestContext().executor;
  auto request = SubscribeRequest::make(
      track_,
      kDefaultPriority,
      std::nullopt,
      /*forward=*/true,
      LocationFilter::nextObject());
  request.requestID = requestID;
  for (const auto& param : params) {
    (void)request.params.insertParam(param);
  }
  acquisition->subscription = std::make_shared<ManagedSubscription>(
      proxy_,
      std::move(request),
      std::make_shared<ObjectReceiver>(ObjectReceiver::SUBSCRIBE, callback_),
      executor,
      acquisition->stats
          ? acquisition->stats->getCatalogSubscriptionStatsCallback()
          : nullptr);
  folly::coro::co_withExecutor(
      &executor,
      folly::coro::co_withCancellation(
          acquisition->cancelled.getToken(),
          fetchInitialCatalog(acquisition, callback_, requestID)))
      .start();
}

folly::coro::movable_task<void> CatalogReader::fetchInitialCatalog(
    std::shared_ptr<Acquisition> acquisition,
    std::shared_ptr<Callback> callback,
    RequestID requestID) {
  std::chrono::milliseconds retryWindow{0};
  const auto token = acquisition->cancelled.getToken();
  while (acquisition->needsCatalog()) {
    if (acquisition->stats) {
      acquisition->stats->onCatalogFetchAttempt();
    }
    auto fetched = co_await folly::coro::co_awaitTry(
        folly::coro::timeoutNoDiscard(
            fetchInitialCatalogAttempt(acquisition, callback, requestID),
            kCatalogFetchTimeout));
    if (!acquisition->needsCatalog() || token.isCancellationRequested()) {
      co_return;
    }
    acquisition->cancelFetch();
    if (acquisition->stats) {
      acquisition->stats->onCatalogFetchError();
    }
    std::optional<std::chrono::milliseconds> retryInterval;
    if (fetched.hasValue() && fetched->hasError()) {
      const auto& error = fetched->error();
      if (!retryableCatalogFetch(error)) {
        XLOG(WARN) << "[lane_manager] catalog joining FETCH rejected; "
                      "waiting for live catalog: "
                   << error.reasonPhrase;
        co_return;
      }
      XLOG(WARN) << "[lane_manager] catalog joining FETCH failed: "
                 << error.reasonPhrase;
      retryInterval = error.retryInterval;
    } else if (fetched.hasException()) {
      XLOG(WARN) << "[lane_manager] catalog joining FETCH exception: "
                 << fetched.exception().what();
    }
    const auto delay =
        detail::nextSubscriptionRetryDelay(retryWindow, retryInterval);
    XLOG(DBG1) << "[lane_manager] catalog joining FETCH retryDelayMs="
               << delay.count();
    if (acquisition->stats) {
      acquisition->stats->onCatalogFetchRetry();
    }
    auto waited = co_await folly::coro::co_awaitTry(
        detail::waitForSubscriptionRetry(delay));
    if (waited.hasException()) {
      co_return;
    }
  }
}

folly::coro::movable_task<folly::Expected<folly::Unit, FetchError>>
CatalogReader::fetchInitialCatalogAttempt(
    std::shared_ptr<Acquisition> acquisition,
    std::shared_ptr<Callback> callback,
    RequestID requestID) {
  auto fetched = co_await acquisition->subscription->subscribeWithJoiningFetch(
      requestID,
      std::make_shared<ObjectReceiver>(ObjectReceiver::FETCH, callback),
      FetchType::RELATIVE_JOINING);
  if (fetched.hasError()) {
    co_return folly::makeUnexpected(std::move(fetched.error()));
  }
  const auto& token = co_await folly::coro::co_current_cancellation_token;
  if (acquisition->closed || token.isCancellationRequested()) {
    fetched.value()->fetchCancel();
    co_return folly::makeUnexpected(
        FetchError{
            requestID, FetchErrorCode::CANCELLED, "catalog fetch stopped"});
  }
  acquisition->fetch = std::move(fetched.value());
  co_await acquisition->ready.getFuture();
  co_return folly::unit;
}

folly::coro::movable_task<void> CatalogReader::fetchSnapshot(
    std::shared_ptr<Publisher> proxy,
    std::shared_ptr<Acquisition> acquisition,
    std::shared_ptr<Callback> callback,
    Fetch fetch) {
  const auto requestID = fetch.requestID;
  folly::coro::co_withExecutor(
      co_await folly::coro::co_current_executor,
      folly::coro::co_withCancellation(
          acquisition->cancelled.getToken(),
          waitForSnapshot(acquisition, callback, requestID)))
      .start();
  if (acquisition->stats) {
    acquisition->stats->onCatalogFetchAttempt();
  }
  auto fetched = co_await folly::coro::co_awaitTry(proxy->fetch(
      std::move(fetch),
      std::make_shared<ObjectReceiver>(ObjectReceiver::FETCH, callback)));
  if (fetched.hasException()) {
    if (!acquisition->needsCatalog()) {
      co_return;
    }
    XLOG(WARN) << "[lane_manager] catalog snapshot FETCH exception: "
               << fetched.exception().what();
    if (callback->reader) {
      callback->reader->fail(
          FetchError{
              requestID,
              fetched.hasException<folly::FutureTimeout>()
                  ? FetchErrorCode::TIMEOUT
                  : FetchErrorCode::INTERNAL_ERROR,
              fetched.exception().what().toStdString()});
    }
    co_return;
  }
  if (fetched->hasError()) {
    XLOG(ERR) << "[lane_manager] catalog snapshot FETCH failed: "
              << fetched->error().reasonPhrase;
    if (callback->reader) {
      callback->reader->fail(std::move(fetched->error()));
    }
    co_return;
  }
  if (acquisition->closed) {
    fetched->value()->fetchCancel();
    co_return;
  }
  acquisition->fetch = std::move(fetched->value());
}

folly::coro::movable_task<void> CatalogReader::waitForSnapshot(
    std::shared_ptr<Acquisition> acquisition,
    std::shared_ptr<Callback> callback,
    RequestID requestID) {
  auto ready = co_await folly::coro::co_awaitTry(
      folly::coro::timeout(
          acquisition->ready.getFuture(), kCatalogFetchTimeout));
  if (ready.hasException<folly::FutureTimeout>() &&
      acquisition->needsCatalog()) {
    XLOG(WARN) << "[lane_manager] catalog snapshot acquisition timed out";
    if (callback->reader) {
      callback->reader->fail(
          FetchError{
              requestID,
              FetchErrorCode::TIMEOUT,
              "catalog snapshot acquisition timed out"});
    }
  }
}

std::optional<FetchError> CatalogReader::error() const {
  return acquisition_->error;
}

void CatalogReader::fail(FetchError error) {
  if (!acquisition_->needsCatalog()) {
    return;
  }
  if (acquisition_->stats) {
    acquisition_->stats->onCatalogFetchError();
  }
  acquisition_->error = std::move(error);
  close();
}

void CatalogReader::close() {
  auto acquisition = acquisition_;
  acquisition->closed = true;
  callback_->reader = nullptr;
  acquisition->cancelled.requestCancellation();
  if (auto subscription = acquisition->subscription) {
    subscription->unsubscribe();
  }
  acquisition->cancelFetch();
  if (!acquisition->ready.isFulfilled()) {
    acquisition->ready.setValue();
  }
}

void CatalogReader::onSubscriptionDone(PublishDoneStatusCode statusCode) {
  auto acquisition = acquisition_;
  if (!acquisition->subscription || !acquisition->subscription->ended()) {
    return;
  }
  if (acquisition->needsCatalog()) {
    acquisition->error = acquisition->subscription->terminalError();
  }
  auto onTerminal = onTerminal_;
  terminalStatus_ = statusCode;
  acquisition->closed = true;
  callback_->reader = nullptr;
  acquisition->cancelled.requestCancellation();
  acquisition->cancelFetch();
  if (!acquisition->ready.isFulfilled()) {
    acquisition->ready.setValue();
  }
  if (onTerminal) {
    onTerminal(statusCode);
  }
}

void CatalogReader::setUpdateCallback(std::function<void()> onUpdate) {
  onUpdate_ = std::move(onUpdate);
}

void CatalogReader::setTerminalCallback(
    std::function<void(PublishDoneStatusCode)> onTerminal) {
  onTerminal_ = std::move(onTerminal);
}

const SwitchingSet* CatalogReader::switchingSet(Role role) const {
  const auto& set = role == Role::Video ? video_ : audio_;
  return set ? &*set : nullptr;
}

void CatalogReader::reselectMissingCohort(Role role) {
  if (switchingSet(role) || !latestCatalog_) {
    return;
  }
  std::optional<CohortSelection> selection;
  auto replacement = makeSet(
      *latestCatalog_, role == Role::Video ? "video" : "audio", selection);
  if (!replacement) {
    return;
  }
  auto onUpdate = onUpdate_;
  if (role == Role::Video) {
    videoCohort_ = std::move(selection);
    video_ = std::move(replacement);
  } else {
    audioCohort_ = std::move(selection);
    audio_ = std::move(replacement);
  }
  if (video_ && audio_) {
    video_->audioAllowanceBps = audio_->lanes.front().bitrateBps;
  }
  if (onUpdate) {
    onUpdate();
  }
}

void CatalogReader::onCatalog(AbsoluteLocation location, Payload payload) {
  auto acquisition = acquisition_;
  if (!payload ||
      (latestCatalogLocation_ && location <= *latestCatalogLocation_)) {
    return;
  }
  auto catalog = parseCatalog(payload->coalesce());
  if (!catalog) {
    return;
  }
  auto onUpdate = onUpdate_;
  auto video = makeSet(*catalog, "video", videoCohort_);
  auto audio = makeSet(*catalog, "audio", audioCohort_);
  if (video && audio) {
    video->audioAllowanceBps = audio->lanes.front().bitrateBps;
  }
  const bool changed = !equalSet(video_, video) || !equalSet(audio_, audio);
  latestCatalog_ = std::make_shared<const MediaCatalog>(std::move(*catalog));
  latestCatalogLocation_ = location;
  video_ = std::move(video);
  audio_ = std::move(audio);
  if (!acquisition->ready.isFulfilled()) {
    if (acquisition->stats) {
      acquisition->stats->onCatalogReady();
    }
    acquisition->ready.setValue();
  }
  if (changed && onUpdate) {
    onUpdate();
  }
}

} // namespace moxygen::lane_manager
