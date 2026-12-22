/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include "moxygen/Publisher.h"
#include "moxygen/lane_manager/SwitchingSet.h"
#include "moxygen/stats/LaneManagerStats.h"

#include <folly/coro/Task.h>

#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

namespace moxygen {
struct MediaCatalog;
}

namespace moxygen::lane_manager {

enum class Role { Video, Audio };

// Reads a catalog through live updates or one immutable snapshot.
class CatalogReader {
 public:
  enum class Mode { Live, ImmutableSnapshot };

  CatalogReader(
      std::shared_ptr<Publisher> proxy,
      TrackNamespace broadcast,
      std::chrono::milliseconds firstCatalogWait = std::chrono::seconds(5),
      Mode mode = Mode::Live,
      std::shared_ptr<LaneManagerStatsCallback> stats = nullptr,
      bool includePassthroughTracks = false);
  ~CatalogReader();

  CatalogReader(const CatalogReader&) = delete;
  CatalogReader& operator=(const CatalogReader&) = delete;
  CatalogReader(CatalogReader&&) = delete;
  CatalogReader& operator=(CatalogReader&&) = delete;

  // Every call completes once the first catalog is read, or with false when
  // acquisition fails, the request ends, or the reader is closed. Throws
  // folly::FutureTimeout if no catalog arrives within `firstCatalogWait`.
  folly::coro::movable_task<bool> subscribe(
      RequestID requestID,
      TrackRequestParameters params = TrackRequestParameters{
          FrameType::SUBSCRIBE});
  // The acquisition's terminal FETCH error, shared by all callers.
  std::optional<FetchError> error() const;
  void close();
  void setUpdateCallback(std::function<void()> onUpdate);
  void setTerminalCallback(
      std::function<void(PublishDoneStatusCode)> onTerminal);
  std::optional<PublishDoneStatusCode> terminalStatus() const {
    return terminalStatus_;
  }

  // The role's lanes that share its first track's altGroup.
  const SwitchingSet* switchingSet(Role role) const;

  // Requires no established subscription or forwarded data for `role`.
  void reselectMissingCohort(Role role);

 private:
  struct Acquisition;
  class Callback;
  struct CohortSelection {
    std::optional<int32_t> altGroup;
    std::string ungroupedTrack;
  };

  std::optional<SwitchingSet> makeSet(
      const MediaCatalog& catalog,
      std::string_view role,
      std::optional<CohortSelection>& selection) const;
  void startSubscription(
      RequestID requestID,
      const TrackRequestParameters& params);
  static folly::coro::movable_task<void> fetchInitialCatalog(
      std::shared_ptr<Acquisition> acquisition,
      std::shared_ptr<Callback> callback,
      RequestID requestID);
  static folly::coro::movable_task<folly::Expected<folly::Unit, FetchError>>
  fetchInitialCatalogAttempt(
      std::shared_ptr<Acquisition> acquisition,
      std::shared_ptr<Callback> callback,
      RequestID requestID);
  static folly::coro::movable_task<void> fetchSnapshot(
      std::shared_ptr<Publisher> proxy,
      std::shared_ptr<Acquisition> acquisition,
      std::shared_ptr<Callback> callback,
      Fetch fetch);
  static folly::coro::movable_task<void> waitForSnapshot(
      std::shared_ptr<Acquisition> acquisition,
      std::shared_ptr<Callback> callback,
      RequestID requestID);
  void fail(FetchError error);
  void onCatalog(AbsoluteLocation location, Payload payload);
  void onSubscriptionDone(PublishDoneStatusCode statusCode);

  std::shared_ptr<Publisher> proxy_;
  FullTrackName track_;
  std::shared_ptr<Callback> callback_;
  std::shared_ptr<Acquisition> acquisition_;
  std::shared_ptr<const MediaCatalog> latestCatalog_;
  std::optional<CohortSelection> videoCohort_;
  std::optional<CohortSelection> audioCohort_;
  std::optional<SwitchingSet> video_;
  std::optional<SwitchingSet> audio_;
  std::chrono::milliseconds firstCatalogWait_;
  Mode mode_;
  bool includePassthroughTracks_;
  std::function<void()> onUpdate_;
  std::function<void(PublishDoneStatusCode)> onTerminal_;
  std::optional<AbsoluteLocation> latestCatalogLocation_;
  std::optional<PublishDoneStatusCode> terminalStatus_;
};

} // namespace moxygen::lane_manager
