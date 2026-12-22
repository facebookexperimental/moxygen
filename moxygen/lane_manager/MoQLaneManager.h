/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include "moxygen/MoQConsumers.h"
#include "moxygen/Publisher.h"
#include "moxygen/lane_manager/CatalogReader.h"
#include "moxygen/lane_manager/LaneManagerLogging.h"
#include "moxygen/lane_manager/SwitchingPolicy.h"
#include "moxygen/stats/LaneManagerStats.h"

#include <folly/container/F14Map.h>
#include <folly/container/F14Set.h>
#include <folly/coro/Task.h>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

namespace moxygen::lane_manager {

class ManagedSubscription;

enum class InitializationMode { PrependCatalogInit, PassThrough };

struct LaneManagerAbrOptions {
  // Bounds on what a subscription may hold while a switch waits; going over
  // ends the subscription.
  struct HoldLimits {
    size_t bytes{8 * 1024 * 1024};
    size_t subgroups{64};
  };
  HoldLimits holdLimits;
  // Read the catalog once with a FETCH instead of subscribing to it.
  bool immutableCatalog{false};
  bool includePassthroughTracks{false};
  // Drop new source groups and wait indefinitely for a complete target group
  // beyond the group where the switch was planned.
  bool hardSwitching{false};
  // PassThrough leaves initialization to the upstream payload or the client.
  InitializationMode initializationMode{InitializationMode::PrependCatalogInit};
  // Tell the client which lane it is playing (see LaneProperties.h): the
  // SUBSCRIBE_OK names the starting lane and lists the switching set, and the
  // first object of every forwarded subgroup names its lane.
  bool describeLanes{false};
  // Maximum wait for an initial ready lane after acquiring the catalog.
  std::chrono::milliseconds initialLaneWait{std::chrono::seconds(5)};
  // Maximum wait for a replacement once a removed live lane stops serving.
  std::chrono::milliseconds removedLaneWait{std::chrono::seconds(5)};
  // Maximum wait for accepted streams to finish after terminal PUBLISH_DONE.
  std::chrono::milliseconds drainTimeout{std::chrono::seconds(5)};
  std::function<void(const FullTrackName&, const SwitchingSet&)> onStarted;
  std::function<void(const FullTrackName&)> onClosed;
  std::function<void(const FullTrackName&, const SwitchOutcome&)> onOutcome;
  // References are callback-scoped. Observers must not throw or mutate the set.
  std::function<void(const StartupObservation&)> onStartupObserved;
  std::function<void(const SwitchObservation&)> onSwitchObserved;
  std::shared_ptr<LaneManagerStatsCallback> stats;
};

// Serves one client session's virtual tracks for one broadcast, one per role,
// from the broadcast's lanes, which it SUBSCRIBEs through `proxy`. Every lane
// of the role is subscribed, so the policy can switch between them at group
// boundaries. `defaultMaxWait` is the wait for plans that set none.
class MoQLaneManager : public std::enable_shared_from_this<MoQLaneManager> {
 public:
  MoQLaneManager(
      std::shared_ptr<Publisher> proxy,
      TrackNamespace broadcast,
      std::chrono::milliseconds defaultMaxWait,
      LaneManagerAbrOptions abr = {});
  ~MoQLaneManager();

  MoQLaneManager(const MoQLaneManager&) = delete;
  MoQLaneManager& operator=(const MoQLaneManager&) = delete;
  MoQLaneManager(MoQLaneManager&&) = delete;
  MoQLaneManager& operator=(MoQLaneManager&&) = delete;

  // Called on the client session's executor, in its request context.
  folly::coro::movable_task<Publisher::SubscribeResult> subscribe(
      SubscribeRequest request,
      std::shared_ptr<TrackConsumer> client,
      Role role,
      std::shared_ptr<SwitchingPolicy> policy);

  // Serves a joining FETCH on the virtual track from the lane its SUBSCRIBE_OK
  // came from.
  folly::coro::movable_task<Publisher::FetchResult>
  fetch(Fetch fetch, std::shared_ptr<FetchConsumer> client, Role role);

  // The policy's inputs changed: drops the pending switch and asks again.
  void onPolicyChanged(Role role);

 private:
  class LaneConsumer;
  class PendingSubscription;
  class VirtualHandle;
  struct LaneEntry;
  struct SubscriptionSet;

  void recordSwitchOutcome(
      SubscriptionSet& set,
      const SwitchOutcome& outcome,
      std::optional<std::chrono::milliseconds> effectiveMaxWait = std::nullopt,
      const SwitchingSet* preparedLanes = nullptr) const;

  static Publisher::SubscribeResult makeSubscribeError(
      RequestID requestID,
      RequestErrorCode code,
      std::string reason,
      std::optional<std::chrono::milliseconds> retryInterval = std::nullopt);
  bool isCurrent(const SubscriptionSet& set) const;
  bool isAdvertised(Role role, std::string_view name) const;
  static SwitchingSet readyLanes(
      const SubscriptionSet& set,
      const SwitchingSet& lanes);
  static bool liveLaneReady(const SubscriptionSet& set);
  static bool liveTrackEnded(const SubscriptionSet& set);
  static std::optional<SwitchingSet> makeExecutionMetadata(
      const SubscriptionSet& set,
      const SwitchingSet& lanes);
  static SwitchingSet readyReplacementLanes(
      const SubscriptionSet& set,
      const SwitchingSet& lanes,
      const SwitchingSet& execution);
  void adoptBeforeData(
      SubscriptionSet& set,
      const SwitchingSet& lanes,
      const LaneInfo& lane);
  static void finishSelection(SubscriptionSet& set);
  static void onLaneReady(
      std::weak_ptr<MoQLaneManager> manager,
      std::weak_ptr<SubscriptionSet> set,
      std::weak_ptr<LaneEntry> lane);
  static void onLaneFailure(
      std::weak_ptr<MoQLaneManager> manager,
      std::weak_ptr<SubscriptionSet> set,
      std::weak_ptr<LaneEntry> lane,
      const MoQPublishError& error);

  std::shared_ptr<ManagedSubscription> makeSubscription(
      SubscriptionSet& set,
      const std::shared_ptr<LaneEntry>& lane);
  static void onCatalogUpdate(std::weak_ptr<MoQLaneManager> manager);
  static void onCatalogDone(
      std::weak_ptr<MoQLaneManager> manager,
      PublishDoneStatusCode status);
  static void finishCatalogEnd(
      std::shared_ptr<MoQLaneManager> manager,
      std::shared_ptr<SubscriptionSet> set,
      PublishDoneStatusCode status);
  void ensureSubscriptions(SubscriptionSet& set, const SwitchingSet& lanes);

  // Sends, drops or holds a lane's new subgroup.
  folly::Expected<std::shared_ptr<SubgroupConsumer>, MoQPublishError>
  beginSubgroup(
      SubscriptionSet& set,
      const std::shared_ptr<LaneEntry>& lane,
      uint64_t group,
      uint64_t subgroup,
      Priority priority,
      BeginSubgroupOptions options);
  void expireHold(SubscriptionSet& set);
  void updateRemovedLaneWait(SubscriptionSet& set);
  void expireRemovedLaneWait(SubscriptionSet& set);
  folly::Expected<std::shared_ptr<SubgroupConsumer>, MoQPublishError>
  forwardSubgroup(
      SubscriptionSet& set,
      const std::shared_ptr<LaneEntry>& lane,
      std::shared_ptr<const folly::IOBuf> init,
      uint64_t group,
      uint64_t subgroup,
      Priority priority,
      BeginSubgroupOptions options);
  folly::Expected<folly::Unit, MoQPublishError> drain(
      SubscriptionSet& set,
      PublishDone pubDone);
  void finishDrain(SubscriptionSet& set);
  void expireDrain(SubscriptionSet& set);
  // Ends `set` with PUBLISH_DONE, after the current callback returns.
  void fail(SubscriptionSet& set, const MoQPublishError& error);
  void laneUnavailable(
      SubscriptionSet& set,
      const std::shared_ptr<LaneEntry>& lane);
  void laneEnded(SubscriptionSet& set, const std::shared_ptr<LaneEntry>& lane);
  // Ends `set` if it is still its role's; the lanes are UNSUBSCRIBEd.
  void unsubscribe(const SubscriptionSet& set);
  void close(SubscriptionSet& set);
  void applyOutcomes(SubscriptionSet& set);
  void notify(SubscriptionSet& set, const SwitchOutcome& outcome);
  bool prepareSwitch(
      SubscriptionSet& set,
      const SwitchingSet& lanes,
      const SwitchPlan& plan,
      Clock::time_point now);
  // Normally asks once per live group; catalog and lane-readiness changes can
  // reconsider the current group.
  void select(SubscriptionSet& set);

  std::shared_ptr<Publisher> proxy_;
  TrackNamespace broadcast_;
  std::chrono::milliseconds defaultMaxWait_;
  LaneManagerAbrOptions abr_;
  CatalogReader catalog_;
  uint64_t catalogEpoch_{0};
  folly::F14FastSet<std::string> endedLanes_;
  folly::F14FastMap<Role, std::shared_ptr<SubscriptionSet>> sets_;
};

} // namespace moxygen::lane_manager
