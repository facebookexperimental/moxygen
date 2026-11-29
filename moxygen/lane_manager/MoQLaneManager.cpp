/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "moxygen/lane_manager/MoQLaneManager.h"

#include "moxygen/MoQFilters.h"
#include "moxygen/MoQSession.h"
#include "moxygen/events/MoQExecutor.h"
#include "moxygen/lane_manager/ManagedSubscription.h"
#include "moxygen/lane_manager/SwitchExecutor.h"

#include <folly/CancellationToken.h>
#include <folly/Function.h>
#include <folly/ScopeGuard.h>
#include <folly/coro/Collect.h>
#include <folly/coro/SharedPromise.h>
#include <folly/coro/Timeout.h>
#include <folly/futures/Future.h>
#include <folly/io/async/Request.h>
#include <folly/logging/xlog.h>

#include <algorithm>
#include <functional>
#include <string_view>
#include <tuple>
#include <vector>

namespace moxygen::lane_manager {

namespace {

void addInit(
    Extensions& extensions,
    std::shared_ptr<const folly::IOBuf>& init) {
  if (init) {
    extensions.insertMutableExtension(
        Extension{kInitPropertyType, init->clone()});
    init.reset();
  }
}

const folly::RequestToken kMoQSessionToken{"moq_session"};
constexpr auto kJoiningFetchWait = std::chrono::seconds(5);

// Puts the lane's init on the subgroup's first object.
class InitSubgroupConsumer : public SubgroupConsumerFilter {
 public:
  InitSubgroupConsumer(
      std::shared_ptr<SubgroupConsumer> downstream,
      std::shared_ptr<const folly::IOBuf> init)
      : SubgroupConsumerFilter(std::move(downstream)), init_(std::move(init)) {}

  folly::Expected<folly::Unit, MoQPublishError> object(
      uint64_t objectID,
      Payload payload,
      Extensions extensions,
      bool finSubgroup) override {
    addInit(extensions, init_);
    return downstream_->object(
        objectID, std::move(payload), std::move(extensions), finSubgroup);
  }

  folly::Expected<folly::Unit, MoQPublishError> beginObject(
      uint64_t objectID,
      uint64_t length,
      Payload initialPayload,
      Extensions extensions) override {
    addInit(extensions, init_);
    return downstream_->beginObject(
        objectID, length, std::move(initialPayload), std::move(extensions));
  }

 private:
  std::shared_ptr<const folly::IOBuf> init_;
};

// Opens the subgroup on the client; `init`, if set, goes on its first object.
folly::Expected<std::shared_ptr<SubgroupConsumer>, MoQPublishError>
openSubgroup(
    TrackConsumer& client,
    std::shared_ptr<const folly::IOBuf>& init,
    uint64_t group,
    uint64_t subgroup,
    Priority priority,
    BeginSubgroupOptions options) {
  options.includeExtensions = true;
  auto consumer = client.beginSubgroup(group, subgroup, priority, options);
  if (consumer.hasError() || !init) {
    return consumer;
  }
  return std::make_shared<InitSubgroupConsumer>(
      std::move(consumer.value()), std::exchange(init, nullptr));
}

// Keeps a subgroup's calls until release() sends them on or drops them. What
// it keeps counts against its subscription's byte budget; going over it, or a
// failed send, is reported to `failure`.
class HeldSubgroup : public SubgroupConsumer {
 public:
  struct Budget {
    size_t limit{0};
    size_t bytes{0};
    bool closed{false}; // the subscription ended
  };
  using Failure = std::function<void(const MoQPublishError&)>;

  HeldSubgroup(
      folly::CancellationToken stopToken,
      std::shared_ptr<Budget> budget,
      Failure failure)
      : stopToken_(std::move(stopToken)),
        budget_(std::move(budget)),
        failure_(std::move(failure)) {}

  HeldSubgroup(const HeldSubgroup&) = delete;
  HeldSubgroup& operator=(const HeldSubgroup&) = delete;
  HeldSubgroup(HeldSubgroup&&) = delete;
  HeldSubgroup& operator=(HeldSubgroup&&) = delete;

  ~HeldSubgroup() override {
    budget_->bytes -= bytes_;
  }

  // Replays what was kept to `downstream`, then forwards; null drops it all.
  void release(std::shared_ptr<SubgroupConsumer> downstream) {
    released_ = true;
    if (error_ || stopToken_.isCancellationRequested() || budget_->closed) {
      downstream.reset();
    }
    downstream_ = std::move(downstream);
    budget_->bytes -= std::exchange(bytes_, 0);
    for (auto& op : std::exchange(ops_, {})) {
      if (stopToken_.isCancellationRequested() || budget_->closed) {
        downstream_.reset();
        break;
      }
      auto target = downstream_;
      if (!target) {
        break;
      }
      if (auto result = op(*target); result.hasError()) {
        fail(result.error());
      }
    }
    if (stopToken_.isCancellationRequested() || budget_->closed) {
      downstream_.reset();
    }
  }

  folly::Expected<folly::Unit, MoQPublishError> object(
      uint64_t objectID,
      Payload payload,
      Extensions extensions,
      bool finSubgroup) override {
    const auto bytes = sizeOf(payload, extensions);
    return apply(
        [objectID,
         payload = std::move(payload),
         extensions = std::move(extensions),
         finSubgroup](SubgroupConsumer& consumer) mutable {
          return consumer.object(
              objectID, std::move(payload), std::move(extensions), finSubgroup);
        },
        bytes);
  }

  void checkpoint() override {
    (void)apply([](SubgroupConsumer& consumer) {
      consumer.checkpoint();
      return folly::Expected<folly::Unit, MoQPublishError>(folly::unit);
    });
  }

  folly::Expected<folly::Unit, MoQPublishError> beginObject(
      uint64_t objectID,
      uint64_t length,
      Payload initialPayload,
      Extensions extensions) override {
    const auto bytes = sizeOf(initialPayload, extensions);
    return apply(
        [objectID,
         length,
         payload = std::move(initialPayload),
         extensions =
             std::move(extensions)](SubgroupConsumer& consumer) mutable {
          return consumer.beginObject(
              objectID, length, std::move(payload), std::move(extensions));
        },
        bytes);
  }

  folly::Expected<ObjectPublishStatus, MoQPublishError> objectPayload(
      Payload payload,
      bool finSubgroup) override {
    if (auto downstream = downstream_; downstream && !error_ &&
        !stopToken_.isCancellationRequested() && !budget_->closed) {
      auto result = downstream->objectPayload(std::move(payload), finSubgroup);
      if (result.hasError()) {
        fail(result.error());
      }
      return result;
    }
    const auto bytes = sizeOf(payload, {});
    auto result = apply(
        [payload = std::move(payload),
         finSubgroup](SubgroupConsumer& consumer) mutable {
          return consumer.objectPayload(std::move(payload), finSubgroup)
              .then([](ObjectPublishStatus) { return folly::unit; });
        },
        bytes);
    if (result.hasError()) {
      return folly::makeUnexpected(result.error());
    }
    return ObjectPublishStatus::IN_PROGRESS;
  }

  folly::Expected<folly::Unit, MoQPublishError> endOfGroup(
      uint64_t endOfGroupObjectID) override {
    return apply([endOfGroupObjectID](SubgroupConsumer& consumer) {
      return consumer.endOfGroup(endOfGroupObjectID);
    });
  }

  folly::Expected<folly::Unit, MoQPublishError> endOfTrackAndGroup(
      uint64_t endOfTrackObjectID) override {
    return apply([endOfTrackObjectID](SubgroupConsumer& consumer) {
      return consumer.endOfTrackAndGroup(endOfTrackObjectID);
    });
  }

  folly::Expected<folly::Unit, MoQPublishError> endOfSubgroup() override {
    return apply(
        [](SubgroupConsumer& consumer) { return consumer.endOfSubgroup(); });
  }

  void reset(ResetStreamErrorCode error) override {
    (void)apply([error](SubgroupConsumer& consumer) {
      consumer.reset(error);
      return folly::Expected<folly::Unit, MoQPublishError>(folly::unit);
    });
  }

 private:
  using Op = folly::Function<folly::Expected<folly::Unit, MoQPublishError>(
      SubgroupConsumer&)>;

  // Bytes a kept call is charged: its payload and properties plus a fixed
  // allowance for the call itself.
  static constexpr size_t kCallBytes = 64;

  static size_t sizeOf(const Payload& payload, const Extensions& extensions) {
    size_t bytes =
        kCallBytes + (payload ? payload->computeChainDataLength() : 0);
    for (const auto* entries :
         {&extensions.getMutableExtensions(),
          &extensions.getImmutableExtensions()}) {
      for (const auto& extension : *entries) {
        bytes += sizeof(Extension) +
            (extension.arrayValue
                 ? extension.arrayValue->computeChainDataLength()
                 : 0);
      }
    }
    return bytes;
  }

  folly::Expected<folly::Unit, MoQPublishError> fail(MoQPublishError error) {
    if (stopToken_.isCancellationRequested()) {
      return folly::unit;
    }
    if (!error_) {
      error_ = std::move(error);
      ops_.clear();
      budget_->bytes -= std::exchange(bytes_, 0);
      if (auto downstream = std::exchange(downstream_, nullptr)) {
        downstream->reset(ResetStreamErrorCode::CANCELLED);
      }
      failure_(*error_);
    }
    return folly::makeUnexpected(*error_);
  }

  folly::Expected<folly::Unit, MoQPublishError> apply(
      Op op,
      size_t bytes = kCallBytes) {
    if (error_) {
      return folly::makeUnexpected(*error_);
    }
    if (stopToken_.isCancellationRequested()) {
      downstream_.reset();
      return folly::unit;
    }
    if (budget_->closed) {
      downstream_.reset();
      return folly::makeUnexpected(
          MoQPublishError{MoQPublishError::CANCELLED, "unsubscribed"});
    }
    if (auto downstream = downstream_) {
      auto result = op(*downstream);
      return result.hasError() ? fail(result.error()) : result;
    }
    if (released_) {
      return folly::unit;
    }
    if (bytes > budget_->limit - budget_->bytes) {
      return fail(
          MoQPublishError{
              MoQPublishError::TOO_FAR_BEHIND, "switch hold budget exhausted"});
    }
    ops_.push_back(std::move(op));
    bytes_ += bytes;
    budget_->bytes += bytes;
    return folly::unit;
  }

  folly::CancellationToken stopToken_;
  std::vector<Op> ops_;
  std::shared_ptr<SubgroupConsumer> downstream_;
  std::shared_ptr<Budget> budget_;
  Failure failure_;
  std::optional<MoQPublishError> error_;
  size_t bytes_{0};
  bool released_{false};
};

// Runs `onExpired` when the timeout fires; cancelling does not run it.
class Timer : public quic::QuicTimerCallback {
 public:
  explicit Timer(folly::Function<void()> onExpired)
      : onExpired_(std::move(onExpired)) {}

  void timeoutExpired() noexcept override {
    onExpired_();
  }

  void callbackCanceled() noexcept override {}

 private:
  folly::Function<void()> onExpired_;
};

// Puts the lane's init on the FETCH's first object.
class InitFetchConsumer : public FetchConsumer {
 public:
  InitFetchConsumer(
      std::shared_ptr<FetchConsumer> downstream,
      std::shared_ptr<const folly::IOBuf> init)
      : downstream_(std::move(downstream)), init_(std::move(init)) {}

  folly::Expected<folly::Unit, MoQPublishError> object(
      uint64_t groupID,
      uint64_t subgroupID,
      uint64_t objectID,
      Payload payload,
      Extensions extensions,
      bool finFetch,
      bool forwardingPreferenceIsDatagram) override {
    addInit(extensions, init_);
    return downstream_->object(
        groupID,
        subgroupID,
        objectID,
        std::move(payload),
        std::move(extensions),
        finFetch,
        forwardingPreferenceIsDatagram);
  }
  void checkpoint() override {
    downstream_->checkpoint();
  }
  folly::Expected<folly::Unit, MoQPublishError> beginObject(
      uint64_t groupID,
      uint64_t subgroupID,
      uint64_t objectID,
      uint64_t length,
      Payload initialPayload,
      Extensions extensions) override {
    addInit(extensions, init_);
    return downstream_->beginObject(
        groupID,
        subgroupID,
        objectID,
        length,
        std::move(initialPayload),
        std::move(extensions));
  }
  folly::Expected<ObjectPublishStatus, MoQPublishError> objectPayload(
      Payload payload,
      bool finSubgroup) override {
    return downstream_->objectPayload(std::move(payload), finSubgroup);
  }
  folly::Expected<folly::Unit, MoQPublishError> endOfGroup(
      uint64_t groupID,
      uint64_t subgroupID,
      uint64_t objectID,
      bool finFetch) override {
    return downstream_->endOfGroup(groupID, subgroupID, objectID, finFetch);
  }
  folly::Expected<folly::Unit, MoQPublishError> endOfTrackAndGroup(
      uint64_t groupID,
      uint64_t subgroupID,
      uint64_t objectID) override {
    return downstream_->endOfTrackAndGroup(groupID, subgroupID, objectID);
  }
  folly::Expected<folly::Unit, MoQPublishError> endOfFetch() override {
    return downstream_->endOfFetch();
  }
  void reset(ResetStreamErrorCode error) override {
    downstream_->reset(error);
  }
  void goaway(Goaway goaway) override {
    downstream_->goaway(std::move(goaway));
  }
  folly::Expected<folly::SemiFuture<uint64_t>, MoQPublishError>
  awaitReadyToConsume() override {
    return downstream_->awaitReadyToConsume();
  }
  folly::Expected<folly::Unit, MoQPublishError> endOfUnknownRange(
      uint64_t groupID,
      uint64_t objectID,
      bool finFetch) override {
    return downstream_->endOfUnknownRange(groupID, objectID, finFetch);
  }

 private:
  std::shared_ptr<FetchConsumer> downstream_;
  std::shared_ptr<const folly::IOBuf> init_;
};

} // namespace

struct MoQLaneManager::SubscriptionSet
    : public std::enable_shared_from_this<SubscriptionSet> {
  struct Held {
    uint64_t subgroup;
    Priority priority;
    BeginSubgroupOptions options;
    std::shared_ptr<HeldSubgroup> consumer;
  };

  SubscriptionSet(
      std::weak_ptr<MoQLaneManager> manager,
      Role role,
      SubscribeRequest request,
      std::shared_ptr<TrackConsumer> client,
      std::shared_ptr<SwitchingPolicy> policy,
      MoQExecutor& executor)
      : role(role),
        request(std::move(request)),
        client(std::move(client)),
        policy(std::move(policy)),
        executor(executor),
        downstreamSession(MoQSession::getRequestSession()),
        holdTimer([this, manager = std::move(manager)] {
          // The replay can drop the client's handle, and with it this set.
          auto self = shared_from_this();
          if (auto locked = manager.lock()) {
            locked->expireHold(*this);
          }
        }) {}

  Role role;
  SubscribeRequest request;
  std::shared_ptr<TrackConsumer> client;
  std::shared_ptr<SwitchingPolicy> policy;
  MoQExecutor& executor;
  folly::CancellationSource stopSource;
  std::weak_ptr<MoQSession> downstreamSession;
  RequestID requestID{0};
  // The virtual track, set once its SUBSCRIBE succeeds.
  std::optional<FullTrackName> track;
  std::shared_ptr<HeldSubgroup::Budget> holdBudget{
      std::make_shared<HeldSubgroup::Budget>()};
  bool failed{false};
  bool closed{false};
  std::string lane; // the one the virtual SUBSCRIBE_OK came from
  std::shared_ptr<const folly::IOBuf> initialInit;
  folly::coro::SharedPromise<void> initialLaneResolved;
  // All requested lanes; only ready ones are offered to the policy.
  folly::F14FastMap<
      FullTrackName,
      std::shared_ptr<ManagedSubscription>,
      FullTrackName::hash>
      laneSubs;
  std::optional<SwitchExecutor> switcher;
  // Goes on the live lane's next object.
  std::shared_ptr<const folly::IOBuf> init;
  std::vector<Held> held; // the held group's subgroups
  Timer holdTimer;
  CurrentLaneState currentLaneState{CurrentLaneState::Available};
  bool selecting{false};
  std::optional<uint64_t> liveGroup; // the last group sent from the live lane
  std::optional<uint64_t> selectedGroup; // the last group select() ran for
};

class MoQLaneManager::PendingSubscription {
 public:
  PendingSubscription(
      MoQLaneManager& manager,
      std::shared_ptr<SubscriptionSet> set)
      : manager_(manager), set_(std::move(set)) {}

  ~PendingSubscription() {
    resolveInitialLane();
    if (!committed_) {
      manager_.unsubscribe(*set_);
    }
  }

  PendingSubscription(const PendingSubscription&) = delete;
  PendingSubscription& operator=(const PendingSubscription&) = delete;
  PendingSubscription(PendingSubscription&&) = delete;
  PendingSubscription& operator=(PendingSubscription&&) = delete;

  void commit(
      std::string lane,
      std::shared_ptr<const folly::IOBuf> initialInit) {
    set_->lane = std::move(lane);
    if (!manager_.abr_.initializationFromCatalog) {
      set_->initialInit = std::move(initialInit);
    }
    set_->track = set_->request.fullTrackName;
    committed_ = true;
    resolveInitialLane();
  }

 private:
  void resolveInitialLane() {
    if (!set_->initialLaneResolved.isFulfilled()) {
      set_->initialLaneResolved.setValue();
    }
  }

  MoQLaneManager& manager_;
  std::shared_ptr<SubscriptionSet> set_;
  bool committed_{false};
};

// Like MoQProxy's handles, dropping one unsubscribes.
class MoQLaneManager::VirtualHandle : public Publisher::SubscriptionHandle {
 public:
  VirtualHandle(
      std::shared_ptr<MoQLaneManager> manager,
      std::weak_ptr<SubscriptionSet> set,
      SubscribeOk ok)
      : SubscriptionHandle(std::move(ok)),
        manager_(std::move(manager)),
        set_(std::move(set)) {}

  ~VirtualHandle() override {
    unsubscribe();
  }

  VirtualHandle(const VirtualHandle&) = delete;
  VirtualHandle& operator=(const VirtualHandle&) = delete;
  VirtualHandle(VirtualHandle&&) = delete;
  VirtualHandle& operator=(VirtualHandle&&) = delete;

  void unsubscribe() override {
    auto manager = std::exchange(manager_, nullptr);
    if (auto set = set_.lock(); manager && set) {
      manager->unsubscribe(*set);
    }
  }

  folly::coro::Task<RequestUpdateResult> requestUpdate(
      RequestUpdate update) override {
    co_return folly::makeUnexpected(
        RequestError{update.requestID, RequestErrorCode::NOT_SUPPORTED, ""});
  }

 private:
  std::shared_ptr<MoQLaneManager> manager_;
  std::weak_ptr<SubscriptionSet> set_;
};

// Feeds a lane to its subscription set. The client keeps the virtual track's
// alias.
class MoQLaneManager::LaneConsumer : public TrackConsumerFilter {
 public:
  LaneConsumer(
      std::weak_ptr<MoQLaneManager> manager,
      const std::shared_ptr<SubscriptionSet>& set,
      FullTrackName lane)
      : TrackConsumerFilter(set->client),
        manager_(std::move(manager)),
        set_(set),
        lane_(std::move(lane)) {}

  folly::Expected<folly::Unit, MoQPublishError> setTrackAlias(
      TrackAlias /*alias*/) override {
    return folly::unit;
  }

  folly::Expected<std::shared_ptr<SubgroupConsumer>, MoQPublishError>
  beginSubgroup(
      uint64_t groupID,
      uint64_t subgroupID,
      Priority priority,
      BeginSubgroupOptions options) override {
    auto manager = manager_.lock();
    auto set = set_.lock();
    if (!manager || !set) {
      return folly::makeUnexpected(
          MoQPublishError(MoQPublishError::CANCELLED, "unsubscribed"));
    }
    auto subgroup = manager->beginSubgroup(
        *set, lane_.trackName, groupID, subgroupID, priority, options);
    manager->select(*set);
    return subgroup;
  }

  // Switching works on subgroup streams only.
  folly::Expected<folly::Unit, MoQPublishError> objectStream(
      const ObjectHeader& /*header*/,
      Payload /*payload*/,
      bool /*lastInGroup*/) override {
    return folly::makeUnexpected(
        MoQPublishError{
            MoQPublishError::MALFORMED_TRACK, "lanes need subgroup streams"});
  }

  folly::Expected<folly::Unit, MoQPublishError> datagram(
      const ObjectHeader& /*header*/,
      Payload /*payload*/,
      bool /*lastInGroup*/) override {
    return folly::makeUnexpected(
        MoQPublishError{
            MoQPublishError::MALFORMED_TRACK, "lanes need subgroup streams"});
  }

  folly::Expected<folly::Unit, MoQPublishError> publishDone(
      PublishDone pubDone) override {
    // The client may drop the last handle, and with it the manager, inside
    // publishDone().
    auto manager = manager_.lock();
    auto set = set_.lock();
    if (!manager || !set || !manager->isCurrent(*set) || set->closed ||
        set->failed) {
      return folly::unit;
    }
    auto subscription = set->laneSubs.find(lane_);
    if (subscription == set->laneSubs.end()) {
      return folly::unit;
    }
    if (set->lane.empty()) {
      return folly::unit;
    }
    if (!subscription->second->ended()) {
      manager->laneUnavailable(*set, lane_.trackName);
      return folly::unit;
    }
    const bool live = lane_.trackName == set->switcher->liveLane();
    if (!live || pubDone.statusCode != PublishDoneStatusCode::TRACK_ENDED) {
      manager->laneUnavailable(*set, lane_.trackName);
      if (set->closed || set->failed ||
          std::any_of(
              set->laneSubs.begin(),
              set->laneSubs.end(),
              [](const auto& entry) {
                return !entry.second->ended() &&
                    entry.second->state() !=
                    ManagedSubscription::State::Stopped;
              })) {
        return folly::unit;
      }
    }
    if (set->switcher->deadline()) {
      set->switcher->cancel(Clock::now()); // the held group goes out first
      manager->applyOutcomes(*set);
    }
    if (!manager->isCurrent(*set) || set->closed || set->failed) {
      return folly::unit;
    }
    auto result = downstream_->publishDone(std::move(pubDone));
    manager->unsubscribe(*set);
    return result;
  }

 private:
  std::weak_ptr<MoQLaneManager> manager_;
  std::weak_ptr<SubscriptionSet> set_;
  FullTrackName lane_;
};

MoQLaneManager::MoQLaneManager(
    std::shared_ptr<Publisher> proxy,
    TrackNamespace broadcast,
    std::chrono::milliseconds defaultMaxWait,
    LaneManagerAbrOptions abr)
    : proxy_(std::move(proxy)),
      broadcast_(std::move(broadcast)),
      defaultMaxWait_(defaultMaxWait),
      abr_(std::move(abr)),
      catalog_(
          proxy_,
          broadcast_,
          std::chrono::seconds(5),
          abr_.immutableCatalog ? CatalogReader::Mode::ImmutableSnapshot
                                : CatalogReader::Mode::Live) {
  catalog_.setUpdateCallback(
      std::bind_front(&MoQLaneManager::onCatalogUpdate, this));
}

void MoQLaneManager::onCatalogUpdate() {
  for (auto& [role, set] : sets_) {
    if (!set->switcher) {
      continue;
    }
    set->selectedGroup.reset();
    const auto* lanes = catalog_.switchingSet(role);
    for (const auto& [name, subscription] : set->laneSubs) {
      if (!lanes || !lanes->find(name.trackName)) {
        XLOG(DBG1) << "[lane_manager] " << broadcast_.describe()
                   << " catalogRemovedStillTracked=" << name
                   << " ready=" << subscription->ready()
                   << " ended=" << subscription->ended();
      }
    }
    if (lanes) {
      ensureSubscriptions(*set, *lanes);
    }
  }
}

MoQLaneManager::~MoQLaneManager() {
  while (!sets_.empty()) {
    auto set = sets_.begin()->second;
    unsubscribe(*set);
  }
}

folly::coro::Task<Publisher::SubscribeResult> MoQLaneManager::subscribe(
    SubscribeRequest request,
    std::shared_ptr<TrackConsumer> client,
    Role role,
    std::shared_ptr<SwitchingPolicy> policy) {
  auto self = shared_from_this();
  if (auto error = catalog_.error()) {
    error->requestID = request.requestID;
    co_return folly::makeUnexpected(std::move(*error));
  }
  auto [it, inserted] = sets_.try_emplace(role);
  if (!inserted) {
    co_return makeSubscribeError(
        request.requestID, RequestErrorCode::DUPLICATE_SUBSCRIPTION, "");
  }
  auto set = std::make_shared<SubscriptionSet>(
      self,
      role,
      request,
      client,
      std::move(policy),
      *MoQSession::getRequestContext().executor);
  set->requestID = request.requestID;
  set->holdBudget->limit = abr_.holdLimits.bytes;
  it->second = set;
  PendingSubscription pending(*this, set);
  if (!set->policy) {
    co_return makeSubscribeError(
        request.requestID,
        RequestErrorCode::NOT_SUPPORTED,
        "no switching policy");
  }
  auto catalog =
      co_await folly::coro::co_awaitTry(catalog_.subscribe(request.requestID));
  if (catalog.hasException<folly::FutureTimeout>()) {
    SubscribeError error{
        request.requestID, RequestErrorCode::TIMEOUT, "no catalog yet"};
    error.retryInterval = std::chrono::milliseconds(1); // retry any time
    co_return folly::makeUnexpected(std::move(error));
  }
  if (!catalog.value()) {
    if (auto error = catalog_.error()) {
      error->requestID = request.requestID;
      co_return folly::makeUnexpected(std::move(*error));
    }
    co_return makeSubscribeError(
        request.requestID, RequestErrorCode::DOES_NOT_EXIST, "no catalog");
  }
  const auto* lanes = catalog_.switchingSet(role);
  if (!lanes) {
    co_return makeSubscribeError(
        request.requestID, RequestErrorCode::DOES_NOT_EXIST, "no lanes");
  }
  const TrackAlias alias{request.requestID.value};
  if (client->setTrackAlias(alias).hasError()) {
    co_return makeSubscribeError(
        request.requestID, RequestErrorCode::INTERNAL_ERROR, "track alias");
  }

  auto candidates = *lanes;
  auto preferred = set->policy->initialLane(candidates);
  const auto* preferredInfo = candidates.find(preferred);
  if (!preferredInfo) {
    preferredInfo = &candidates.lanes.front();
    preferred = preferredInfo->trackName;
  }
  set->switcher.emplace(preferred, defaultMaxWait_);
  if (!abr_.initializationFromCatalog) {
    set->init = preferredInfo->init;
  }
  for (const auto& candidate : candidates.lanes) {
    auto subscription = makeSubscription(*set, candidate.trackName);
    if (!subscription) {
      co_return makeSubscribeError(
          request.requestID, RequestErrorCode::INTERNAL_ERROR, "ended");
    }
    set->laneSubs.emplace(
        FullTrackName{broadcast_, candidate.trackName},
        std::move(subscription));
  }

  const auto initialDeadline = Clock::now() + abr_.initialLaneWait;
  std::string reason;
  while (true) {
    if (!isCurrent(*set) || set->closed || set->failed) {
      co_return makeSubscribeError(
          request.requestID, RequestErrorCode::INTERNAL_ERROR, "ended");
    }
    if (Clock::now() >= initialDeadline) {
      co_return makeSubscribeError(
          request.requestID, RequestErrorCode::TIMEOUT, "no lane became ready");
    }
    auto ready = readyLanes(*set, candidates);
    if (set->liveGroup) {
      if (const auto* live = ready.find(set->switcher->liveLane())) {
        const auto actual = *live;
        ready.lanes = {actual};
      } else {
        std::erase_if(ready.lanes, [&](const LaneInfo& candidate) {
          return !set->switcher->canSwitch(candidates, candidate.trackName);
        });
      }
    }
    if (!ready.lanes.empty()) {
      auto lane = set->policy->initialLane(ready);
      const auto* info = ready.find(lane);
      if (!info) {
        info = &ready.lanes.front();
        lane = info->trackName;
      }
      auto subscribed =
          co_await set->laneSubs.at(FullTrackName{broadcast_, lane})
              ->subscribe();
      if (!isCurrent(*set) || set->closed || set->failed) {
        co_return makeSubscribeError(
            request.requestID, RequestErrorCode::INTERNAL_ERROR, "ended");
      }
      if (subscribed.hasError()) {
        reason = subscribed.error().reasonPhrase;
        continue;
      }
      if (!set->liveGroup) {
        set->switcher.emplace(lane, defaultMaxWait_);
        set->init = nullptr;
        if (!abr_.initializationFromCatalog) {
          set->init = info->init;
        }
      } else if (set->switcher->liveLane() != lane) {
        const auto live = set->laneSubs.find(
            FullTrackName{broadcast_, set->switcher->liveLane()});
        if (live != set->laneSubs.end() && live->second->ready()) {
          continue;
        }
        const auto source = set->switcher->liveLane();
        set->switcher->cancel(Clock::now());
        applyOutcomes(*set);
        if (!isCurrent(*set) || set->closed || set->failed) {
          co_return makeSubscribeError(
              request.requestID, RequestErrorCode::INTERNAL_ERROR, "ended");
        }
        if (set->switcher->liveLane() != source ||
            !set->laneSubs.at(FullTrackName{broadcast_, lane})->ready()) {
          continue;
        }
        SwitchPlan plan;
        plan.targetLane = lane;
        if (!set->switcher->plan(candidates, plan, *set->liveGroup)) {
          continue;
        }
        notify(
            *set,
            SwitchOutcome{
                SwitchOutcome::Kind::Prepared,
                source,
                lane,
                *set->liveGroup,
                Clock::now()});
        if (!isCurrent(*set) || set->closed || set->failed) {
          co_return makeSubscribeError(
              request.requestID, RequestErrorCode::INTERNAL_ERROR, "ended");
        }
      }
      if (!set->laneSubs.at(FullTrackName{broadcast_, lane})->ready()) {
        continue;
      }
      XLOG(DBG1) << "[lane_manager] " << broadcast_.describe() << " starts on "
                 << lane;
      const auto& laneOk = subscribed.value();
      SubscribeOk ok;
      ok.requestID = request.requestID;
      ok.trackAlias = alias;
      ok.expires = laneOk.expires;
      ok.groupOrder = laneOk.groupOrder;
      ok.largest = laneOk.largest;
      ok.extensions = laneOk.extensions;
      auto handle = std::make_shared<VirtualHandle>(self, set, std::move(ok));
      pending.commit(std::move(lane), info->init);
      if (abr_.onStarted) {
        abr_.onStarted(*set->track, candidates);
      }
      if (!isCurrent(*set) || set->closed || set->failed) {
        co_return makeSubscribeError(
            request.requestID, RequestErrorCode::INTERNAL_ERROR, "ended");
      }
      co_return handle;
    }
    std::vector<folly::coro::Task<ManagedSubscription::SubscribeResult>> waits;
    for (const auto& candidate : candidates.lanes) {
      if (set->liveGroup && candidate.trackName != set->switcher->liveLane() &&
          !set->switcher->canSwitch(candidates, candidate.trackName)) {
        continue;
      }
      auto subscription =
          set->laneSubs.at(FullTrackName{broadcast_, candidate.trackName});
      if (!subscription->ready() && !subscription->ended() &&
          subscription->state() != ManagedSubscription::State::Stopped) {
        waits.push_back(subscription->subscribe());
      }
    }
    if (waits.empty()) {
      co_return makeSubscribeError(
          request.requestID,
          RequestErrorCode::INTERNAL_ERROR,
          std::move(reason));
    }
    auto waited = co_await folly::coro::co_awaitTry(
        folly::coro::timeout(
            folly::coro::collectAnyRange(std::move(waits)),
            std::chrono::ceil<std::chrono::milliseconds>(
                initialDeadline - Clock::now())));
    if (waited.hasException<folly::FutureTimeout>()) {
      co_return makeSubscribeError(
          request.requestID, RequestErrorCode::TIMEOUT, "no lane became ready");
    }
    auto collected = std::move(waited).value();
    auto next = std::move(collected.second);
    if (next.hasException()) {
      if (next.hasException<folly::OperationCancelled>()) {
        co_yield folly::coro::co_error(std::move(next).exception());
      }
      reason = next.exception().what().toStdString();
      continue;
    }
    if (next->hasError()) {
      reason = next->error().reasonPhrase;
    }
  }
}

Publisher::SubscribeResult MoQLaneManager::makeSubscribeError(
    RequestID requestID,
    RequestErrorCode code,
    std::string reason) {
  return folly::makeUnexpected(
      SubscribeError{requestID, code, std::move(reason)});
}

bool MoQLaneManager::isCurrent(const SubscriptionSet& set) const {
  auto found = sets_.find(set.role);
  return found != sets_.end() && found->second.get() == &set;
}

SwitchingSet MoQLaneManager::readyLanes(
    const SubscriptionSet& set,
    const SwitchingSet& lanes) const {
  auto ready = lanes;
  ready.lanes.clear();
  for (const auto& lane : lanes.lanes) {
    const auto subscription =
        set.laneSubs.find(FullTrackName{broadcast_, lane.trackName});
    if (subscription != set.laneSubs.end() && subscription->second->ready()) {
      ready.lanes.push_back(lane);
    }
  }
  return ready;
}

bool MoQLaneManager::liveLaneReady(const SubscriptionSet& set) {
  const auto live =
      set.laneSubs.find(FullTrackName{broadcast_, set.switcher->liveLane()});
  return live != set.laneSubs.end() && live->second->ready();
}

SwitchingSet MoQLaneManager::readyReplacementLanes(
    const SubscriptionSet& set,
    const SwitchingSet& lanes) {
  auto ready = readyLanes(set, lanes);
  auto candidate = ready.lanes.begin();
  while (candidate != ready.lanes.end()) {
    if (!set.switcher->canSwitch(lanes, candidate->trackName)) {
      candidate = ready.lanes.erase(candidate);
    } else {
      ++candidate;
    }
  }
  return ready;
}

void MoQLaneManager::finishSelection(SubscriptionSet& set) {
  set.selecting = false;
}

void MoQLaneManager::onLaneReady(
    std::weak_ptr<MoQLaneManager> manager,
    std::weak_ptr<SubscriptionSet> set,
    const std::string& lane) {
  auto owner = manager.lock();
  auto current = set.lock();
  if (!owner || !current || !owner->isCurrent(*current) || current->closed ||
      current->failed || !current->switcher || current->lane.empty() ||
      current->currentLaneState != CurrentLaneState::Unavailable) {
    return;
  }
  const auto subscription =
      current->laneSubs.find(FullTrackName{owner->broadcast_, lane});
  if (subscription == current->laneSubs.end() ||
      !subscription->second->ready()) {
    return;
  }
  if (lane == current->switcher->liveLane()) {
    current->currentLaneState = CurrentLaneState::Available;
    current->selectedGroup.reset();
    return;
  }
  current->selectedGroup.reset();
  owner->select(*current);
}

folly::coro::Task<void> MoQLaneManager::startSubscription(
    std::shared_ptr<ManagedSubscription> subscription,
    std::weak_ptr<SubscriptionSet> set,
    std::string lane) {
  auto subscribed =
      co_await folly::coro::co_awaitTry(subscription->subscribe());
  if (subscribed.hasException()) {
    if (!subscribed.hasException<folly::OperationCancelled>()) {
      XLOG(WARN) << "[lane_manager] lane=" << lane
                 << " subscribeException=" << subscribed.exception().what();
    }
  } else if (
      subscribed->hasError() &&
      subscribed->error().errorCode != RequestErrorCode::CANCELLED) {
    XLOG(WARN) << "[lane_manager] lane=" << lane << " subscribeError="
               << static_cast<uint64_t>(subscribed->error().errorCode)
               << " reason=" << subscribed->error().reasonPhrase;
  }
  if (auto current = set.lock();
      !current || current->closed || current->failed) {
    subscription->unsubscribe();
  }
}

std::shared_ptr<ManagedSubscription> MoQLaneManager::makeSubscription(
    SubscriptionSet& set,
    std::string lane) {
  auto downstreamSession = set.downstreamSession.lock();
  if (!downstreamSession) {
    return nullptr;
  }
  folly::RequestContextScopeGuard context;
  folly::RequestContext::get()->setContextData(
      kMoQSessionToken,
      std::make_unique<MoQSession::MoQSessionRequestData>(
          std::move(downstreamSession)));
  auto request = set.request;
  auto fullTrackName = FullTrackName{broadcast_, lane};
  request.fullTrackName = fullTrackName;
  auto subscription = std::make_shared<ManagedSubscription>(
      proxy_,
      std::move(request),
      std::make_shared<LaneConsumer>(
          shared_from_this(), set.shared_from_this(), std::move(fullTrackName)),
      set.executor);
  subscription->setReadyCallback(
      std::bind_front(
          &MoQLaneManager::onLaneReady,
          weak_from_this(),
          set.weak_from_this(),
          std::move(lane)));
  return subscription;
}

void MoQLaneManager::ensureSubscriptions(
    SubscriptionSet& set,
    const SwitchingSet& lanes) {
  if (!isCurrent(set) || set.closed || set.failed) {
    return;
  }
  for (const auto& lane : lanes.lanes) {
    auto fullTrackName = FullTrackName{broadcast_, lane.trackName};
    if (set.laneSubs.contains(fullTrackName)) {
      continue;
    }
    auto subscription = makeSubscription(set, lane.trackName);
    if (!subscription) {
      return;
    }
    set.laneSubs.emplace(std::move(fullTrackName), subscription);
    co_withExecutor(
        &set.executor,
        startSubscription(
            std::move(subscription), set.weak_from_this(), lane.trackName))
        .start();
  }
}

folly::Expected<std::shared_ptr<SubgroupConsumer>, MoQPublishError>
MoQLaneManager::beginSubgroup(
    SubscriptionSet& set,
    std::string_view lane,
    uint64_t group,
    uint64_t subgroup,
    Priority priority,
    BeginSubgroupOptions options) {
  if (!isCurrent(set) || set.closed || set.failed || !set.switcher) {
    return folly::makeUnexpected(
        MoQPublishError(MoQPublishError::CANCELLED, "unsubscribed"));
  }
  if (!set.liveGroup && set.switcher->liveLane() != lane) {
    auto live =
        set.laneSubs.find(FullTrackName{broadcast_, set.switcher->liveLane()});
    if (live == set.laneSubs.end() || !live->second->ready()) {
      set.switcher.emplace(std::string(lane), defaultMaxWait_);
      set.currentLaneState = CurrentLaneState::Available;
      if (const auto* lanes = catalog_.switchingSet(set.role)) {
        if (const auto* adopted = lanes->find(lane);
            adopted && !abr_.initializationFromCatalog) {
          set.init = adopted->init;
        }
      }
    }
  }
  if (set.liveGroup && !set.lane.empty() &&
      set.currentLaneState == CurrentLaneState::Unavailable) {
    select(set);
    if (!isCurrent(set) || set.closed || set.failed) {
      return folly::makeUnexpected(
          MoQPublishError(MoQPublishError::CANCELLED, "unsubscribed"));
    }
  }
  auto& switcher = *set.switcher;
  const auto now = Clock::now();
  const auto deadline = switcher.deadline();
  const auto action = switcher.onGroup(lane, group, now);
  if (action == SwitchExecutor::Action::Forward) {
    set.liveGroup = std::max(group, set.liveGroup.value_or(group));
  }
  applyOutcomes(set);
  if (!isCurrent(set) || set.closed || set.failed) {
    return folly::makeUnexpected(
        MoQPublishError(MoQPublishError::CANCELLED, "unsubscribed"));
  }
  if (const auto held = switcher.deadline(); held && held != deadline) {
    set.executor.scheduleTimeout(
        &set.holdTimer,
        std::chrono::ceil<std::chrono::milliseconds>(*held - now));
  }
  if (action == SwitchExecutor::Action::Forward) {
    return openSubgroup(
        *set.client, set.init, group, subgroup, priority, options);
  }
  auto consumer = std::make_shared<HeldSubgroup>(
      set.stopSource.getToken(),
      set.holdBudget,
      [weak = weak_from_this(),
       weakSet = std::weak_ptr(set.shared_from_this())](
          const MoQPublishError& error) {
        auto manager = weak.lock();
        auto current = weakSet.lock();
        if (manager && current) {
          manager->fail(*current, error);
        }
      });
  if (action == SwitchExecutor::Action::Hold) {
    if (set.held.size() >= abr_.holdLimits.subgroups) {
      const MoQPublishError error{
          MoQPublishError::TOO_FAR_BEHIND, "too many held subgroups"};
      fail(set, error);
      return folly::makeUnexpected(error);
    }
    set.held.push_back({subgroup, priority, options, consumer});
  } else {
    consumer->release(nullptr);
  }
  return consumer;
}

void MoQLaneManager::expireHold(SubscriptionSet& set) {
  if (!isCurrent(set) || set.closed || set.failed || !set.switcher) {
    return;
  }
  const auto now = Clock::now();
  set.switcher->onDeadline(now);
  applyOutcomes(set);
  if (!isCurrent(set) || set.closed || set.failed) {
    return;
  }
  if (const auto held = set.switcher->deadline()) {
    // The timer ran early.
    set.executor.scheduleTimeout(
        &set.holdTimer,
        std::max(
            std::chrono::milliseconds(1),
            std::chrono::ceil<std::chrono::milliseconds>(*held - now)));
  }
  select(set);
}

void MoQLaneManager::laneUnavailable(
    SubscriptionSet& set,
    std::string_view lane) {
  if (!isCurrent(set) || set.closed || set.failed || !set.switcher) {
    return;
  }
  XLOG(DBG1) << "[lane_manager] " << broadcast_.describe()
             << " laneUnavailable=" << lane
             << " live=" << set.switcher->liveLane()
             << " virtualRequest=" << set.requestID
             << " virtualSubscription=kept";
  const auto* lanes = catalog_.switchingSet(set.role);
  const auto subscription =
      set.laneSubs.find(FullTrackName{broadcast_, std::string(lane)});
  if (lane == set.switcher->liveLane() && lanes && lanes->find(lane) &&
      subscription != set.laneSubs.end()) {
    const auto state = subscription->second->state();
    if (state == ManagedSubscription::State::RetryWaiting ||
        state == ManagedSubscription::State::Ended) {
      set.currentLaneState = CurrentLaneState::Unavailable;
    }
  }
  set.switcher->onLaneUnavailable(lane, Clock::now());
  applyOutcomes(set);
  if (!isCurrent(set) || set.closed || set.failed) {
    return;
  }
  set.selectedGroup.reset();
  select(set);
}

void MoQLaneManager::applyOutcomes(SubscriptionSet& set) {
  for (const auto& outcome : set.switcher->takeOutcomes()) {
    if (!isCurrent(set) || set.closed) {
      return;
    }
    set.holdTimer.cancelTimerCallback();
    const bool committed = outcome.kind == SwitchOutcome::Kind::Committed;
    set.liveGroup =
        std::max(outcome.group, set.liveGroup.value_or(outcome.group));
    if (committed && liveLaneReady(set)) {
      set.currentLaneState = CurrentLaneState::Available;
    }
    for (auto& held : std::exchange(set.held, {})) {
      std::shared_ptr<SubgroupConsumer> sent;
      if (!committed && isCurrent(set) && !set.closed && !set.failed) {
        auto opened = openSubgroup(
            *set.client,
            set.init,
            outcome.group,
            held.subgroup,
            held.priority,
            held.options);
        if (opened.hasValue()) {
          sent = std::move(opened.value());
        } else {
          fail(set, opened.error());
        }
      }
      held.consumer->release(std::move(sent));
    }
    if (!isCurrent(set) || set.closed) {
      return;
    }
    if (const auto* lanes = catalog_.switchingSet(set.role);
        committed && lanes && !abr_.initializationFromCatalog) {
      if (const auto* target = lanes->find(outcome.targetLane)) {
        set.init = target->init;
      }
    }
    XLOG(DBG1) << "[lane_manager] " << broadcast_.describe() << " "
               << outcome.targetLane << (committed ? " is live" : " missed")
               << " at group " << outcome.group;
    notify(set, outcome);
  }
}

void MoQLaneManager::notify(
    SubscriptionSet& set,
    const SwitchOutcome& outcome) {
  if (!isCurrent(set) || set.closed) {
    return;
  }
  set.policy->onSwitchOutcome(outcome);
  if (isCurrent(set) && !set.closed && abr_.onOutcome && set.track) {
    abr_.onOutcome(*set.track, outcome);
  }
}

void MoQLaneManager::fail(SubscriptionSet& set, const MoQPublishError& error) {
  if (!isCurrent(set) || set.closed || std::exchange(set.failed, true)) {
    return;
  }
  set.holdBudget->closed = true;
  set.executor.add([weak = weak_from_this(),
                    weakSet = std::weak_ptr(set.shared_from_this()),
                    error] {
    auto manager = weak.lock();
    auto current = weakSet.lock();
    if (manager && current && manager->isCurrent(*current) &&
        !current->closed && current->failed) {
      (void)current->client->publishDone(
          PublishDone{
              current->requestID,
              PublishDoneStatusCode::INTERNAL_ERROR,
              0,
              error.what()});
      manager->unsubscribe(*current);
    }
  });
}

void MoQLaneManager::select(SubscriptionSet& set) {
  if (!isCurrent(set) || set.closed || set.failed || !set.switcher ||
      !set.liveGroup || set.selecting) {
    return;
  }
  if (set.currentLaneState == CurrentLaneState::Unavailable &&
      liveLaneReady(set)) {
    set.currentLaneState = CurrentLaneState::Available;
    set.selectedGroup.reset();
  }
  auto& switcher = *set.switcher;
  if (switcher.pending() || set.liveGroup == set.selectedGroup) {
    return;
  }
  set.selecting = true;
  auto selected = folly::makeGuard(
      std::bind_front(&MoQLaneManager::finishSelection, std::ref(set)));
  set.selectedGroup = set.liveGroup;
  const auto* catalogLanes = catalog_.switchingSet(set.role);
  if (!catalogLanes) {
    return;
  }
  const auto lanes = *catalogLanes;
  ensureSubscriptions(set, lanes);
  if (!isCurrent(set) || set.closed || set.failed || !set.liveGroup) {
    return;
  }
  const auto now = Clock::now();
  const bool unavailable =
      set.currentLaneState == CurrentLaneState::Unavailable;
  if (unavailable && !lanes.find(switcher.liveLane())) {
    return;
  }
  auto eligible =
      unavailable ? readyReplacementLanes(set, lanes) : readyLanes(set, lanes);
  if (eligible.lanes.empty()) {
    XLOG(DBG1) << "[lane_manager] " << broadcast_.describe()
               << " selection=no-ready-lanes live=" << switcher.liveLane()
               << " group=" << *set.liveGroup;
    return;
  }
  auto plan = set.policy->select(
      eligible, switcher.liveLane(), *set.liveGroup, now, set.currentLaneState);
  if (!isCurrent(set) || set.closed || set.failed) {
    return;
  }
  XLOG_IF(DBG1, unavailable)
      << "[lane_manager] " << broadcast_.describe()
      << " recoverySelection live=" << switcher.liveLane()
      << " currentState=unavailable"
      << " readyLanes=" << eligible.lanes.size() << " group=" << *set.liveGroup
      << " target=" << (plan ? std::string_view(plan->targetLane) : "<hold>");
  if (plan && eligible.find(plan->targetLane)) {
    prepareSwitch(set, lanes, *plan, now);
  }
}

bool MoQLaneManager::prepareSwitch(
    SubscriptionSet& set,
    const SwitchingSet& lanes,
    const SwitchPlan& plan,
    Clock::time_point now) {
  auto target = set.laneSubs.find(FullTrackName{broadcast_, plan.targetLane});
  if (target != set.laneSubs.end() && target->second->ready() &&
      set.switcher->plan(lanes, plan, *set.liveGroup)) {
    XLOG(DBG1) << "[lane_manager] " << broadcast_.describe()
               << " switchPrepared from=" << set.switcher->liveLane()
               << " to=" << plan.targetLane << " group=" << *set.liveGroup;
    notify(
        set,
        SwitchOutcome{
            SwitchOutcome::Kind::Prepared,
            set.switcher->liveLane(),
            plan.targetLane,
            *set.liveGroup,
            now});
    return true;
  }
  return false;
}

folly::coro::Task<Publisher::FetchResult> MoQLaneManager::fetch(
    Fetch fetch,
    std::shared_ptr<FetchConsumer> client,
    Role role) {
  if (!std::holds_alternative<JoiningFetch>(fetch.args)) {
    co_return folly::makeUnexpected(
        FetchError{fetch.requestID, FetchErrorCode::NOT_SUPPORTED, ""});
  }
  if (auto error = catalog_.error()) {
    error->requestID = fetch.requestID;
    co_return folly::makeUnexpected(std::move(*error));
  }
  auto self = shared_from_this();
  auto it = sets_.find(role);
  if (it == sets_.end()) {
    co_return folly::makeUnexpected(
        FetchError{
            fetch.requestID,
            FetchErrorCode::DOES_NOT_EXIST,
            "no virtual subscription"});
  }
  auto set = it->second;
  if (set->closed || set->failed) {
    co_return folly::makeUnexpected(
        FetchError{fetch.requestID, FetchErrorCode::CANCELLED, "stopped"});
  }
  if (set->lane.empty()) {
    auto resolved = co_await folly::coro::co_awaitTry(
        folly::coro::timeout(
            set->initialLaneResolved.getFuture(), kJoiningFetchWait));
    if (resolved.hasException<folly::FutureTimeout>()) {
      co_return folly::makeUnexpected(
          FetchError{
              fetch.requestID,
              FetchErrorCode::TIMEOUT,
              "initial lane unavailable"});
    }
    if (resolved.hasException()) {
      co_yield folly::coro::co_error(std::move(resolved).exception());
    }
    if (auto error = catalog_.error()) {
      error->requestID = fetch.requestID;
      co_return folly::makeUnexpected(std::move(*error));
    }
    it = sets_.find(role);
    if (it == sets_.end() || it->second != set) {
      co_return folly::makeUnexpected(
          FetchError{
              fetch.requestID,
              FetchErrorCode::DOES_NOT_EXIST,
              "initial subscription failed"});
    }
  }
  auto subscription = set->laneSubs.find(FullTrackName{broadcast_, set->lane});
  if (subscription == set->laneSubs.end()) {
    co_return folly::makeUnexpected(
        FetchError{
            fetch.requestID,
            FetchErrorCode::DOES_NOT_EXIST,
            "initial lane unavailable"});
  }
  co_return co_await subscription->second->subscribeWithJoiningFetch(
      std::move(fetch),
      std::make_shared<InitFetchConsumer>(std::move(client), set->initialInit));
}

void MoQLaneManager::unsubscribe(const SubscriptionSet& set) {
  auto it = sets_.find(set.role);
  if (it == sets_.end() || it->second.get() != &set) {
    return;
  }
  XLOG(DBG1) << "[lane_manager] " << broadcast_.describe()
             << " virtualSubscription=closed request=" << set.requestID
             << " physicalSubscriptions=" << set.laneSubs.size();
  auto retired = std::move(it->second);
  sets_.erase(it);
  close(*retired);
  auto laneSubs = std::move(retired->laneSubs);
  for (auto& [lane, subscription] : laneSubs) {
    subscription->unsubscribe();
  }
}

void MoQLaneManager::close(SubscriptionSet& set) {
  if (std::exchange(set.closed, true)) {
    return;
  }
  set.stopSource.requestCancellation();
  set.holdTimer.cancelTimerCallback();
  set.holdBudget->closed = true;
  if (!set.initialLaneResolved.isFulfilled()) {
    set.initialLaneResolved.setValue();
  }
  for (auto& held : std::exchange(set.held, {})) {
    held.consumer->release(nullptr);
  }
  if (set.track && abr_.onClosed) {
    abr_.onClosed(*set.track);
  }
}

void MoQLaneManager::onPolicyChanged(Role role) {
  auto found = sets_.find(role);
  if (found == sets_.end() || found->second->closed || found->second->failed ||
      !found->second->switcher || found->second->lane.empty()) {
    return;
  }
  auto set = found->second;
  set->switcher->cancel(Clock::now());
  applyOutcomes(*set);
  if (!isCurrent(*set) || set->closed || set->failed) {
    return;
  }
  set->selectedGroup.reset();
  select(*set);
}

} // namespace moxygen::lane_manager
