/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "moxygen/lane_manager/MoQLaneManager.h"

#include "moxygen/MoQFilters.h"
#include "moxygen/MoQSession.h"
#include "moxygen/events/MoQExecutor.h"
#include "moxygen/lane_manager/LaneProperties.h"
#include "moxygen/lane_manager/ManagedSubscription.h"
#include "moxygen/lane_manager/SwitchExecutor.h"

#include <folly/CancellationToken.h>
#include <folly/Function.h>
#include <folly/ScopeGuard.h>
#include <folly/coro/Collect.h>
#include <folly/coro/SharedPromise.h>
#include <folly/coro/Timeout.h>
#include <folly/dynamic.h>
#include <folly/futures/Future.h>
#include <folly/io/async/Request.h>
#include <folly/json.h>
#include <folly/logging/xlog.h>

#include <algorithm>
#include <functional>
#include <optional>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

namespace moxygen::lane_manager {

namespace {

uint64_t prependInit(
    Payload& payload,
    std::shared_ptr<const folly::IOBuf>& init) {
  if (!init) {
    return 0;
  }
  auto prefix = std::exchange(init, nullptr)->clone();
  const auto length = prefix->computeChainDataLength();
  if (payload) {
    prefix->appendToChain(std::move(payload));
  }
  payload = std::move(prefix);
  return length;
}

const folly::RequestToken kMoQSessionToken{"moq_session"};
constexpr auto kJoiningFetchWait = std::chrono::seconds(5);

// A SUBSCRIBE_OK must fit a control message. Everything but its properties
// stays well within kSubscribeOkFieldsBytes, and no varint takes more than
// kMaxVarintBytes.
constexpr size_t kMaxControlMessageBytes = (1 << 16) - 1;
constexpr size_t kSubscribeOkFieldsBytes = 1024;
constexpr size_t kMaxVarintBytes = 9;

std::optional<Extension> makeLaneNameExtension(std::string_view name) {
  if (name.size() > kMaxLanePropertyBytes) {
    return std::nullopt;
  }
  return Extension{kLaneNameExtensionType, folly::IOBuf::copyBuffer(name)};
}

// The virtual track's lane extensions are the relay's own: values that came
// from upstream are dropped. Immutable ones cannot be, so a lane value is
// then not added.
void stripLaneExtensions(Extensions& extensions) {
  std::erase_if(extensions.getMutableExtensions(), [](const Extension& ext) {
    return ext.type == kLaneNameExtensionType ||
        ext.type == kSwitchingSetExtensionType;
  });
}

bool hasImmutableExtension(const Extensions& extensions, uint64_t type) {
  const auto& immutable = extensions.getImmutableExtensions();
  return std::any_of(immutable.begin(), immutable.end(), [&](const auto& ext) {
    return ext.type == type;
  });
}

size_t encodedSizeBound(const Extension& extension) {
  return 2 * kMaxVarintBytes +
      (extension.arrayValue ? extension.arrayValue->computeChainDataLength()
                            : 0);
}

// Includes the block's length and the immutable container's header.
size_t encodedSizeBound(const Extensions& extensions) {
  size_t bytes = 3 * kMaxVarintBytes;
  for (const auto* entries :
       {&extensions.getMutableExtensions(),
        &extensions.getImmutableExtensions()}) {
    for (const auto& extension : *entries) {
      bytes += encodedSizeBound(extension);
    }
  }
  return bytes;
}

void addLaneProperty(Extensions& properties, Extension property) {
  if (hasImmutableExtension(properties, property.type)) {
    XLOG(WARN) << "[lane_manager] upstream sent immutable lane property "
               << property.type << "; not replaced";
    return;
  }
  if (kSubscribeOkFieldsBytes + encodedSizeBound(properties) +
          encodedSizeBound(property) >
      kMaxControlMessageBytes) {
    XLOG(WARN) << "[lane_manager] no room in SUBSCRIBE_OK for lane property "
               << property.type;
    return;
  }
  properties.insertMutableExtension(std::move(property));
}

std::string describeSwitchingSet(const SwitchingSet& lanes) {
  auto described = folly::dynamic::array();
  for (const auto& lane : lanes.lanes) {
    folly::dynamic entry = folly::dynamic::object("name", lane.trackName);
    if (!lane.codec.empty()) {
      entry["codec"] = lane.codec;
    }
    const auto putIfSet = [&](const char* key, const auto& value) {
      if (value) {
        entry[key] = *value;
      }
    };
    putIfSet("bitrate", lane.bitrateBps);
    putIfSet("avgBitrate", lane.avgBitrateBps);
    putIfSet("width", lane.width);
    putIfSet("height", lane.height);
    putIfSet("samplerate", lane.sampleRate);
    described.push_back(std::move(entry));
  }
  folly::json::serialization_opts options;
  options.sort_keys = true;
  return folly::json::serialize(described, options);
}

void addLaneProperties(
    Extensions& properties,
    const SwitchingSet& lanes,
    const LaneInfo& start) {
  stripLaneExtensions(properties);
  if (auto name = makeLaneNameExtension(start.trackName)) {
    addLaneProperty(properties, std::move(*name));
  }
  auto described = describeSwitchingSet(lanes);
  if (described.size() > kMaxLanePropertyBytes) {
    XLOG(WARN) << "[lane_manager] switching set description is "
               << described.size() << " bytes; not sent";
    return;
  }
  addLaneProperty(
      properties,
      Extension{
          kSwitchingSetExtensionType, folly::IOBuf::copyBuffer(described)});
}

// Puts the lane's init, and its name when `laneName` is set, on the
// subgroup's first object.
class InitSubgroupConsumer : public SubgroupConsumerFilter {
 public:
  InitSubgroupConsumer(
      std::shared_ptr<SubgroupConsumer> downstream,
      std::shared_ptr<const folly::IOBuf> init,
      const std::string* laneName)
      : SubgroupConsumerFilter(std::move(downstream)),
        init_(std::move(init)),
        laneName_(laneName ? makeLaneNameExtension(*laneName) : std::nullopt),
        describing_(laneName != nullptr) {}

  folly::Expected<folly::Unit, MoQPublishError> object(
      uint64_t objectID,
      Payload payload,
      Extensions extensions,
      bool finSubgroup) override {
    prependInit(payload, init_);
    describeLane(extensions);
    return downstream_->object(
        objectID, std::move(payload), std::move(extensions), finSubgroup);
  }

  folly::Expected<folly::Unit, MoQPublishError> beginObject(
      uint64_t objectID,
      uint64_t length,
      Payload initialPayload,
      Extensions extensions) override {
    const auto prefixedLength = length + prependInit(initialPayload, init_);
    if (prefixedLength < length) {
      return folly::makeUnexpected(
          MoQPublishError{
              MoQPublishError::MALFORMED_TRACK,
              "object length overflows with init"});
    }
    describeLane(extensions);
    return downstream_->beginObject(
        objectID,
        prefixedLength,
        std::move(initialPayload),
        std::move(extensions));
  }

 private:
  void describeLane(Extensions& extensions) {
    if (!describing_) {
      return;
    }
    stripLaneExtensions(extensions);
    auto laneName = std::exchange(laneName_, std::nullopt);
    if (laneName &&
        !hasImmutableExtension(extensions, kLaneNameExtensionType)) {
      extensions.insertMutableExtension(std::move(*laneName));
    }
  }

  std::shared_ptr<const folly::IOBuf> init_;
  std::optional<Extension> laneName_;
  bool describing_;
};

class ForwardedSubgroup : public SubgroupConsumerFilter {
 public:
  ForwardedSubgroup(
      std::shared_ptr<SubgroupConsumer> downstream,
      std::function<void()> completed)
      : SubgroupConsumerFilter(std::move(downstream)),
        completed_(std::move(completed)) {}

  ~ForwardedSubgroup() override {
    reset(ResetStreamErrorCode::CANCELLED);
  }

  folly::Expected<folly::Unit, MoQPublishError> object(
      uint64_t objectID,
      Payload payload,
      Extensions extensions,
      bool finSubgroup) override {
    return complete(
        downstream_->object(
            objectID, std::move(payload), std::move(extensions), finSubgroup),
        finSubgroup);
  }

  folly::Expected<folly::Unit, MoQPublishError> beginObject(
      uint64_t objectID,
      uint64_t length,
      Payload initialPayload,
      Extensions extensions) override {
    return complete(downstream_->beginObject(
        objectID, length, std::move(initialPayload), std::move(extensions)));
  }

  folly::Expected<ObjectPublishStatus, MoQPublishError> objectPayload(
      Payload payload,
      bool finSubgroup) override {
    return complete(
        downstream_->objectPayload(std::move(payload), finSubgroup),
        finSubgroup);
  }

  folly::Expected<folly::Unit, MoQPublishError> endOfGroup(
      uint64_t objectID) override {
    return complete(downstream_->endOfGroup(objectID), true);
  }

  folly::Expected<folly::Unit, MoQPublishError> endOfTrackAndGroup(
      uint64_t objectID) override {
    return complete(downstream_->endOfTrackAndGroup(objectID), true);
  }

  folly::Expected<folly::Unit, MoQPublishError> endOfSubgroup() override {
    return complete(downstream_->endOfSubgroup(), true);
  }

  void reset(ResetStreamErrorCode error) override {
    if (auto completed = std::exchange(completed_, {})) {
      downstream_->reset(error);
      completed();
    }
  }

 private:
  template <typename T>
  folly::Expected<T, MoQPublishError> complete(
      folly::Expected<T, MoQPublishError> result,
      bool fin = false) {
    if (result.hasError() || fin) {
      if (auto completed = std::exchange(completed_, {})) {
        completed();
      }
    }
    return result;
  }

  std::function<void()> completed_;
};

// Opens the subgroup on the client; `init` and `laneName`, if set, go on its
// first object.
folly::Expected<std::shared_ptr<SubgroupConsumer>, MoQPublishError>
openSubgroup(
    TrackConsumer& client,
    std::shared_ptr<const folly::IOBuf> init,
    const std::string* laneName,
    uint64_t group,
    uint64_t subgroup,
    Priority priority,
    BeginSubgroupOptions options) {
  if (laneName) {
    options.includeExtensions = true;
  }
  auto consumer = client.beginSubgroup(group, subgroup, priority, options);
  if (consumer.hasError() || (!init && !laneName)) {
    return consumer;
  }
  return std::make_shared<InitSubgroupConsumer>(
      std::move(consumer.value()), std::move(init), laneName);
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
      if (error_->code != MoQPublishError::CANCELLED) {
        failure_(*error_);
      }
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

// Puts the lane's init on the FETCH's first object. Lane extensions from
// upstream are dropped when `describeLanes` is set.
class InitFetchConsumer : public FetchConsumer {
 public:
  InitFetchConsumer(
      std::shared_ptr<FetchConsumer> downstream,
      std::shared_ptr<const folly::IOBuf> init,
      bool describeLanes)
      : downstream_(std::move(downstream)),
        init_(std::move(init)),
        describeLanes_(describeLanes) {}

  folly::Expected<folly::Unit, MoQPublishError> object(
      uint64_t groupID,
      uint64_t subgroupID,
      uint64_t objectID,
      Payload payload,
      Extensions extensions,
      bool finFetch,
      bool forwardingPreferenceIsDatagram,
      std::optional<uint8_t> priority) override {
    prependInit(payload, init_);
    if (describeLanes_) {
      stripLaneExtensions(extensions);
    }
    return downstream_->object(
        groupID,
        subgroupID,
        objectID,
        std::move(payload),
        std::move(extensions),
        finFetch,
        forwardingPreferenceIsDatagram,
        priority);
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
      Extensions extensions,
      std::optional<uint8_t> priority) override {
    const auto prefixedLength = length + prependInit(initialPayload, init_);
    if (prefixedLength < length) {
      return folly::makeUnexpected(
          MoQPublishError{
              MoQPublishError::MALFORMED_TRACK,
              "object length overflows with init"});
    }
    if (describeLanes_) {
      stripLaneExtensions(extensions);
    }
    return downstream_->beginObject(
        groupID,
        subgroupID,
        objectID,
        prefixedLength,
        std::move(initialPayload),
        std::move(extensions),
        priority);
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
  bool describeLanes_;
};

} // namespace

struct MoQLaneManager::LaneEntry {
  LaneEntry(
      std::weak_ptr<MoQLaneManager> owner,
      RequestID requestID,
      std::string value)
      : manager(std::move(owner)),
        virtualRequestID(requestID),
        name(std::move(value)) {}

  LaneEntry(const LaneEntry&) = delete;
  LaneEntry& operator=(const LaneEntry&) = delete;
  LaneEntry(LaneEntry&&) = delete;
  LaneEntry& operator=(LaneEntry&&) = delete;

  ~LaneEntry() {
    stop();
  }

  bool rememberTrackEnd() const {
    if (!subscription || !subscription->trackEnded()) {
      return false;
    }
    if (auto owner = manager.lock();
        owner && owner->endedLanes_.insert(name).second) {
      XLOG(DBG1) << "[lane_manager] " << owner->broadcast_.describe()
                 << " reconcileAction=track-ended lane=" << name
                 << " virtualRequest=" << virtualRequestID;
    }
    return true;
  }

  void stop() {
    rememberTrackEnd();
    if (subscription) {
      subscription->setReadyCallback({});
      subscription->unsubscribe();
    }
    stopSource.requestCancellation();
  }

  std::weak_ptr<MoQLaneManager> manager;
  const RequestID virtualRequestID;
  const std::string name;
  std::shared_ptr<ManagedSubscription> subscription;
  folly::CancellationSource stopSource;
  std::optional<uint64_t> largestReceivedGroup;
  std::optional<uint64_t> largestGroupWithDroppedSubgroups;
  bool retiring{false};
  bool removalRequested{false};
  bool cleanupScheduled{false};
  size_t openSubgroups{0};
};

struct MoQLaneManager::SubscriptionSet
    : public std::enable_shared_from_this<SubscriptionSet> {
  using LanePtr = std::shared_ptr<LaneEntry>;
  using InitialLaneResult = std::optional<ManagedSubscription::SubscribeResult>;
  using CatalogChange = std::shared_ptr<folly::coro::SharedPromise<void>>;

  struct Held {
    std::weak_ptr<LaneEntry> lane;
    uint64_t subgroup;
    Priority priority;
    BeginSubgroupOptions options;
    std::shared_ptr<HeldSubgroup> consumer;
  };

  struct HardSwitchStats {
    uint64_t after;
    Clock::time_point preparedAt;
    std::optional<uint64_t> laggingGroups;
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
        holdTimer([this, manager] {
          // The replay can drop the client's handle, and with it this set.
          auto self = shared_from_this();
          if (auto locked = manager.lock()) {
            locked->expireHold(*this);
          }
        }),
        drainTimer([this, manager] {
          auto self = shared_from_this();
          if (auto locked = manager.lock()) {
            locked->expireDrain(*this);
          }
        }),
        removedLaneTimer([this, manager = std::move(manager)] {
          auto self = shared_from_this();
          if (auto locked = manager.lock()) {
            locked->expireRemovedLaneWait(*this);
          }
        }) {}

  LanePtr findLane(std::string_view name) const;
  bool isCurrentLane(const LanePtr& entry) const;
  LanePtr subscribeLane(MoQLaneManager& manager, std::string name);
  void drainLane(const LanePtr& entry);
  void finishLaneDrain(const LanePtr& entry);
  void unsubscribeLane(LanePtr expected);
  void unsubscribeAllLanes();
  void retireLane(MoQLaneManager& manager, LanePtr entry);
  void reconcile(MoQLaneManager& manager, std::optional<SwitchingSet> lanes);
  void rememberLiveLane(const SwitchingSet& lanes, const LaneInfo& info);
  void notifyCatalogChanged();
  static folly::coro::movable_task<ManagedSubscription::SubscribeResult>
  awaitLane(LanePtr lane);
  static folly::coro::movable_task<InitialLaneResult> awaitInitialLane(
      LanePtr lane);
  static folly::coro::movable_task<InitialLaneResult> awaitCatalogChange(
      CatalogChange changed);
  static folly::coro::movable_task<void> startSubscription(
      std::weak_ptr<MoQLaneManager> manager,
      std::weak_ptr<SubscriptionSet> set,
      LanePtr lane);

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
  bool draining{false};
  bool drainReady{false};
  bool drainCleanupScheduled{false};
  size_t openSubgroups{0};
  std::shared_ptr<MoQLaneManager> drainOwner;
  std::optional<folly::CancellationCallback> drainCancelled;
  std::string lane; // the one the virtual SUBSCRIBE_OK came from
  LanePtr joiningLane;
  std::shared_ptr<const folly::IOBuf> initialInit;
  folly::coro::SharedPromise<void> initialLaneResolved;
  CatalogChange catalogChanged{
      std::make_shared<folly::coro::SharedPromise<void>>()};
  // All requested lanes; only ready ones are offered to the policy.
  folly::F14FastMap<FullTrackName, LanePtr, FullTrackName::hash> laneSubs;
  std::optional<SwitchExecutor> switcher;
  std::optional<HardSwitchStats> hardSwitchStats;
  std::optional<LaneInfo> committedLiveInfo;
  std::optional<int32_t> committedSetId;
  // Goes on the first object of each forwarded subgroup from the live lane.
  std::shared_ptr<const folly::IOBuf> init;
  std::vector<Held> held; // the held group's subgroups
  Timer holdTimer;
  Timer drainTimer;
  Timer removedLaneTimer;
  std::optional<Clock::time_point> removedLaneDeadline;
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
      std::shared_ptr<LaneEntry> lane,
      std::shared_ptr<const folly::IOBuf> initialInit) {
    set_->lane = lane->name;
    set_->joiningLane = std::move(lane);
    if (manager_.abr_.initializationMode ==
        InitializationMode::PrependCatalogInit) {
      set_->initialInit = std::move(initialInit);
    }
    set_->track = set_->request.fullTrackName;
    committed_ = true;
    if (manager_.abr_.stats) {
      manager_.abr_.stats->onVirtualStarted();
    }
    resolveInitialLane();
    manager_.updateRemovedLaneWait(*set_);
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
    if (auto set = set_.lock(); !set || !set->draining) {
      unsubscribe();
    }
  }

  VirtualHandle(const VirtualHandle&) = delete;
  VirtualHandle& operator=(const VirtualHandle&) = delete;
  VirtualHandle(VirtualHandle&&) = delete;
  VirtualHandle& operator=(VirtualHandle&&) = delete;

  void unsubscribe(
      moxygen::ResetStreamErrorCode /*code*/ =
          moxygen::ResetStreamErrorCode::CANCELLED) override {
    auto manager = std::exchange(manager_, nullptr);
    if (auto set = set_.lock(); manager && set) {
      manager->unsubscribe(*set);
    }
  }

  folly::coro::movable_task<RequestUpdateResult> requestUpdate(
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
      std::weak_ptr<LaneEntry> lane)
      : TrackConsumerFilter(set->client),
        manager_(std::move(manager)),
        set_(set),
        lane_(std::move(lane)) {}

  folly::Expected<folly::Unit, MoQPublishError> setTrackAlias(
      TrackAlias /*alias*/) override {
    if (!lockCurrent()) {
      return folly::makeUnexpected(
          MoQPublishError(MoQPublishError::CANCELLED, "unsubscribed"));
    }
    return folly::unit;
  }

  folly::Expected<std::shared_ptr<SubgroupConsumer>, MoQPublishError>
  beginSubgroup(
      uint64_t groupID,
      uint64_t subgroupID,
      Priority priority,
      BeginSubgroupOptions options) override {
    auto current = lockCurrent();
    if (!current) {
      return folly::makeUnexpected(
          MoQPublishError(MoQPublishError::CANCELLED, "unsubscribed"));
    }
    auto subgroup = current->manager->beginSubgroup(
        *current->set, current->lane, groupID, subgroupID, priority, options);
    if (current->set->isCurrentLane(current->lane)) {
      current->manager->select(*current->set);
    }
    return subgroup;
  }

  folly::Expected<folly::SemiFuture<folly::Unit>, MoQPublishError>
  awaitStreamCredit() override {
    auto current = lockCurrent();
    if (!current) {
      return folly::makeUnexpected(
          MoQPublishError(MoQPublishError::CANCELLED, "unsubscribed"));
    }
    return downstream_->awaitStreamCredit();
  }

  // Switching works on subgroup streams only.
  folly::Expected<folly::Unit, MoQPublishError> objectStream(
      const ObjectHeader& /*header*/,
      Payload /*payload*/,
      bool /*lastInGroup*/) override {
    if (!lockCurrent()) {
      return folly::makeUnexpected(
          MoQPublishError(MoQPublishError::CANCELLED, "unsubscribed"));
    }
    return folly::makeUnexpected(
        MoQPublishError{
            MoQPublishError::MALFORMED_TRACK, "lanes need subgroup streams"});
  }

  folly::Expected<folly::Unit, MoQPublishError> datagram(
      const ObjectHeader& /*header*/,
      Payload /*payload*/,
      bool /*lastInGroup*/) override {
    if (!lockCurrent()) {
      return folly::makeUnexpected(
          MoQPublishError(MoQPublishError::CANCELLED, "unsubscribed"));
    }
    return folly::makeUnexpected(
        MoQPublishError{
            MoQPublishError::MALFORMED_TRACK, "lanes need subgroup streams"});
  }

  folly::Expected<folly::Unit, MoQPublishError> publishDone(
      PublishDone pubDone) override {
    if (auto lane = lane_.lock()) {
      lane->rememberTrackEnd();
    }
    auto current = lockCurrent();
    if (!current) {
      return folly::unit;
    }
    auto& manager = *current->manager;
    auto& set = *current->set;
    const auto& lane = current->lane;
    if (set.draining) {
      return folly::unit;
    }
    const bool trackEnded = lane->subscription->trackEnded();
    if (set.lane.empty()) {
      if (trackEnded) {
        manager.laneEnded(set, lane);
      } else if (set.switcher && lane->name == set.switcher->liveLane()) {
        set.currentLaneState =
            lane->retiring || !manager.isAdvertised(set.role, lane->name)
            ? CurrentLaneState::Retired
            : CurrentLaneState::Unavailable;
      }
      return folly::unit;
    }
    const bool live = lane->name == set.switcher->liveLane();
    if (!trackEnded && (lane->retiring || !lane->subscription->ended())) {
      manager.laneUnavailable(set, lane);
      return folly::unit;
    }
    const bool removedEndedLane = trackEnded && !live;
    if (!live || !trackEnded) {
      if (removedEndedLane) {
        manager.laneEnded(set, lane);
      } else {
        manager.laneUnavailable(set, lane);
      }
      if (!manager.isCurrent(set) || set.closed || set.failed ||
          (!removedEndedLane && !set.isCurrentLane(lane)) ||
          set.removedLaneDeadline ||
          std::any_of(
              set.laneSubs.begin(), set.laneSubs.end(), [](const auto& entry) {
                return !entry.second->removalRequested &&
                    !entry.second->subscription->ended() &&
                    entry.second->subscription->state() !=
                    ManagedSubscription::State::Stopped;
              })) {
        return folly::unit;
      }
    }
    if (trackEnded) {
      return manager.drain(set, std::move(pubDone));
    }
    if (set.switcher->deadline()) {
      set.switcher->cancel(Clock::now()); // the held group goes out first
      manager.applyOutcomes(set);
    }
    if (!manager.isCurrent(set) || set.closed || set.failed ||
        (!removedEndedLane && !set.isCurrentLane(lane))) {
      return folly::unit;
    }
    auto result = downstream_->publishDone(std::move(pubDone));
    manager.unsubscribe(set);
    return result;
  }

  void setDeliveryCallback(
      std::shared_ptr<DeliveryCallback> callback) override {
    if (auto current = lockCurrent()) {
      downstream_->setDeliveryCallback(std::move(callback));
    }
  }

 private:
  struct Current {
    std::shared_ptr<MoQLaneManager> manager;
    std::shared_ptr<SubscriptionSet> set;
    std::shared_ptr<LaneEntry> lane;
  };

  std::optional<Current> lockCurrent() const {
    auto manager = manager_.lock();
    auto set = set_.lock();
    auto lane = lane_.lock();
    if (!manager || !set || !manager->isCurrent(*set) || set->closed ||
        set->failed || !set->isCurrentLane(lane)) {
      return std::nullopt;
    }
    return Current{std::move(manager), std::move(set), std::move(lane)};
  }

  std::weak_ptr<MoQLaneManager> manager_;
  std::weak_ptr<SubscriptionSet> set_;
  std::weak_ptr<LaneEntry> lane_;
};

MoQLaneManager::SubscriptionSet::LanePtr
MoQLaneManager::SubscriptionSet::findLane(std::string_view name) const {
  const auto found = laneSubs.find(
      FullTrackName{request.fullTrackName.trackNamespace, std::string(name)});
  return found == laneSubs.end() ? nullptr : found->second;
}

bool MoQLaneManager::SubscriptionSet::isCurrentLane(
    const LanePtr& entry) const {
  return entry && findLane(entry->name) == entry;
}

MoQLaneManager::SubscriptionSet::LanePtr
MoQLaneManager::SubscriptionSet::subscribeLane(
    MoQLaneManager& manager,
    std::string name) {
  auto owner = manager.shared_from_this();
  auto self = shared_from_this();
  if (!owner->isCurrent(*self) || closed || failed || draining ||
      !owner->isAdvertised(role, name)) {
    return nullptr;
  }
  if (auto entry = findLane(name)) {
    entry->rememberTrackEnd();
    if (!owner->isAdvertised(role, name)) {
      return nullptr;
    }
    if (!entry->retiring) {
      return entry;
    }
    const auto state = entry->subscription->state();
    const bool recoveringWithStreams = entry->removalRequested &&
        entry->openSubgroups != 0 &&
        (state == ManagedSubscription::State::Pending ||
         state == ManagedSubscription::State::RetryWaiting);
    XLOG(DBG1) << "[lane_manager] " << owner->broadcast_.describe()
               << " reconcileAction=reappeared lane=" << name
               << " virtualRequest=" << requestID << " reuse="
               << (entry->subscription->ready() || recoveringWithStreams);
    if (entry->subscription->ready() || recoveringWithStreams) {
      entry->retiring = false;
      entry->removalRequested = false;
      entry->subscription->setRetryEnabled(true);
      if (switcher && switcher->liveLane() == entry->name &&
          entry->subscription->ready()) {
        currentLaneState = CurrentLaneState::Available;
      }
      return entry;
    }
    unsubscribeLane(std::move(entry));
    if (!owner->isCurrent(*self) || closed || failed || draining ||
        !owner->isAdvertised(role, name)) {
      return nullptr;
    }
  }
  auto entry = std::make_shared<LaneEntry>(owner, requestID, std::move(name));
  entry->subscription = owner->makeSubscription(*self, entry);
  if (!entry->subscription) {
    return nullptr;
  }
  auto [found, inserted] = laneSubs.try_emplace(
      FullTrackName{request.fullTrackName.trackNamespace, entry->name}, entry);
  if (!inserted) {
    return found->second;
  }
  XLOG(DBG1) << "[lane_manager] " << owner->broadcast_.describe()
             << " reconcileAction=added lane=" << entry->name
             << " virtualRequest=" << requestID;
  co_withExecutor(&executor, startSubscription(owner, self, entry)).start();
  return entry;
}

void MoQLaneManager::SubscriptionSet::drainLane(const LanePtr& entry) {
  if (!isCurrentLane(entry)) {
    return;
  }
  if (auto owner = entry->manager.lock()) {
    XLOG(DBG1) << "[lane_manager] " << owner->broadcast_.describe()
               << " reconcileAction="
               << (entry->openSubgroups == 0 ? "removed" : "draining")
               << " lane=" << entry->name << " virtualRequest=" << requestID
               << " openSubgroups=" << entry->openSubgroups;
  }
  if (entry->openSubgroups == 0) {
    unsubscribeLane(entry);
    return;
  }
  entry->removalRequested = true;
  if (entry->subscription->ready()) {
    entry->subscription->setRetryEnabled(false);
  }
}

void MoQLaneManager::SubscriptionSet::finishLaneDrain(const LanePtr& entry) {
  if (closed || !isCurrentLane(entry) || !entry->removalRequested ||
      entry->openSubgroups != 0 || entry->cleanupScheduled) {
    return;
  }
  entry->cleanupScheduled = true;
  // The upstream forwarder still owns this subgroup during its FIN callback.
  executor.add([self = shared_from_this(), entry] {
    entry->cleanupScheduled = false;
    if (!self->closed && self->isCurrentLane(entry) &&
        entry->removalRequested && entry->openSubgroups == 0) {
      self->unsubscribeLane(entry);
    }
  });
}

void MoQLaneManager::SubscriptionSet::unsubscribeLane(LanePtr expected) {
  auto self = shared_from_this();
  if (!self->isCurrentLane(expected)) {
    return;
  }
  auto found = self->laneSubs.find(
      FullTrackName{
          self->request.fullTrackName.trackNamespace, expected->name});
  auto entry = std::move(found->second);
  self->laneSubs.erase(found);
  entry->stop();
}

void MoQLaneManager::SubscriptionSet::unsubscribeAllLanes() {
  auto self = shared_from_this();
  auto lanes = std::exchange(self->laneSubs, {});
  for (auto& [name, entry] : lanes) {
    entry->stop();
  }
}

void MoQLaneManager::SubscriptionSet::retireLane(
    MoQLaneManager& manager,
    LanePtr entry) {
  auto owner = manager.shared_from_this();
  auto self = shared_from_this();
  if (!owner->isCurrent(*self) || closed || failed || draining ||
      !isCurrentLane(entry)) {
    return;
  }
  const auto catalogEpoch = owner->catalogEpoch_;
  const bool live = switcher && switcher->liveLane() == entry->name;
  const bool trackEnded = entry->rememberTrackEnd();
  if (live && track && trackEnded) {
    return;
  }
  entry->retiring = true;
  if (live) {
    const auto* advertised = owner->catalog_.switchingSet(role);
    currentLaneState = advertised && advertised->find(entry->name)
        ? CurrentLaneState::Unavailable
        : CurrentLaneState::Retired;
  }
  if (switcher) {
    const auto now = Clock::now();
    switcher->onLaneUnavailable(entry->name, now);
    if (live && !entry->subscription->ready() && switcher->deadline()) {
      switcher->cancel(now);
    }
    owner->applyOutcomes(*self);
  }
  if (!owner->isCurrent(*self) || closed || failed ||
      catalogEpoch != owner->catalogEpoch_ || !isCurrentLane(entry)) {
    return;
  }
  if (switcher && switcher->liveLane() == entry->name &&
      entry->subscription->ready() && !trackEnded) {
    currentLaneState = CurrentLaneState::Retired;
    XLOG(DBG1) << "[lane_manager] " << owner->broadcast_.describe()
               << " reconcileAction=retired lane=" << entry->name
               << " virtualRequest=" << requestID;
    entry->subscription->setRetryEnabled(false);
    return;
  }
  drainLane(entry);
}

void MoQLaneManager::SubscriptionSet::reconcile(
    MoQLaneManager& manager,
    std::optional<SwitchingSet> lanes) {
  auto owner = manager.shared_from_this();
  auto self = shared_from_this();
  if (!owner->isCurrent(*self) || closed || failed || draining) {
    return;
  }
  const auto catalogEpoch = owner->catalogEpoch_;
  std::vector<LanePtr> entries;
  entries.reserve(laneSubs.size());
  for (const auto& [name, entry] : laneSubs) {
    entry->rememberTrackEnd();
    entries.push_back(entry);
  }
  if (switcher) {
    if (!lanes || !lanes->find(switcher->liveLane())) {
      currentLaneState = CurrentLaneState::Retired;
    }
    const auto execution =
        lanes ? owner->makeExecutionMetadata(*self, *lanes) : std::nullopt;
    const auto now = Clock::now();
    for (const auto& entry : entries) {
      if (!lanes || !lanes->find(entry->name) ||
          owner->endedLanes_.contains(entry->name) || !execution ||
          !switcher->canSwitch(*execution, entry->name)) {
        switcher->onLaneUnavailable(entry->name, now);
      }
    }
    const auto live = findLane(switcher->liveLane());
    if (live && !live->subscription->ready() &&
        (!lanes || !lanes->find(live->name)) &&
        !(track && live->subscription->trackEnded()) && switcher->deadline()) {
      switcher->cancel(now);
    }
    owner->applyOutcomes(*self);
  }
  if (!owner->isCurrent(*self) || closed || failed ||
      catalogEpoch != owner->catalogEpoch_) {
    return;
  }
  for (const auto& entry : entries) {
    if (!owner->isCurrent(*self) || closed || failed ||
        catalogEpoch != owner->catalogEpoch_) {
      return;
    }
    if (!isCurrentLane(entry)) {
      continue;
    }
    if (!lanes || !lanes->find(entry->name) ||
        owner->endedLanes_.contains(entry->name)) {
      retireLane(*owner, entry);
    } else if (entry->retiring) {
      subscribeLane(*owner, entry->name);
    }
  }
  if (!owner->isCurrent(*self) || closed || failed ||
      catalogEpoch != owner->catalogEpoch_) {
    return;
  }
  if (switcher && lanes) {
    owner->ensureSubscriptions(*self, *lanes);
  }
  if (!owner->isCurrent(*self) || closed || failed || !switcher ||
      catalogEpoch != owner->catalogEpoch_) {
    return;
  }
  if (!lanes || !lanes->find(switcher->liveLane())) {
    currentLaneState = CurrentLaneState::Retired;
  } else if (owner->liveLaneReady(*self)) {
    currentLaneState = CurrentLaneState::Available;
  } else if (currentLaneState == CurrentLaneState::Retired) {
    currentLaneState = CurrentLaneState::Unavailable;
  }
}

void MoQLaneManager::SubscriptionSet::rememberLiveLane(
    const SwitchingSet& lanes,
    const LaneInfo& info) {
  committedLiveInfo = info;
  committedSetId = lanes.id;
}

void MoQLaneManager::SubscriptionSet::notifyCatalogChanged() {
  auto changed = std::exchange(
      catalogChanged, std::make_shared<folly::coro::SharedPromise<void>>());
  changed->setValue();
}

folly::coro::movable_task<ManagedSubscription::SubscribeResult>
MoQLaneManager::SubscriptionSet::awaitLane(LanePtr lane) {
  co_return co_await lane->subscription->subscribe();
}

folly::coro::movable_task<MoQLaneManager::SubscriptionSet::InitialLaneResult>
MoQLaneManager::SubscriptionSet::awaitInitialLane(LanePtr lane) {
  co_return InitialLaneResult{co_await awaitLane(std::move(lane))};
}

folly::coro::movable_task<MoQLaneManager::SubscriptionSet::InitialLaneResult>
MoQLaneManager::SubscriptionSet::awaitCatalogChange(CatalogChange changed) {
  co_await changed->getFuture();
  co_return std::nullopt;
}

folly::coro::movable_task<void>
MoQLaneManager::SubscriptionSet::startSubscription(
    std::weak_ptr<MoQLaneManager> manager,
    std::weak_ptr<SubscriptionSet> set,
    LanePtr lane) {
  auto subscribed = co_await folly::coro::co_awaitTry(awaitLane(lane));
  if (subscribed.hasException()) {
    if (!subscribed.hasException<folly::OperationCancelled>()) {
      XLOG(WARN) << "[lane_manager] lane=" << lane->name
                 << " subscribeException=" << subscribed.exception().what();
    }
  } else if (
      subscribed->hasError() &&
      subscribed->error().errorCode != RequestErrorCode::CANCELLED) {
    XLOG(WARN) << "[lane_manager] lane=" << lane->name << " subscribeError="
               << static_cast<uint64_t>(subscribed->error().errorCode)
               << " reason=" << subscribed->error().reasonPhrase;
  }
  lane->rememberTrackEnd();
  auto owner = manager.lock();
  auto current = set.lock();
  if (!owner || !current || !owner->isCurrent(*current) || current->closed ||
      current->failed || !current->isCurrentLane(lane)) {
    lane->stop();
  }
}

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
                                : CatalogReader::Mode::Live,
          abr_.stats,
          abr_.includePassthroughTracks) {}

void MoQLaneManager::recordSwitchOutcome(
    SubscriptionSet& set,
    const SwitchOutcome& outcome,
    std::optional<std::chrono::milliseconds> effectiveMaxWait,
    const SwitchingSet* preparedLanes) const {
  if (!abr_.stats && !abr_.onSwitchObserved) {
    return;
  }
  SwitchObservation observation{
      .requestID = set.requestID,
      .track = set.request.fullTrackName,
      .outcome = outcome,
      .hardSwitching = abr_.hardSwitching,
      .effectiveMaxWait = effectiveMaxWait};
  switch (outcome.kind) {
    case SwitchOutcome::Kind::Prepared:
      if (preparedLanes) {
        if (const auto* from = preparedLanes->find(outcome.fromLane)) {
          observation.fromLaneBitrateBps = from->bitrateBps;
        }
        if (const auto* target = preparedLanes->find(outcome.targetLane)) {
          observation.targetLaneBitrateBps = target->bitrateBps;
        }
      }
      if (abr_.hardSwitching) {
        std::optional<uint64_t> laggingGroups;
        if (const auto target = set.findLane(outcome.targetLane);
            target && target->largestReceivedGroup) {
          laggingGroups = outcome.group > *target->largestReceivedGroup
              ? outcome.group - *target->largestReceivedGroup
              : 0;
        }
        set.hardSwitchStats = SubscriptionSet::HardSwitchStats{
            outcome.group, outcome.at, laggingGroups};
      }
      if (abr_.stats) {
        abr_.stats->onSwitchPrepared();
      }
      break;
    case SwitchOutcome::Kind::Committed:
      if (abr_.stats) {
        abr_.stats->onSwitchCommitted();
      }
      if (auto prepared = std::exchange(set.hardSwitchStats, std::nullopt)) {
        const auto skippedGroups = outcome.group - prepared->after - 1;
        const auto wait = std::chrono::duration_cast<std::chrono::milliseconds>(
            outcome.at - prepared->preparedAt);
        observation.hardSwitchSkippedGroups = skippedGroups;
        observation.hardSwitchLaggingGroups = prepared->laggingGroups;
        observation.hardSwitchWait = wait;
        if (abr_.stats) {
          abr_.stats->onHardSwitchCommitted(
              skippedGroups, prepared->laggingGroups, wait);
        }
      }
      break;
    case SwitchOutcome::Kind::Cancelled:
      set.hardSwitchStats.reset();
      if (abr_.stats) {
        abr_.stats->onSwitchCancelled(outcome.cancelReason);
      }
      break;
  }
  if (abr_.onSwitchObserved) {
    abr_.onSwitchObserved(observation);
  }
}

void MoQLaneManager::onCatalogUpdate(std::weak_ptr<MoQLaneManager> manager) {
  auto owner = manager.lock();
  if (!owner) {
    return;
  }
  const auto catalogEpoch = ++owner->catalogEpoch_;
  std::vector<std::shared_ptr<SubscriptionSet>> sets;
  sets.reserve(owner->sets_.size());
  for (const auto& [role, set] : owner->sets_) {
    sets.push_back(set);
  }
  for (const auto& set : sets) {
    if (catalogEpoch != owner->catalogEpoch_) {
      return;
    }
    if (!owner->isCurrent(*set) || set->closed || set->failed ||
        set->draining) {
      continue;
    }
    std::optional<SwitchingSet> lanes;
    if (const auto* advertised = owner->catalog_.switchingSet(set->role)) {
      lanes = *advertised;
    }
    set->reconcile(*owner, std::move(lanes));
    if (catalogEpoch != owner->catalogEpoch_) {
      return;
    }
    if (!owner->isCurrent(*set) || set->closed || set->failed) {
      continue;
    }
    set->notifyCatalogChanged();
    if (catalogEpoch != owner->catalogEpoch_) {
      return;
    }
    if (!owner->isCurrent(*set) || set->closed || set->failed ||
        !set->switcher) {
      continue;
    }
    set->selectedGroup.reset();
    owner->select(*set);
    owner->updateRemovedLaneWait(*set);
  }
}

void MoQLaneManager::onCatalogDone(
    std::weak_ptr<MoQLaneManager> manager,
    PublishDoneStatusCode status) {
  auto owner = manager.lock();
  if (!owner) {
    return;
  }
  std::vector<std::shared_ptr<SubscriptionSet>> sets;
  sets.reserve(owner->sets_.size());
  for (const auto& [role, set] : owner->sets_) {
    sets.push_back(set);
  }
  for (const auto& set : sets) {
    if (!owner->isCurrent(*set) || set->closed || set->draining) {
      continue;
    }
    if (!set->track) {
      owner->unsubscribe(*set);
      continue;
    }
    if (status == PublishDoneStatusCode::TRACK_ENDED) {
      std::ignore = owner->drain(
          *set, PublishDone{set->requestID, status, 0, "catalog ended"});
      continue;
    }
    owner->close(*set);
    set->unsubscribeAllLanes();
    set->executor.add(
        std::bind_front(&MoQLaneManager::finishCatalogEnd, owner, set, status));
  }
}

void MoQLaneManager::finishCatalogEnd(
    std::shared_ptr<MoQLaneManager> manager,
    std::shared_ptr<SubscriptionSet> set,
    PublishDoneStatusCode status) {
  if (!manager->isCurrent(*set)) {
    return;
  }
  manager->unsubscribe(*set);
  std::ignore = set->client->publishDone(
      PublishDone{set->requestID, status, 0, "catalog ended"});
}

MoQLaneManager::~MoQLaneManager() {
  while (!sets_.empty()) {
    auto set = sets_.begin()->second;
    unsubscribe(*set);
  }
}

folly::coro::movable_task<Publisher::SubscribeResult> MoQLaneManager::subscribe(
    SubscribeRequest request,
    std::shared_ptr<TrackConsumer> client,
    Role role,
    std::shared_ptr<SwitchingPolicy> policy) {
  auto self = shared_from_this();
  if (abr_.stats) {
    abr_.stats->onVirtualSubscribe();
  }
  bool succeeded = false;
  auto startup = folly::makeGuard([&] {
    if (!succeeded && abr_.stats) {
      abr_.stats->onStartupFailed();
    }
  });
  if (auto error = catalog_.error()) {
    error->requestID = request.requestID;
    co_return folly::makeUnexpected(std::move(*error));
  }
  if (catalog_.terminalStatus()) {
    co_return makeSubscribeError(
        request.requestID, RequestErrorCode::DOES_NOT_EXIST, "catalog ended");
  }
  catalog_.setUpdateCallback(
      std::bind_front(&MoQLaneManager::onCatalogUpdate, weak_from_this()));
  catalog_.setTerminalCallback(
      std::bind_front(&MoQLaneManager::onCatalogDone, weak_from_this()));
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
  auto catalog = co_await folly::coro::co_awaitTry(
      catalog_.subscribe(request.requestID, request.params));
  if (catalog.hasException<folly::FutureTimeout>()) {
    if (abr_.stats) {
      abr_.stats->onStartupTimeout();
    }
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
  catalog_.reselectMissingCohort(role);
  if (!isCurrent(*set) || set->closed || set->failed) {
    co_return makeSubscribeError(
        request.requestID, RequestErrorCode::INTERNAL_ERROR, "ended");
  }
  if (!catalog_.switchingSet(role)) {
    co_return makeSubscribeError(
        request.requestID,
        RequestErrorCode::DOES_NOT_EXIST,
        "no lanes",
        std::chrono::milliseconds(1));
  }
  const TrackAlias alias{request.requestID.value};
  if (client->setTrackAlias(alias).hasError()) {
    co_return makeSubscribeError(
        request.requestID, RequestErrorCode::INTERNAL_ERROR, "track alias");
  }

  const auto initialDeadline = Clock::now() + abr_.initialLaneWait;
  std::string reason;
  while (true) {
    if (!isCurrent(*set) || set->closed || set->failed) {
      co_return makeSubscribeError(
          request.requestID, RequestErrorCode::INTERNAL_ERROR, "ended");
    }
    if (Clock::now() >= initialDeadline) {
      if (abr_.stats) {
        abr_.stats->onStartupTimeout();
      }
      co_return makeSubscribeError(
          request.requestID, RequestErrorCode::TIMEOUT, "no lane became ready");
    }
    if (!catalog_.switchingSet(role) && !set->liveGroup && !set->track) {
      set->switcher.reset();
      set->committedLiveInfo.reset();
      set->committedSetId.reset();
      set->init.reset();
      set->selectedGroup.reset();
      set->currentLaneState = CurrentLaneState::Available;
      set->unsubscribeAllLanes();
      if (!isCurrent(*set) || set->closed || set->failed) {
        continue;
      }
      catalog_.reselectMissingCohort(role);
      if (!isCurrent(*set) || set->closed || set->failed) {
        continue;
      }
    }
    const auto catalogEpoch = catalogEpoch_;
    auto catalogChanged = set->catalogChanged;
    const auto* lanes = catalog_.switchingSet(role);
    if (!lanes) {
      co_return makeSubscribeError(
          request.requestID,
          RequestErrorCode::DOES_NOT_EXIST,
          "no lanes",
          std::chrono::milliseconds(1));
    }
    const auto advertised = *lanes;
    auto candidates = advertised;
    auto candidateIt = candidates.lanes.begin();
    while (candidateIt != candidates.lanes.end()) {
      if (endedLanes_.contains(candidateIt->trackName)) {
        candidateIt = candidates.lanes.erase(candidateIt);
      } else {
        ++candidateIt;
      }
    }
    if (candidates.lanes.empty()) {
      co_return makeSubscribeError(
          request.requestID, RequestErrorCode::DOES_NOT_EXIST, "no lanes");
    }
    if (!set->switcher) {
      auto preferred = set->policy->initialLane(candidates);
      if (!isCurrent(*set) || set->closed || set->failed ||
          catalogEpoch != catalogEpoch_) {
        continue;
      }
      const auto* preferredInfo = candidates.find(preferred);
      if (!preferredInfo) {
        preferredInfo = &candidates.lanes.front();
        preferred = preferredInfo->trackName;
      }
      adoptBeforeData(*set, candidates, *preferredInfo);
    }
    for (const auto& candidate : candidates.lanes) {
      if (catalogEpoch != catalogEpoch_) {
        break;
      }
      if (!isAdvertised(role, candidate.trackName) ||
          set->subscribeLane(*this, candidate.trackName)) {
        continue;
      }
      if (!isCurrent(*set) || set->closed || set->failed ||
          catalogEpoch != catalogEpoch_) {
        break;
      }
      if (isAdvertised(role, candidate.trackName)) {
        co_return makeSubscribeError(
            request.requestID,
            RequestErrorCode::INTERNAL_ERROR,
            "session closed");
      }
    }
    if (!isCurrent(*set) || set->closed || set->failed ||
        catalogEpoch != catalogEpoch_) {
      continue;
    }
    auto ready = readyLanes(*set, candidates);
    const auto initial = set->findLane(set->switcher->liveLane());
    const bool keepInitialLane = initial && !initial->retiring &&
        !initial->subscription->ended() &&
        initial->subscription->state() != ManagedSubscription::State::Stopped &&
        candidates.find(initial->name);
    const auto initialExecution =
        set->liveGroup ? makeExecutionMetadata(*set, advertised) : std::nullopt;
    if (keepInitialLane) {
      const auto* live = ready.find(initial->name);
      ready.lanes =
          live ? std::vector<LaneInfo>{*live} : std::vector<LaneInfo>{};
    } else if (set->liveGroup) {
      if (initialExecution) {
        ready = readyReplacementLanes(*set, candidates, *initialExecution);
      } else {
        ready.lanes.clear();
      }
    }
    if (!ready.lanes.empty()) {
      auto lane =
          keepInitialLane ? initial->name : set->policy->initialLane(ready);
      if (!isCurrent(*set) || set->closed || set->failed ||
          catalogEpoch != catalogEpoch_) {
        continue;
      }
      const auto* info = ready.find(lane);
      if (!info) {
        info = &ready.lanes.front();
        lane = info->trackName;
      }
      auto selected = set->findLane(lane);
      if (!selected || !selected->subscription->ready()) {
        continue;
      }
      auto subscribed = co_await SubscriptionSet::awaitLane(selected);
      if (!isCurrent(*set) || set->closed || set->failed) {
        co_return makeSubscribeError(
            request.requestID, RequestErrorCode::INTERNAL_ERROR, "ended");
      }
      if (!set->isCurrentLane(selected)) {
        continue;
      }
      if (subscribed.hasError()) {
        reason = subscribed.error().reasonPhrase;
        continue;
      }
      if (catalogEpoch != catalogEpoch_ || selected->retiring ||
          !selected->subscription->ready()) {
        continue;
      }
      if (!set->liveGroup) {
        adoptBeforeData(*set, candidates, *info);
      } else if (set->switcher->liveLane() != lane) {
        if (liveLaneReady(*set) &&
            isAdvertised(role, set->switcher->liveLane())) {
          continue;
        }
        const auto source = set->switcher->liveLane();
        set->switcher->cancel(Clock::now());
        applyOutcomes(*set);
        if (!isCurrent(*set) || set->closed || set->failed ||
            catalogEpoch != catalogEpoch_ || !set->isCurrentLane(selected) ||
            set->switcher->liveLane() != source ||
            !selected->subscription->ready()) {
          continue;
        }
        const auto execution = makeExecutionMetadata(*set, advertised);
        if (set->currentLaneState != CurrentLaneState::Retired) {
          set->currentLaneState = CurrentLaneState::Unavailable;
        }
        SwitchPlan plan;
        plan.targetLane = lane;
        if (!execution ||
            !prepareSwitch(*set, *execution, plan, Clock::now())) {
          continue;
        }
      }
      if (!isCurrent(*set) || set->closed || set->failed ||
          catalogEpoch != catalogEpoch_ || !set->isCurrentLane(selected) ||
          selected->retiring || !selected->subscription->ready()) {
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
      if (abr_.describeLanes) {
        addLaneProperties(ok.extensions, candidates, *info);
      }
      auto handle = std::make_shared<VirtualHandle>(self, set, std::move(ok));
      pending.commit(std::move(selected), info->init);
      if (abr_.onStarted) {
        abr_.onStarted(*set->track, candidates);
      }
      if (!isCurrent(*set) || set->closed || set->failed) {
        co_return makeSubscribeError(
            request.requestID, RequestErrorCode::INTERNAL_ERROR, "ended");
      }
      succeeded = true;
      if (abr_.onStartupObserved) {
        abr_.onStartupObserved(
            {.requestID = set->requestID,
             .track = set->request.fullTrackName,
             .lane = *info,
             .hardSwitching = abr_.hardSwitching});
      }
      co_return handle;
    }
    std::vector<SubscriptionSet::LanePtr> waitingLanes;
    std::vector<folly::coro::movable_task<SubscriptionSet::InitialLaneResult>>
        waits;
    for (const auto& candidate : candidates.lanes) {
      if (keepInitialLane && candidate.trackName != initial->name) {
        continue;
      }
      if (set->liveGroup && candidate.trackName != set->switcher->liveLane() &&
          (!initialExecution ||
           !set->switcher->canSwitch(*initialExecution, candidate.trackName))) {
        continue;
      }
      auto lane = set->findLane(candidate.trackName);
      if (lane && !lane->retiring && !lane->subscription->ended() &&
          lane->subscription->state() != ManagedSubscription::State::Stopped) {
        waitingLanes.push_back(lane);
        waits.push_back(SubscriptionSet::awaitInitialLane(std::move(lane)));
      }
    }
    if (waits.empty()) {
      co_return makeSubscribeError(
          request.requestID,
          RequestErrorCode::INTERNAL_ERROR,
          std::move(reason));
    }
    waits.push_back(
        SubscriptionSet::awaitCatalogChange(std::move(catalogChanged)));
    auto waited = co_await folly::coro::co_awaitTry(
        folly::coro::timeout(
            folly::coro::collectAnyRange(std::move(waits)),
            std::chrono::ceil<std::chrono::milliseconds>(
                initialDeadline - Clock::now())));
    if (waited.hasException<folly::FutureTimeout>()) {
      if (abr_.stats) {
        abr_.stats->onStartupTimeout();
      }
      co_return makeSubscribeError(
          request.requestID, RequestErrorCode::TIMEOUT, "no lane became ready");
    }
    auto collected = std::move(waited).value();
    if (collected.first < waitingLanes.size() &&
        !set->isCurrentLane(waitingLanes[collected.first])) {
      continue;
    }
    auto next = std::move(collected.second);
    if (next.hasException()) {
      if (next.hasException<folly::OperationCancelled>()) {
        co_yield folly::coro::co_error(std::move(next).exception());
      }
      reason = next.exception().what().toStdString();
      continue;
    }
    auto subscribed = std::move(next).value();
    if (!subscribed) {
      continue;
    }
    if (subscribed->hasError()) {
      reason = subscribed->error().reasonPhrase;
    }
  }
}

Publisher::SubscribeResult MoQLaneManager::makeSubscribeError(
    RequestID requestID,
    RequestErrorCode code,
    std::string reason,
    std::optional<std::chrono::milliseconds> retryInterval) {
  return folly::makeUnexpected(
      SubscribeError{requestID, code, std::move(reason), retryInterval});
}

bool MoQLaneManager::isCurrent(const SubscriptionSet& set) const {
  auto found = sets_.find(set.role);
  return found != sets_.end() && found->second.get() == &set;
}

bool MoQLaneManager::isAdvertised(Role role, std::string_view name) const {
  const auto* lanes = catalog_.switchingSet(role);
  return lanes && lanes->find(name) && !endedLanes_.contains(name);
}

SwitchingSet MoQLaneManager::readyLanes(
    const SubscriptionSet& set,
    const SwitchingSet& lanes) {
  auto ready = lanes;
  ready.lanes.clear();
  for (const auto& lane : lanes.lanes) {
    const auto entry = set.findLane(lane.trackName);
    if (entry && !entry->retiring && entry->subscription->ready() &&
        !entry->subscription->trackEnded()) {
      ready.lanes.push_back(lane);
    }
  }
  return ready;
}

bool MoQLaneManager::liveLaneReady(const SubscriptionSet& set) {
  const auto live = set.findLane(set.switcher->liveLane());
  return live && !live->retiring && live->subscription->ready() &&
      !live->subscription->trackEnded();
}

bool MoQLaneManager::liveTrackEnded(const SubscriptionSet& set) {
  const auto live = set.findLane(set.switcher->liveLane());
  return live && live->subscription->trackEnded();
}

std::optional<SwitchingSet> MoQLaneManager::makeExecutionMetadata(
    const SubscriptionSet& set,
    const SwitchingSet& lanes) {
  if (set.currentLaneState != CurrentLaneState::Retired) {
    return lanes;
  }
  if (!set.committedLiveInfo || !set.committedSetId ||
      *set.committedSetId != lanes.id ||
      set.committedLiveInfo->trackName != set.switcher->liveLane()) {
    return std::nullopt;
  }
  auto execution = lanes;
  if (!execution.find(set.switcher->liveLane())) {
    execution.lanes.push_back(*set.committedLiveInfo);
  }
  return execution;
}

SwitchingSet MoQLaneManager::readyReplacementLanes(
    const SubscriptionSet& set,
    const SwitchingSet& lanes,
    const SwitchingSet& execution) {
  auto ready = readyLanes(set, lanes);
  auto candidate = ready.lanes.begin();
  while (candidate != ready.lanes.end()) {
    if (!set.switcher->canSwitch(execution, candidate->trackName)) {
      candidate = ready.lanes.erase(candidate);
    } else {
      ++candidate;
    }
  }
  return ready;
}

void MoQLaneManager::adoptBeforeData(
    SubscriptionSet& set,
    const SwitchingSet& lanes,
    const LaneInfo& lane) {
  if (set.liveGroup) {
    return;
  }
  const auto previous =
      set.switcher ? set.findLane(set.switcher->liveLane()) : nullptr;
  const auto name = lane.trackName;
  set.switcher.emplace(name, defaultMaxWait_, abr_.hardSwitching);
  set.rememberLiveLane(lanes, lane);
  set.currentLaneState = CurrentLaneState::Available;
  if (abr_.initializationMode == InitializationMode::PassThrough) {
    set.init.reset();
  } else {
    set.init = lane.init;
  }
  if (previous && previous->retiring && previous->name != name) {
    set.unsubscribeLane(previous);
  }
}

void MoQLaneManager::finishSelection(SubscriptionSet& set) {
  set.selecting = false;
}

void MoQLaneManager::onLaneReady(
    std::weak_ptr<MoQLaneManager> manager,
    std::weak_ptr<SubscriptionSet> set,
    std::weak_ptr<LaneEntry> lane) {
  auto owner = manager.lock();
  auto current = set.lock();
  auto entry = lane.lock();
  if (!owner || !current || !owner->isCurrent(*current) || current->closed ||
      current->failed || current->draining || !current->switcher ||
      !current->isCurrentLane(entry) || entry->retiring ||
      !entry->subscription->ready()) {
    return;
  }
  const auto* lanes = owner->catalog_.switchingSet(current->role);
  if (!lanes || !owner->isAdvertised(current->role, entry->name)) {
    return;
  }
  if (entry->name == current->switcher->liveLane()) {
    current->currentLaneState = CurrentLaneState::Available;
  }
  if (current->lane.empty()) {
    return;
  }
  current->selectedGroup.reset();
  owner->select(*current);
  owner->updateRemovedLaneWait(*current);
}

void MoQLaneManager::onLaneFailure(
    std::weak_ptr<MoQLaneManager> manager,
    std::weak_ptr<SubscriptionSet> set,
    std::weak_ptr<LaneEntry> lane,
    const MoQPublishError& error) {
  auto owner = manager.lock();
  auto current = set.lock();
  auto entry = lane.lock();
  if (owner && current && owner->isCurrent(*current) &&
      current->isCurrentLane(entry)) {
    owner->fail(*current, error);
  }
}

std::shared_ptr<ManagedSubscription> MoQLaneManager::makeSubscription(
    SubscriptionSet& set,
    const std::shared_ptr<LaneEntry>& lane) {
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
  request.fullTrackName = FullTrackName{broadcast_, lane->name};
  auto subscription = std::make_shared<ManagedSubscription>(
      proxy_,
      std::move(request),
      std::make_shared<LaneConsumer>(
          shared_from_this(), set.shared_from_this(), lane),
      set.executor,
      abr_.stats ? abr_.stats->getLaneSubscriptionStatsCallback() : nullptr);
  subscription->setDrainOnTrackEnd(true);
  subscription->setReadyCallback(
      std::bind_front(
          &MoQLaneManager::onLaneReady,
          weak_from_this(),
          set.weak_from_this(),
          std::weak_ptr(lane)));
  return subscription;
}

void MoQLaneManager::ensureSubscriptions(
    SubscriptionSet& set,
    const SwitchingSet& lanes) {
  if (!isCurrent(set) || set.closed || set.failed) {
    return;
  }
  const auto catalogEpoch = catalogEpoch_;
  for (const auto& lane : lanes.lanes) {
    if (catalogEpoch != catalogEpoch_) {
      return;
    }
    if (!isAdvertised(set.role, lane.trackName) ||
        set.subscribeLane(*this, lane.trackName)) {
      continue;
    }
    if (!isCurrent(set) || set.closed || set.failed ||
        catalogEpoch != catalogEpoch_ ||
        isAdvertised(set.role, lane.trackName)) {
      return;
    }
  }
}

folly::Expected<std::shared_ptr<SubgroupConsumer>, MoQPublishError>
MoQLaneManager::beginSubgroup(
    SubscriptionSet& set,
    const std::shared_ptr<LaneEntry>& lane,
    uint64_t group,
    uint64_t subgroup,
    Priority priority,
    BeginSubgroupOptions options) {
  if (!isCurrent(set) || set.closed || set.failed || !set.switcher ||
      !set.isCurrentLane(lane)) {
    return folly::makeUnexpected(
        MoQPublishError(MoQPublishError::CANCELLED, "unsubscribed"));
  }
  if (set.draining || lane->removalRequested) {
    auto dropped = std::make_shared<HeldSubgroup>(
        set.stopSource.getToken(), set.holdBudget, [](const MoQPublishError&) {
        });
    dropped->release(nullptr);
    return dropped;
  }
  const auto& name = lane->name;
  lane->largestReceivedGroup =
      std::max(group, lane->largestReceivedGroup.value_or(group));
  if (set.track && !set.liveGroup && set.switcher->liveLane() != name) {
    const auto live = set.findLane(set.switcher->liveLane());
    if ((!live || live->retiring || !live->subscription->ready()) &&
        !lane->retiring && isAdvertised(set.role, name)) {
      if (const auto* lanes = catalog_.switchingSet(set.role)) {
        if (const auto* adopted = lanes->find(name)) {
          adoptBeforeData(set, *lanes, *adopted);
          if (!isCurrent(set) || set.closed || set.failed ||
              !set.isCurrentLane(lane)) {
            return folly::makeUnexpected(
                MoQPublishError(MoQPublishError::CANCELLED, "unsubscribed"));
          }
        }
      }
    }
  }
  if (set.liveGroup && !set.lane.empty() &&
      requiresReplacement(set.currentLaneState)) {
    select(set);
    if (!isCurrent(set) || set.closed || set.failed ||
        !set.isCurrentLane(lane)) {
      return folly::makeUnexpected(
          MoQPublishError(MoQPublishError::CANCELLED, "unsubscribed"));
    }
  }
  auto& switcher = *set.switcher;
  const auto now = Clock::now();
  const auto deadline = switcher.deadline();
  bool eligible = !lane->subscription->trackEnded();
  if (name != switcher.liveLane()) {
    if (!options.beginsWithFirstObject) {
      lane->largestGroupWithDroppedSubgroups = std::max(
          group, lane->largestGroupWithDroppedSubgroups.value_or(group));
    }
    const auto* advertised = catalog_.switchingSet(set.role);
    const auto execution =
        advertised ? makeExecutionMetadata(set, *advertised) : std::nullopt;
    eligible = eligible && !lane->retiring && lane->subscription->ready() &&
        isAdvertised(set.role, name) && execution &&
        switcher.canSwitch(*execution, name);
    if (!eligible) {
      switcher.onLaneUnavailable(name, now);
    }
  }
  const bool groupAvailable = !lane->largestGroupWithDroppedSubgroups ||
      group > *lane->largestGroupWithDroppedSubgroups;
  const auto action = eligible && !(set.track && liveTrackEnded(set))
      ? switcher.onGroup(name, group, now, groupAvailable)
      : SwitchExecutor::Action::Drop;
  if (action == SwitchExecutor::Action::Forward) {
    set.liveGroup = std::max(group, set.liveGroup.value_or(group));
  } else if (action == SwitchExecutor::Action::Drop) {
    lane->largestGroupWithDroppedSubgroups =
        std::max(group, lane->largestGroupWithDroppedSubgroups.value_or(group));
  }
  applyOutcomes(set);
  if (!isCurrent(set) || set.closed || set.failed || !set.isCurrentLane(lane)) {
    return folly::makeUnexpected(
        MoQPublishError(MoQPublishError::CANCELLED, "unsubscribed"));
  }
  if (const auto held = switcher.deadline(); held && held != deadline) {
    set.executor.scheduleTimeout(
        &set.holdTimer,
        std::max(
            std::chrono::milliseconds(1),
            std::chrono::ceil<std::chrono::milliseconds>(
                *held - Clock::now())));
  }
  if (action == SwitchExecutor::Action::Forward) {
    return forwardSubgroup(
        set, lane, set.init, group, subgroup, priority, options);
  }
  auto consumer = std::make_shared<HeldSubgroup>(
      folly::cancellation_token_merge(
          set.stopSource.getToken(), lane->stopSource.getToken()),
      set.holdBudget,
      std::bind_front(
          &MoQLaneManager::onLaneFailure,
          weak_from_this(),
          set.weak_from_this(),
          std::weak_ptr(lane)));
  if (action == SwitchExecutor::Action::Hold) {
    if (set.held.size() >= abr_.holdLimits.subgroups) {
      const MoQPublishError error{
          MoQPublishError::TOO_FAR_BEHIND, "too many held subgroups"};
      fail(set, error);
      return folly::makeUnexpected(error);
    }
    set.held.push_back({lane, subgroup, priority, options, consumer});
  } else {
    consumer->release(nullptr);
  }
  return consumer;
}

folly::Expected<std::shared_ptr<SubgroupConsumer>, MoQPublishError>
MoQLaneManager::forwardSubgroup(
    SubscriptionSet& set,
    const std::shared_ptr<LaneEntry>& lane,
    std::shared_ptr<const folly::IOBuf> init,
    uint64_t group,
    uint64_t subgroup,
    Priority priority,
    BeginSubgroupOptions options) {
  auto opened = openSubgroup(
      *set.client,
      std::move(init),
      abr_.describeLanes ? &lane->name : nullptr,
      group,
      subgroup,
      priority,
      options);
  if (opened.hasError()) {
    return opened;
  }
  ++set.openSubgroups;
  ++lane->openSubgroups;
  return std::make_shared<ForwardedSubgroup>(
      std::move(opened.value()),
      [weak = weak_from_this(),
       weakSet = set.weak_from_this(),
       weakLane = std::weak_ptr(lane)] {
        auto manager = weak.lock();
        auto current = weakSet.lock();
        if (manager && current) {
          --current->openSubgroups;
          if (auto entry = weakLane.lock()) {
            --entry->openSubgroups;
            current->finishLaneDrain(entry);
          }
          manager->finishDrain(*current);
        }
      });
}

folly::Expected<folly::Unit, MoQPublishError> MoQLaneManager::drain(
    SubscriptionSet& set,
    PublishDone pubDone) {
  auto self = shared_from_this();
  auto current = set.shared_from_this();
  if (set.draining || set.closed) {
    return folly::unit;
  }
  set.draining = true;
  if (abr_.stats) {
    abr_.stats->onDrainStarted();
  }
  set.removedLaneTimer.cancelTimerCallback();
  set.removedLaneDeadline.reset();
  // The session releases VirtualHandle when it sends PUBLISH_DONE.
  set.drainOwner = self;
  if (auto session = set.downstreamSession.lock()) {
    set.drainCancelled.emplace(
        session->getCancelToken(),
        [weak = weak_from_this(), weakSet = set.weak_from_this()] {
          auto manager = weak.lock();
          auto subscription = weakSet.lock();
          if (manager && subscription) {
            manager->unsubscribe(*subscription);
          }
        });
  } else {
    unsubscribe(set);
    return folly::unit;
  }
  if (set.closed) {
    return folly::unit;
  }
  set.switcher->cancel(Clock::now());
  applyOutcomes(set);
  set.holdTimer.cancelTimerCallback();
  if (!isCurrent(set) || set.closed || set.failed) {
    return folly::unit;
  }
  std::vector<std::shared_ptr<ManagedSubscription>> subscriptions;
  for (const auto& [name, lane] : set.laneSubs) {
    subscriptions.push_back(lane->subscription);
  }
  for (const auto& subscription : subscriptions) {
    subscription->setRetryEnabled(false);
  }
  if (!isCurrent(set) || set.closed || set.failed) {
    return folly::unit;
  }
  auto result = set.client->publishDone(std::move(pubDone));
  if (result.hasError()) {
    unsubscribe(set);
    return result;
  }
  set.drainReady = true;
  if (isCurrent(set) && !set.closed && set.openSubgroups != 0) {
    set.executor.scheduleTimeout(
        &set.drainTimer,
        std::max(std::chrono::milliseconds(1), abr_.drainTimeout));
  }
  finishDrain(set);
  return result;
}

void MoQLaneManager::finishDrain(SubscriptionSet& set) {
  if (!isCurrent(set) || set.closed || !set.draining || !set.drainReady ||
      set.openSubgroups != 0 || set.drainCleanupScheduled) {
    return;
  }
  set.drainCleanupScheduled = true;
  if (abr_.stats) {
    abr_.stats->onDrainCompleted();
  }
  // The upstream forwarder still owns this subgroup during its FIN callback.
  set.executor.add(
      [self = shared_from_this(), current = set.shared_from_this()] {
        self->unsubscribe(*current);
      });
}

void MoQLaneManager::expireDrain(SubscriptionSet& set) {
  if (!isCurrent(set) || set.closed || !set.draining || !set.drainReady ||
      set.openSubgroups == 0) {
    return;
  }
  XLOG(WARN) << "[lane_manager] " << broadcast_.describe()
             << " drain=expired request=" << set.requestID
             << " openSubgroups=" << set.openSubgroups
             << " timeoutMs=" << abr_.drainTimeout.count();
  if (abr_.stats) {
    abr_.stats->onDrainTimeout();
  }
  unsubscribe(set);
}

void MoQLaneManager::expireHold(SubscriptionSet& set) {
  if (!isCurrent(set) || set.closed || set.failed || set.draining ||
      !set.switcher) {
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
            std::chrono::ceil<std::chrono::milliseconds>(
                *held - Clock::now())));
  }
  select(set);
}

void MoQLaneManager::updateRemovedLaneWait(SubscriptionSet& set) {
  if (!isCurrent(set) || set.closed || set.failed || set.draining ||
      !set.track || !set.switcher ||
      (!set.removedLaneDeadline &&
       set.currentLaneState != CurrentLaneState::Retired)) {
    return;
  }
  const auto live = set.findLane(set.switcher->liveLane());
  bool usable = live && !live->removalRequested &&
      (live->subscription->ready() || live->subscription->trackEnded());
  if (!usable) {
    if (const auto* lanes = catalog_.switchingSet(set.role)) {
      const auto execution = makeExecutionMetadata(set, *lanes);
      usable = execution &&
          !readyReplacementLanes(set, *lanes, *execution).lanes.empty();
    }
  }
  if (usable) {
    if (set.removedLaneDeadline) {
      if (abr_.stats) {
        abr_.stats->onReplacementWaitRecovered();
      }
      XLOG(DBG1) << "[lane_manager] " << broadcast_.describe()
                 << " removedLaneWait=cancelled request=" << set.requestID;
    }
    set.removedLaneDeadline.reset();
    set.removedLaneTimer.cancelTimerCallback();
    return;
  }
  if (set.removedLaneDeadline) {
    return;
  }
  set.removedLaneDeadline = Clock::now() + abr_.removedLaneWait;
  if (abr_.stats) {
    abr_.stats->onReplacementWaitStarted();
  }
  XLOG(DBG1) << "[lane_manager] " << broadcast_.describe()
             << " removedLaneWait=started request=" << set.requestID
             << " live=" << set.switcher->liveLane()
             << " timeoutMs=" << abr_.removedLaneWait.count();
  set.executor.scheduleTimeout(
      &set.removedLaneTimer,
      std::max(std::chrono::milliseconds(1), abr_.removedLaneWait));
}

void MoQLaneManager::expireRemovedLaneWait(SubscriptionSet& set) {
  updateRemovedLaneWait(set);
  if (!isCurrent(set) || set.closed || set.failed || set.draining ||
      !set.removedLaneDeadline) {
    return;
  }
  const auto remaining = *set.removedLaneDeadline - Clock::now();
  if (remaining > Clock::duration::zero()) {
    set.executor.scheduleTimeout(
        &set.removedLaneTimer,
        std::chrono::ceil<std::chrono::milliseconds>(remaining));
    return;
  }
  XLOG(DBG1) << "[lane_manager] " << broadcast_.describe()
             << " removedLaneWait=expired request=" << set.requestID
             << " live=" << set.switcher->liveLane();
  if (abr_.stats) {
    abr_.stats->onReplacementWaitTimeout();
  }
  unsubscribe(set);
  std::ignore = set.client->publishDone(
      PublishDone{
          set.requestID,
          PublishDoneStatusCode::SUBSCRIPTION_ENDED,
          0,
          "no replacement for removed lane"});
}

void MoQLaneManager::laneUnavailable(
    SubscriptionSet& set,
    const std::shared_ptr<LaneEntry>& lane) {
  if (!isCurrent(set) || set.closed || set.failed || set.draining ||
      !set.switcher || !set.isCurrentLane(lane)) {
    return;
  }
  const auto& name = lane->name;
  XLOG(DBG1) << "[lane_manager] " << broadcast_.describe()
             << " laneUnavailable=" << name
             << " live=" << set.switcher->liveLane()
             << " virtualRequest=" << set.requestID
             << " virtualSubscription=kept";
  const auto* lanes = catalog_.switchingSet(set.role);
  if (name == set.switcher->liveLane()) {
    if (lane->retiring || !lanes || !lanes->find(name)) {
      set.currentLaneState = CurrentLaneState::Retired;
    } else {
      const auto state = lane->subscription->state();
      if (state == ManagedSubscription::State::RetryWaiting ||
          state == ManagedSubscription::State::Ended ||
          state == ManagedSubscription::State::Stopped) {
        set.currentLaneState = CurrentLaneState::Unavailable;
      }
    }
  }
  set.switcher->onLaneUnavailable(name, Clock::now());
  applyOutcomes(set);
  if (!isCurrent(set) || set.closed || set.failed || !set.isCurrentLane(lane)) {
    return;
  }
  if (lane->retiring && !lane->subscription->ready()) {
    set.retireLane(*this, lane);
    if (!isCurrent(set) || set.closed || set.failed) {
      return;
    }
  }
  set.selectedGroup.reset();
  select(set);
  updateRemovedLaneWait(set);
}

void MoQLaneManager::laneEnded(
    SubscriptionSet& set,
    const std::shared_ptr<LaneEntry>& lane) {
  if (!isCurrent(set) || set.closed || set.failed || !set.isCurrentLane(lane)) {
    return;
  }
  const bool live = set.switcher && set.switcher->liveLane() == lane->name;
  if (live && set.track) {
    return;
  }
  if (live) {
    const auto* lanes = catalog_.switchingSet(set.role);
    set.currentLaneState = lanes && lanes->find(lane->name)
        ? CurrentLaneState::Unavailable
        : CurrentLaneState::Retired;
  }
  if (set.switcher) {
    const auto now = Clock::now();
    set.switcher->onLaneEnded(lane->name, now);
    if (live && set.switcher->deadline()) {
      set.switcher->cancel(now);
    }
    applyOutcomes(set);
  }
  if (!isCurrent(set) || set.closed || set.failed || !set.isCurrentLane(lane)) {
    return;
  }
  set.drainLane(lane);
  if (isCurrent(set) && !set.closed && !set.failed && set.track) {
    set.selectedGroup.reset();
    select(set);
    updateRemovedLaneWait(set);
  }
}

void MoQLaneManager::applyOutcomes(SubscriptionSet& set) {
  if (!isCurrent(set) || set.closed || !set.switcher) {
    return;
  }
  auto outcomes = set.switcher->takeOutcomes();
  for (const auto& outcome : outcomes) {
    recordSwitchOutcome(set, outcome);
  }
  if (outcomes.empty()) {
    return;
  }
  auto heldSubgroups = std::exchange(set.held, {});
  const auto replayInit = set.init;
  for (const auto& outcome : outcomes) {
    if (outcome.kind != SwitchOutcome::Kind::Committed ||
        outcome.targetLane != set.switcher->liveLane()) {
      continue;
    }
    const auto* lanes = catalog_.switchingSet(set.role);
    const auto* target = lanes ? lanes->find(outcome.targetLane) : nullptr;
    if (target) {
      set.rememberLiveLane(*lanes, *target);
      if (abr_.initializationMode == InitializationMode::PassThrough) {
        set.init.reset();
      } else {
        set.init = target->init;
      }
      if (liveLaneReady(set)) {
        set.currentLaneState = CurrentLaneState::Available;
      }
    }
    break;
  }
  set.holdTimer.cancelTimerCallback();
  for (const auto& outcome : outcomes) {
    if (!isCurrent(set) || set.closed) {
      return;
    }
    const bool committed = outcome.kind == SwitchOutcome::Kind::Committed;
    set.liveGroup =
        std::max(outcome.group, set.liveGroup.value_or(outcome.group));
    for (auto& held : std::exchange(heldSubgroups, {})) {
      std::shared_ptr<SubgroupConsumer> sent;
      auto lane = held.lane.lock();
      if (!committed && isCurrent(set) && !set.closed && !set.failed &&
          set.isCurrentLane(lane)) {
        auto opened = forwardSubgroup(
            set,
            lane,
            replayInit,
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
    if (committed) {
      const auto previous = set.findLane(outcome.fromLane);
      if (previous && previous->retiring &&
          previous->name != set.switcher->liveLane()) {
        set.drainLane(previous);
      }
    }
    if (!isCurrent(set) || set.closed || set.failed) {
      return;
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
  if (!isCurrent(set) || set.closed || set.draining ||
      std::exchange(set.failed, true)) {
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
  if (!isCurrent(set) || set.closed || set.failed || set.draining ||
      !set.switcher || set.lane.empty() || !set.liveGroup || set.selecting ||
      (set.track && liveTrackEnded(set))) {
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
  const auto catalogEpoch = catalogEpoch_;
  const auto* catalogLanes = catalog_.switchingSet(set.role);
  if (!catalogLanes) {
    return;
  }
  const auto lanes = *catalogLanes;
  ensureSubscriptions(set, lanes);
  if (!isCurrent(set) || set.closed || set.failed || !set.liveGroup ||
      catalogEpoch != catalogEpoch_) {
    return;
  }
  const auto now = Clock::now();
  const bool replacement = requiresReplacement(set.currentLaneState);
  const auto execution = makeExecutionMetadata(set, lanes);
  if (!execution) {
    return;
  }
  auto eligible = replacement ? readyReplacementLanes(set, lanes, *execution)
                              : readyLanes(set, lanes);
  if (eligible.lanes.empty()) {
    XLOG(DBG1) << "[lane_manager] " << broadcast_.describe()
               << " selection=no-ready-lanes live=" << switcher.liveLane()
               << " group=" << *set.liveGroup;
    return;
  }
  auto plan = set.policy->select(
      eligible, switcher.liveLane(), *set.liveGroup, now, set.currentLaneState);
  if (!isCurrent(set) || set.closed || set.failed ||
      catalogEpoch != catalogEpoch_ || (set.track && liveTrackEnded(set))) {
    return;
  }
  XLOG_IF(DBG1, replacement)
      << "[lane_manager] " << broadcast_.describe()
      << " recoverySelection live=" << switcher.liveLane() << " currentState="
      << (set.currentLaneState == CurrentLaneState::Retired ? "retired"
                                                            : "unavailable")
      << " readyLanes=" << eligible.lanes.size() << " group=" << *set.liveGroup
      << " target=" << (plan ? std::string_view(plan->targetLane) : "<hold>");
  if (plan && eligible.find(plan->targetLane)) {
    prepareSwitch(set, *execution, *plan, now);
  }
}

bool MoQLaneManager::prepareSwitch(
    SubscriptionSet& set,
    const SwitchingSet& lanes,
    const SwitchPlan& plan,
    Clock::time_point now) {
  if (set.draining) {
    return false;
  }
  auto target = set.findLane(plan.targetLane);
  if (target && !target->retiring && target->subscription->ready() &&
      isAdvertised(set.role, target->name) &&
      set.switcher->plan(lanes, plan, *set.liveGroup)) {
    XLOG(DBG1) << "[lane_manager] " << broadcast_.describe()
               << " switchPrepared from=" << set.switcher->liveLane()
               << " to=" << plan.targetLane << " group=" << *set.liveGroup;
    const SwitchOutcome outcome{
        SwitchOutcome::Kind::Prepared,
        set.switcher->liveLane(),
        plan.targetLane,
        *set.liveGroup,
        now};
    recordSwitchOutcome(
        set,
        outcome,
        abr_.hardSwitching
            ? std::nullopt
            : std::optional(plan.maxWait.value_or(defaultMaxWait_)),
        &lanes);
    notify(set, outcome);
    return true;
  }
  return false;
}

folly::coro::movable_task<Publisher::FetchResult> MoQLaneManager::fetch(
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
  if (set->closed || set->failed || set->draining) {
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
  auto lane = set->joiningLane;
  if (!lane) {
    co_return folly::makeUnexpected(
        FetchError{
            fetch.requestID,
            FetchErrorCode::DOES_NOT_EXIST,
            "initial lane unavailable"});
  }
  co_return co_await lane->subscription->subscribeWithJoiningFetch(
      std::move(fetch),
      std::make_shared<InitFetchConsumer>(
          std::move(client), set->initialInit, abr_.describeLanes));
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
  retired->unsubscribeAllLanes();
}

void MoQLaneManager::close(SubscriptionSet& set) {
  if (std::exchange(set.closed, true)) {
    return;
  }
  if ((abr_.stats || abr_.onSwitchObserved) && set.switcher) {
    if (auto cancelled = set.switcher->pendingCancellation(Clock::now())) {
      recordSwitchOutcome(set, *cancelled);
    }
  }
  if (set.track && abr_.stats) {
    abr_.stats->onVirtualClosed();
  }
  set.stopSource.requestCancellation();
  set.drainCancelled.reset();
  set.drainOwner.reset();
  set.holdTimer.cancelTimerCallback();
  set.drainTimer.cancelTimerCallback();
  set.removedLaneTimer.cancelTimerCallback();
  set.removedLaneDeadline.reset();
  set.holdBudget->closed = true;
  if (!set.initialLaneResolved.isFulfilled()) {
    set.initialLaneResolved.setValue();
  }
  set.notifyCatalogChanged();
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
      found->second->draining || !found->second->switcher ||
      found->second->lane.empty()) {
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
