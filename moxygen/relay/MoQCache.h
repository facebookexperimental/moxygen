/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <folly/container/F14Set.h>
#include <folly/coro/Baton.h>
#include <folly/coro/Task.h>
#include <moxygen/MoQConsumers.h>
#include <moxygen/MoQFramer.h>
#include <moxygen/Publisher.h>
#include <moxygen/util/LocationIntervalSet.h>
#include <chrono>
#include <functional>

namespace moxygen {

// Default cache size limits
constexpr size_t kDefaultMaxCachedTracks = 100;
constexpr size_t kDefaultMaxCachedGroupsPerTrack = 3;
constexpr size_t kDefaultMaxCachedBytes = 10 * 1024 * 1024; // 10 MB
constexpr size_t kDefaultMinEvictionBytes = 100 * 1024;     // 100 KB

class MoQCache {
 public:
  using SteadyClock = std::chrono::steady_clock;
  using TimePoint = SteadyClock::time_point;

  explicit MoQCache(
      size_t maxCachedTracks = kDefaultMaxCachedTracks,
      size_t maxCachedGroupsPerTrack = kDefaultMaxCachedGroupsPerTrack,
      size_t maxCachedBytes = kDefaultMaxCachedBytes,
      size_t minEvictionBytes = kDefaultMinEvictionBytes)
      : maxCachedTracks_(maxCachedTracks),
        maxCachedGroupsPerTrack_(maxCachedGroupsPerTrack),
        maxCachedBytes_(maxCachedBytes),
        minEvictionBytes_(minEvictionBytes),
        clock_([]() { return SteadyClock::now(); }) {}

  // Returns a filter for a subscribe that writes objects to the cache and
  // passes to the next consumer
  std::shared_ptr<TrackConsumer> getSubscribeWriteback(
      const FullTrackName& ftn,
      std::shared_ptr<TrackConsumer> consumer);

  // Serves objects from the cache to the consumer.  If objects in the range are
  // not in cache, issue one-or-more FETCH'es upstream.  Objects fetched from
  // upstream are written back to the cache and passed to the consumer.
  //
  // MoQCache internally coalesces multiple concurrent upstream requests for the
  // same object.
  folly::coro::movable_task<Publisher::FetchResult> fetch(
      Fetch fetch,
      std::shared_ptr<FetchConsumer> consumer,
      std::shared_ptr<Publisher> upstream);

  void clear() {
    for (auto& [ftn, track] : cache_) {
      track->evicted = true;
    }
    cache_.clear();
    trackLRU_.clear();
    totalCachedBytes_ = 0;
  }

  bool hasTrack(const FullTrackName& ftn) const {
    return cache_.contains(ftn);
  }

  size_t size() const {
    return cache_.size();
  }

  // Helper for testing - checks if object is cached
  bool hasCachedObject(const FullTrackName& ftn, AbsoluteLocation obj) {
    auto it = cache_.find(ftn);
    if (it == cache_.end()) {
      return false;
    }
    return getCachedObjectMaybe(*it->second, obj, now()) != nullptr;
  }

  // Setters for testing - update cache limits and evict if necessary
  void setMaxCachedTracks(size_t maxTracks) {
    maxCachedTracks_ = maxTracks;
    // Evict tracks if now over limit
    while (maxCachedTracks_ > 0 && cache_.size() > maxCachedTracks_ &&
           !trackLRU_.empty()) {
      evictOldestTrackIfNeeded();
    }
  }

  void setMaxCachedBytes(size_t maxBytes) {
    maxCachedBytes_ = maxBytes;
    evictForByteLimitIfNeeded();
  }

  void setMinEvictionBytes(size_t minBytes) {
    minEvictionBytes_ = minBytes;
  }

  void setMaxCachedGroupsPerTrack(size_t maxGroups) {
    auto oldMax = maxCachedGroupsPerTrack_;
    maxCachedGroupsPerTrack_ = maxGroups;
    // Evict groups from all tracks if limit decreased
    if (maxGroups < oldMax) {
      for (auto& [ftn, track] : cache_) {
        evictOldestGroupsIfNeeded(*track);
      }
    }
  }

  void setMaxCacheDuration(
      const FullTrackName& ftn,
      std::chrono::milliseconds duration);
  void clearMaxCacheDuration(const FullTrackName& ftn);

  // Sets the default max cache duration applied to all tracks that do not have
  // a per-track duration set via setMaxCacheDuration(). Pass std::nullopt to
  // remove the default (objects never expire by default).
  void setDefaultMaxCacheDuration(
      std::optional<std::chrono::milliseconds> duration) {
    defaultMaxCacheDuration_ = duration;
  }
  std::optional<std::chrono::milliseconds> getDefaultMaxCacheDuration() const {
    return defaultMaxCacheDuration_;
  }

  // Largest Object and extensions as upstream reported them, from SUBSCRIBE_OK
  // or PUBLISH. A previously cached track otherwise trails upstream's Largest
  // until a new object arrives.
  void setTrackState(
      const FullTrackName& ftn,
      std::optional<AbsoluteLocation> largest,
      Extensions extensions);
  // Largest from REQUEST_UPDATE_OK, which does not carry track properties.
  void updateLargest(const FullTrackName& ftn, AbsoluteLocation largest);

  TimePoint now() const {
    return clock_();
  }

  void setClockForTesting(std::function<TimePoint()> clock) {
    clock_ = std::move(clock);
  }

  // Entry for single cached object
  struct CacheEntry {
    CacheEntry(
        uint64_t inSubgroup,
        ObjectStatus inStatus,
        Extensions inExtensions,
        Payload inPayload,
        size_t inPayloadSize,
        bool inComplete,
        bool inForwardingPreferenceIsDatagram = false,
        std::optional<uint8_t> inPriority = std::nullopt,
        TimePoint inCachedAt = TimePoint::min())
        : subgroup(inSubgroup),
          status(inStatus),
          extensions(std::move(inExtensions)),
          payload(std::move(inPayload)),
          payloadSize(inPayloadSize),
          complete(inComplete),
          forwardingPreferenceIsDatagram(inForwardingPreferenceIsDatagram),
          priority(inPriority),
          cachedAt(inCachedAt) {}

    uint64_t subgroup{0};
    ObjectStatus status;
    Extensions extensions;
    Payload payload;
    size_t payloadSize; // Cached byte count — avoids recomputing chain length
    bool complete{false};
    bool forwardingPreferenceIsDatagram{false};
    // Unset if the publisher did not set one.
    std::optional<uint8_t> priority;
    TimePoint cachedAt;
  };

 private:
  class SubscribeWriteback;
  class SubgroupWriteback;
  class FetchWriteback;
  class FetchHandle;
  struct CacheTrack; // Forward declaration for CacheGroup::cacheObject

  // Entry for a group
  struct CacheGroup {
    folly::F14FastMap<uint64_t, std::unique_ptr<CacheEntry>> objects;
    // TODO: may be redundant now that FetchRangeIterator::skipGaps() uses gap
    // data to advance past group boundaries. Consider removing along with
    // findGroupEndMaybe.
    uint64_t maxCachedObject{0};
    bool endOfGroup{false};
    // Track seen Prior Group ID Gap value for validation
    // (all objects in a group must have the same gap value)
    std::optional<uint64_t> seenPriorGroupIdGap;
    // Total payload bytes across all objects in this group
    size_t totalBytes{0};
    // LRU iterator - present if group is evictable (not in active fetch)
    folly::Optional<std::list<uint64_t>::iterator> lruIter_;
    // Writebacks and fetches writing this group. Subgroups of one group are
    // written concurrently, so the group is evictable only at zero.
    size_t pinCount{0};

    folly::Expected<folly::Unit, MoQPublishError> cacheObject(
        CacheTrack& track,
        uint64_t groupID,
        uint64_t subgroup,
        uint64_t objectID,
        ObjectStatus status,
        const Extensions& extensions,
        Payload payload,
        bool complete,
        bool forwardingPreferenceIsDatagram,
        std::optional<uint8_t> priority,
        TimePoint now);

    // Ends the group at lastObjectID, so later objects in it are gaps. Fails
    // if the group already holds an object past lastObjectID.
    folly::Expected<folly::Unit, MoQPublishError>
    markEndOfGroup(CacheTrack& track, uint64_t groupID, uint64_t lastObjectID);
  };

  // Map from fetch range start to (end, writeback). Supports O(log n)
  // range queries to find if a position is being fetched upstream.
  struct FetchInProgressEntry {
    AbsoluteLocation end;
    AbsoluteLocation progress;
    FetchWriteback* writeback{};
  };
  using FetchesInProgressMap =
      std::multimap<AbsoluteLocation, FetchInProgressEntry>;

  // FETCH_OK's End Location is exclusive: one past the last object in the
  // response.
  struct FetchOkEnd {
    AbsoluteLocation endLocation;
    bool endOfTrack{false};
  };

  struct CacheTrack {
    folly::F14FastMap<uint64_t, std::shared_ptr<CacheGroup>> groups;
    LocationIntervalSet gaps;
    LocationIntervalSet cachedContent;
    size_t liveWritebackCount{0};
    bool endOfTrack{false};
    std::optional<AbsoluteLocation> largestGroupAndObject;
    FetchesInProgressMap fetchesInProgress;
    // LRU iterator - present if track is evictable (not live, no active
    // fetches)
    folly::Optional<std::list<FullTrackName>::iterator> lruIter_;
    // Group LRU list for this track
    std::list<uint64_t> groupLRU;
    // Optional max cache duration for this track
    std::optional<std::chrono::milliseconds> maxCacheDuration;
    // Track-level extensions to include in FetchOk
    Extensions extensions;
    // Set by clear() — writebacks skip caching when true
    bool evicted{false};

    folly::Expected<folly::Unit, MoQPublishError> updateLargest(
        AbsoluteLocation current,
        bool endOfTrack = false);
    // The requested end, clamped to one past the track's Largest Object but
    // never below start.  Only clamped when the Largest is known.
    FetchOkEnd fetchOkEnd(AbsoluteLocation start, AbsoluteLocation exclusiveEnd)
        const;
    CacheGroup& getOrCreateGroup(uint64_t groupID);
    // Same as getOrCreateGroup but, when creating, evicts old groups to honor
    // the per-track group limit and inserts the new group into the LRU.
    CacheGroup& getOrCreateGroupWithEviction(uint64_t groupID, MoQCache& cache);

    // Process Prior Group ID Gap and Prior Object ID Gap extensions
    // and mark the NonExistent groups/objects accordingly
    folly::Expected<folly::Unit, MoQPublishError> processGapExtensions(
        uint64_t groupID,
        uint64_t objectID,
        const Extensions& objectExtensions);

    // Find the unprocessed FetchWriteback covering a location, or nullptr
    FetchWriteback* findFetchInProgress(AbsoluteLocation loc);

    // Returns true if track can be evicted (not live, no active fetches)
    bool canEvict() const {
      return liveWritebackCount == 0 && fetchesInProgress.empty();
    }

    // Insert a known-non-existent range into both gaps and cachedContent.
    // The two sets must stay aligned: cachedContent doubles as the union
    // (real objects + known gaps) used by skipUncached().
    void insertGap(AbsoluteLocation start, AbsoluteLocation end) {
      gaps.insert(start, end);
      cachedContent.insert(start, end);
    }
  };

  // Group-order-aware iterator for traversing groups (objects within groups
  // always ascending). Automatically skips over gaps.
  class FetchRangeIterator {
   public:
    FetchRangeIterator(
        AbsoluteLocation start,
        AbsoluteLocation end,
        GroupOrder order,
        std::shared_ptr<CacheTrack> track);

    AbsoluteLocation end();
    void next();
    void skipGaps();     // Skip over any gaps at current position
    void skipUncached(); // Skip to next cached content position
    void advanceTo(const AbsoluteLocation& loc);
    const AbsoluteLocation& operator*() const;
    const AbsoluteLocation* operator->() const;
    void invalidate();
    bool isValid() const;

    const AbsoluteLocation minLocation;
    const AbsoluteLocation maxLocation;
    const GroupOrder order;
    std::shared_ptr<CacheTrack> track;

   private:
    void advanceOne(); // Single step without gap skipping
    AbsoluteLocation current_;
    AbsoluteLocation end_;
    bool isValid_ = true;
    mutable uint64_t cachedGroupId_{kLocationMax.group};
    mutable std::shared_ptr<CacheGroup> cachedGroupPtr_{nullptr};
    mutable uint64_t cachedEndGroupId_{kLocationMax.group};
    mutable std::shared_ptr<CacheGroup> cachedEndGroupPtr_{nullptr};
    std::optional<uint64_t> findGroupEndMaybe(
        uint64_t groupId,
        uint64_t& cachedGroupId_,
        std::shared_ptr<CacheGroup>& cachedGroupPtr_) const;
    // Descending-mode helper: find the next cached position by jumping
    // to a lower group. Returns nullopt if no such position exists in
    // [minLocation, current_.group).
    std::optional<AbsoluteLocation> findPrevGroupCachedPosition() const;
  };

  folly::F14FastMap<
      FullTrackName,
      std::shared_ptr<CacheTrack>,
      FullTrackName::hash>
      cache_;

  // LRU list of evictable tracks (oldest at back)
  std::list<FullTrackName> trackLRU_;

  // Cache size limits
  size_t maxCachedTracks_;
  size_t maxCachedGroupsPerTrack_;
  size_t maxCachedBytes_;
  size_t minEvictionBytes_;
  size_t totalCachedBytes_{0};

  // Default max cache duration applied to tracks without a per-track duration.
  // std::nullopt means objects do not expire by default.
  std::optional<std::chrono::milliseconds> defaultMaxCacheDuration_;

  // Injectable clock for testing
  std::function<TimePoint()> clock_;

  // Returns:
  // Returns valid CacheEntry* on cache hit, nullptr on miss.
  // Caller (fetchImpl) is responsible for gap-skipping via FetchRangeIterator.
  CacheEntry*
  getCachedObjectMaybe(CacheTrack& track, AbsoluteLocation obj, TimePoint now);

  folly::coro::movable_task<Publisher::FetchResult> fetchImpl(
      std::shared_ptr<FetchHandle> fetchHandle,
      Fetch fetch,
      std::shared_ptr<CacheTrack> track,
      std::shared_ptr<FetchConsumer> consumer,
      std::shared_ptr<Publisher> upstream);

  folly::coro::movable_task<Publisher::FetchResult> fetchUpstream(
      std::shared_ptr<MoQCache::FetchHandle> fetchHandle,
      const AbsoluteLocation& fetchStart,
      const AbsoluteLocation& fetchEnd,
      bool lastObject,
      Fetch fetch,
      std::shared_ptr<CacheTrack> track,
      std::shared_ptr<FetchConsumer> consumer,
      std::shared_ptr<Publisher> upstream);

  folly::coro::movable_task<folly::Expected<folly::Unit, FetchError>>
  handleBlocked(std::shared_ptr<FetchConsumer> consumer, const Fetch& fetch);

  // A FETCH response has no END_OF_TRACK object, so the FETCH_OK flag is the
  // only way a fetch learns the track ended inside the range.
  static void recordUpstreamEndOfTrack(
      CacheTrack& track,
      const Publisher::FetchResult& upstreamResult);

  CacheTrack& getOrCreateTrack(const FullTrackName& ftn);

  // Track LRU management helpers
  void addTrackToLRU(const FullTrackName& ftn, CacheTrack& track);
  void removeTrackFromLRU(CacheTrack& track);
  void onTrackBecameEvictable(const FullTrackName& ftn);

  // Group LRU management helpers
  void addGroupToLRU(uint64_t groupID, CacheGroup& group, CacheTrack& track);
  void removeGroupFromLRU(CacheGroup& group, CacheTrack& track);
  // Claim/release a group for writing. Pinned groups are held out of the LRU
  // so eviction cannot free one under an open writeback or fetch.
  void pinGroup(CacheGroup& group, CacheTrack& track);
  void unpinGroup(uint64_t groupID, CacheGroup& group, CacheTrack& track);

  // Eviction methods
  bool evictOldestTrackIfNeeded();
  void evictTrack(const FullTrackName& ftn);
  void evictOldestGroupsIfNeeded(CacheTrack& track);
  void evictGroup(CacheTrack& track, uint64_t groupID);
  bool evictForByteLimitIfNeeded();

  // Wraps cacheObject() + byte accounting + eviction check
  folly::Expected<folly::Unit, MoQPublishError> cacheObjectAndUpdateBytes(
      CacheGroup& group,
      CacheTrack& track,
      uint64_t groupID,
      uint64_t subgroup,
      uint64_t objectID,
      ObjectStatus status,
      const Extensions& extensions,
      Payload payload,
      bool complete,
      bool forwardingPreferenceIsDatagram,
      std::optional<uint8_t> priority,
      TimePoint now);
};

} // namespace moxygen
