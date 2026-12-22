/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <moxygen/samples/media_server/sources/FileMediaSourceResolver.h>

#include <folly/logging/xlog.h>

#include <utility>

namespace moxygen::media_server {

namespace {

constexpr uint32_t kFilePrDropPercent = 0;
constexpr uint64_t kFilePrDropSeed = 1;
constexpr uint64_t kFilePrSubgroupsPerGroup = 1;
static_assert(kFilePrDropPercent <= 100);

} // namespace

FileMediaSourceResolver::FileMediaSourceResolver(
    std::string catalogPath,
    std::chrono::milliseconds fragmentInterval,
    std::chrono::milliseconds catalogUpdateInterval,
    bool loop,
    const std::vector<std::string>& fileAliases,
    bool paceObjects)
    : source_(std::move(catalogPath), fragmentInterval, loop, paceObjects),
      catalogUpdateInterval_(catalogUpdateInterval),
      fileAliases_(fileAliases.begin(), fileAliases.end()) {
  XCHECK_GT(catalogUpdateInterval_.count(), 0);
}

bool FileMediaSourceResolver::isFileNamespace(const TrackNamespace& ns) const {
  if (ns.trackNamespace.empty()) {
    return false;
  }
  const auto& prefix = ns.trackNamespace.front();
  return prefix == "file" || prefix == "file_pr" || prefix == "file_abr" ||
      fileAliases_.contains(prefix);
}

bool FileMediaSourceResolver::isPartiallyReliableNamespace(
    const TrackNamespace& ns) {
  return !ns.trackNamespace.empty() && ns.trackNamespace.front() == "file_pr";
}

bool FileMediaSourceResolver::isAbrNamespace(const TrackNamespace& ns) {
  return !ns.trackNamespace.empty() && ns.trackNamespace.front() == "file_abr";
}

folly::coro::movable_task<std::shared_ptr<SegmentSource>>
FileMediaSourceResolver::openTrack(
    const TrackNamespace& ns,
    const std::string& trackName) {
  if (!isFileNamespace(ns)) {
    XLOG(WARN) << "[FileResolver] openTrack: not a file-backend namespace";
    co_return nullptr;
  }
  if (isAbrNamespace(ns) && trackName == kCatalogTrackName) {
    co_return source_.openAbrCatalog(catalogUpdateInterval_);
  }
  const bool partiallyReliable = isPartiallyReliableNamespace(ns);
  const uint32_t dropPercent = partiallyReliable ? kFilePrDropPercent : 0;
  const uint64_t subgroupsPerGroup =
      partiallyReliable ? kFilePrSubgroupsPerGroup : 1;
  co_return source_.openTrack(
      trackName,
      dropPercent,
      kFilePrDropSeed,
      partiallyReliable,
      subgroupsPerGroup);
}

} // namespace moxygen::media_server
