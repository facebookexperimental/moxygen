/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "moxygen/moqtest/Utils.h"

#include <folly/Conv.h>
#include <folly/String.h>
#include <algorithm>
#include <chrono>
#include <numeric>
#include <optional>

namespace moxygen {

const int kNumParams = 16;
const std::string kField0 = "moq-test-00";
const int kTestVariableExtensionMax = 20;

folly::Expected<folly::Unit, std::runtime_error> validateMoQTestParameters(
    const MoQTestParameters& track) {
  // Check if Forwarding Preference is valid (0-3) (Tuple Field 1)
  int forwardingPreferenceNumber = static_cast<int>(track.forwardingPreference);
  if (!(0 <= forwardingPreferenceNumber && forwardingPreferenceNumber <= 3)) {
    return folly::makeUnexpected(
        std::runtime_error("Invalid Forwarding Preference Value"));
  }

  // Check if Start Group and Start Object are less than last group and last
  // object (Tuple Fields 2 & 3)
  if (track.startGroup > track.lastGroupInTrack) {
    return folly::makeUnexpected(
        std::runtime_error("Start Group Exceeds Last Group in Track"));
  }

  if (track.startObject > track.lastObjectInTrack) {
    return folly::makeUnexpected(
        std::runtime_error("Start Object Exceeds Last Object in Track"));
  }

  // Check if Last Group in track field is within valid range (less than max)
  // (Tuple Field 4)
  if (track.lastGroupInTrack > static_cast<uint64_t>(pow(2, 62)) - 1) {
    return folly::makeUnexpected(
        std::runtime_error(
            "Last Group In Track field exceeds maximum allowed groups"));
  }

  // Check if Last Object is Less than Maximum allowed value (Tuple Field 5)
  uint64_t highestExpectedObjectId =
      (track.objectsPerGroup + static_cast<int>(track.sendEndOfGroupMarkers)) *
      track.objectIncrement;

  if (track.lastObjectInTrack > highestExpectedObjectId) {
    return folly::makeUnexpected(
        std::runtime_error(
            "Last Object In Track field exceeds maximum allowed objects"));
  }

  // Checks for Tuple Field 10
  if (track.groupIncrement == 0) {
    return folly::makeUnexpected(
        std::runtime_error("Group Increment Cannot Be Zero"));
  }

  // Checks for Tuple Field 11
  if (track.objectIncrement == 0) {
    return folly::makeUnexpected(
        std::runtime_error("Object Increment Cannot Be Zero"));
  }

  return folly::Unit();
}

folly::Expected<moxygen::TrackNamespace, std::runtime_error>
convertMoqTestParamToTrackNamespace(const MoQTestParameters& params) {
  auto validateResult = validateMoQTestParameters(params);
  if (!validateResult) {
    return folly::makeUnexpected(validateResult.error());
  }

  // Only asked of a track we are about to request: our deadlines scale with
  // the frequency, so an unbounded one is an unbounded run.  A peer asking us
  // to publish one is still conformant, so this is not in the validator.
  if (params.objectFrequency > kMaxObjectFrequencyMs) {
    return folly::makeUnexpected(
        std::runtime_error("Object Frequency Exceeds One Minute"));
  }

  TrackNamespace trackNamespace({
      kField0,
      std::to_string(static_cast<int>(params.forwardingPreference)),
      std::to_string(params.startGroup),
      std::to_string(params.startObject),
      std::to_string(params.lastGroupInTrack),
      std::to_string(params.lastObjectInTrack),
      std::to_string(params.objectsPerGroup),
      std::to_string(params.sizeOfObjectZero),
      std::to_string(params.sizeOfObjectGreaterThanZero),
      std::to_string(params.objectFrequency),
      std::to_string(params.groupIncrement),
      std::to_string(params.objectIncrement),
      std::to_string(static_cast<int>(params.sendEndOfGroupMarkers)),
      std::to_string((params.testIntegerExtension)),
      std::to_string((params.testVariableExtension)),
      std::to_string(params.publisherDeliveryTimeout),
  });
  return trackNamespace;
}

folly::Expected<moxygen::MoQTestParameters, std::runtime_error>
convertTrackNamespaceToMoqTestParam(TrackNamespace* track) {
  // Check if TrackNamespace is of length 16
  if ((track->trackNamespace).size() != kNumParams) {
    return folly::makeUnexpected(
        std::runtime_error("TrackNamespace is not of length 16"));
  }
  // Check if TrackNamespace is correct protocol (Tuple Field 0)
  if ((track->trackNamespace)[0] != kField0) {
    return folly::makeUnexpected(
        std::runtime_error("Tuple element 0 is not moq-test-00"));
  }

  // Create Empty MoQTestParameters
  MoQTestParameters params = MoQTestParameters();

  // Assign values to appropriate positions in params
  try {
    params.forwardingPreference =
        ForwardingPreference(std::stoi((track->trackNamespace)[1]));
    params.startGroup = std::stoull((track->trackNamespace)[2]);
    params.startObject = std::stoull((track->trackNamespace)[3]);
    params.lastGroupInTrack = std::stoull((track->trackNamespace)[4]);
    params.lastObjectInTrack = std::stoull((track->trackNamespace)[5]);
    params.objectsPerGroup = std::stoull((track->trackNamespace)[6]);
    params.sizeOfObjectZero = std::stoull((track->trackNamespace)[7]);
    params.sizeOfObjectGreaterThanZero =
        std::stoull((track->trackNamespace)[8]);
    params.objectFrequency = std::stoull((track->trackNamespace)[9]);
    params.groupIncrement = std::stoull((track->trackNamespace)[10]);
    params.objectIncrement = std::stoull((track->trackNamespace)[11]);
    params.sendEndOfGroupMarkers =
        static_cast<bool>(std::stoi((track->trackNamespace)[12]));
    params.testIntegerExtension = (std::stoi((track->trackNamespace)[13]));
    params.testVariableExtension = (std::stoi((track->trackNamespace)[14]));
    params.publisherDeliveryTimeout = std::stoull((track->trackNamespace)[15]);
  } catch (const std::exception& e) {
    return folly::makeUnexpected(
        std::runtime_error(
            "Error Converting TrackNamespace String value to Digit: " +
            std::string(e.what())));
  }

  // Check if the new params is Valid
  auto res = validateMoQTestParameters(params);
  if (res.hasError()) {
    return folly::makeUnexpected(
        std::runtime_error("MoQTestParameters was created, but is invalid."));
  }

  return params;
}

std::vector<Extension> getExtensions(
    int integerExtensionId,
    int variableExtensionId) {
  std::vector<Extension> extensions;
  if (integerExtensionId >= 0) {
    uint64_t randomNumber = std::rand();
    Extension ext{static_cast<uint64_t>(2 * integerExtensionId), randomNumber};
    extensions.push_back(ext);
  }
  if (variableExtensionId >= 0) {
    uint64_t randomNumber = std::rand() % kTestVariableExtensionMax + 1;
    auto buf = folly::IOBuf::create(randomNumber);
    buf->append(randomNumber);
    Extension ext{
        static_cast<uint64_t>(2 * variableExtensionId + 1), {std::move(buf)}};
    extensions.push_back(ext);
  }
  return extensions;
}

std::optional<int64_t> appendSendTime(
    std::vector<Extension>& extensions,
    const TrackTimestampInfo& timestampInfo,
    AbsoluteLocation location,
    std::chrono::system_clock::time_point sendTime) {
  auto now = timestampInfo.fromWallClock(sendTime);
  if (!now) {
    return std::nullopt;
  }
  auto property =
      timestampInfo.objectProperty(location.group, location.object, *now);
  if (property.hasError() || !property->has_value()) {
    return std::nullopt;
  }
  extensions.push_back(std::move(**property));
  if (!timestampInfo.mapping) {
    return std::nullopt;
  }
  return zigzagDecode(extensions.back().intValue);
}

std::optional<TrackTimestampInfo> scheduleTimestampInfo(
    const MoQTestParameters& params,
    std::chrono::system_clock::time_point start) {
  if (params.objectFrequency == 0 || params.objectIncrement == 0 ||
      params.groupIncrement == 0) {
    return std::nullopt;
  }
  const uint64_t objectsPerGroup =
      (lastObjectInGroup(params) - params.startObject) /
          params.objectIncrement +
      1;
  // 100us ticks keep the usual pacing jitter within a 1-byte correction.
  constexpr uint64_t kBaseTimescale = 10'000;
  constexpr uint64_t kTicksPerMs = kBaseTimescale / 1000;
  uint64_t objectUnits = 0;
  uint64_t groupUnits = 0;
  if (__builtin_mul_overflow(
          params.objectFrequency, kTicksPerMs, &objectUnits) ||
      __builtin_mul_overflow(objectsPerGroup, objectUnits, &groupUnits)) {
    return std::nullopt;
  }
  // The timescale is kBaseTimescale times the smallest k that keeps both
  // multipliers integral.
  auto factor = [](uint64_t units, uint64_t increment) {
    return increment / std::gcd(units, increment);
  };
  const uint64_t objectFactor = factor(objectUnits, params.objectIncrement);
  const uint64_t groupFactor = factor(groupUnits, params.groupIncrement);
  uint64_t k = 0;
  if (__builtin_mul_overflow(
          objectFactor / std::gcd(objectFactor, groupFactor),
          groupFactor,
          &k)) {
    return std::nullopt;
  }

  TrackTimestampInfo info;
  TimestampMapping mapping;
  uint64_t objectTicks = 0;
  uint64_t groupTicks = 0;
  uint64_t startOffset = 0;
  if (__builtin_mul_overflow(kBaseTimescale, k, &info.timescale) ||
      __builtin_mul_overflow(objectUnits, k, &objectTicks) ||
      __builtin_mul_overflow(groupUnits, k, &groupTicks)) {
    return std::nullopt;
  }
  mapping.objectMultiplier = objectTicks / params.objectIncrement;
  mapping.groupMultiplier = groupTicks / params.groupIncrement;
  mapping.baseGroup = params.startGroup;
  auto startTicks = info.fromWallClock(start);
  // The base is startObject Objects earlier, because Object IDs start there.
  if (!startTicks ||
      __builtin_mul_overflow(
          params.startObject, mapping.objectMultiplier, &startOffset) ||
      *startTicks < startOffset) {
    return std::nullopt;
  }
  mapping.baseTimestamp = *startTicks - startOffset;
  // Every Object must map in range, even when a FETCH sends it at track start.
  const auto lastObject = lastObjectInGroup(params);
  if (mapping.timestamp(params.lastGroupInTrack, lastObject).hasError() ||
      mapping.correction(params.lastGroupInTrack, lastObject, *startTicks)
          .hasError()) {
    return std::nullopt;
  }
  info.mapping = mapping;
  return info;
}

std::optional<uint64_t> objectLatencyMs(
    const TrackTimestampInfo& timestampInfo,
    const ObjectHeader& header) {
  auto timestamp = timestampInfo.objectTimestamp(header);
  if (timestamp.hasError() || !timestamp->has_value()) {
    return std::nullopt;
  }
  auto sent = timestampInfo.toWallClock(**timestamp);
  auto now = std::chrono::system_clock::now();
  if (!sent || *sent > now) {
    return std::nullopt;
  }
  return std::chrono::duration_cast<std::chrono::milliseconds>(now - *sent)
      .count();
}

uint8_t publisherPriorityForGroup(uint64_t groupNumber) {
  return kMoQTestPublisherPriority + (groupNumber % 2);
}

int getObjectSize(uint64_t objectId, MoQTestParameters* params) {
  if (objectId == params->startObject) {
    return params->sizeOfObjectZero;
  } else {
    return params->sizeOfObjectGreaterThanZero;
  }
}

namespace {

bool trackHasExtensions(
    const MoQTestParameters& params,
    bool includeTimestampExtension) {
  return params.testIntegerExtension >= 0 ||
      params.testVariableExtension >= 0 || includeTimestampExtension;
}

uint64_t firstObjectInSubgroup(
    const MoQTestParameters& params,
    uint64_t subgroupID) {
  switch (params.forwardingPreference) {
    case ForwardingPreference::ONE_SUBGROUP_PER_OBJECT:
      return subgroupID;
    case ForwardingPreference::TWO_SUBGROUPS_PER_GROUP:
      // Subgroup 0 carries the even object IDs and subgroup 1 the odd ones, so
      // the subgroup that doesn't match startObject's parity starts one
      // increment later.
      return (subgroupID % 2 == params.startObject % 2)
          ? params.startObject
          : params.startObject + params.objectIncrement;
    case ForwardingPreference::ONE_SUBGROUP_PER_GROUP:
    case ForwardingPreference::DATAGRAM:
      break;
  }
  return params.startObject;
}

} // namespace

bool subgroupCarriesLastObject(
    const MoQTestParameters& params,
    uint64_t subgroupID) {
  switch (params.forwardingPreference) {
    case ForwardingPreference::ONE_SUBGROUP_PER_OBJECT:
      return subgroupID == lastObjectInGroup(params);
    case ForwardingPreference::TWO_SUBGROUPS_PER_GROUP:
      return subgroupID == lastObjectInGroup(params) % 2;
    case ForwardingPreference::ONE_SUBGROUP_PER_GROUP:
    case ForwardingPreference::DATAGRAM:
      break;
  }
  // The group's only subgroup necessarily carries its last object
  return true;
}

uint64_t lastObjectInGroup(const MoQTestParameters& params) {
  if (params.lastObjectInTrack <= params.startObject) {
    return params.startObject;
  }
  auto steps =
      (params.lastObjectInTrack - params.startObject) / params.objectIncrement;
  return params.startObject + steps * params.objectIncrement;
}

BeginSubgroupOptions subgroupOptionsFor(
    const MoQTestParameters& params,
    uint64_t subgroupID,
    bool includeTimestampExtension) {
  const auto firstObject = firstObjectInSubgroup(params, subgroupID);
  BeginSubgroupOptions options;
  options.subgroupIDFormat = subgroupID == 0 ? SubgroupIDFormat::Zero
      : subgroupID == firstObject            ? SubgroupIDFormat::FirstObject
                                             : SubgroupIDFormat::Present;
  options.includeExtensions =
      trackHasExtensions(params, includeTimestampExtension);
  options.containsLastInGroup = subgroupCarriesLastObject(params, subgroupID);
  // The test server always opens a fresh subgroup and writes it from its first
  // object; it never resumes one published elsewhere.
  options.beginsWithFirstObject = true;
  return options;
}

bool firstObjectSignalMissing(
    uint64_t draftMajor,
    bool expectSignal,
    const BeginSubgroupOptions& options,
    uint64_t group,
    std::optional<uint64_t> seededGroup) {
  return expectSignal && draftMajor >= 18 && !options.beginsWithFirstObject &&
      seededGroup != group;
}

namespace {

// Smallest value on the grid `base + k * increment` that is >= `value`.
uint64_t snapUp(uint64_t value, uint64_t base, uint64_t increment) {
  if (value <= base) {
    return base;
  }
  return base + ((value - base + increment - 1) / increment) * increment;
}

// Largest value on the grid `base + k * increment` that is <= `value`.
// `value` must be >= `base`.
uint64_t snapDown(uint64_t value, uint64_t base, uint64_t increment) {
  return base + ((value - base) / increment) * increment;
}

// The (group, object) lattice a set of track parameters generates.
struct TrackGrid {
  uint64_t firstGroup;
  uint64_t lastGroup;
  uint64_t groupIncrement;
  uint64_t firstObject;
  uint64_t lastObject;
  uint64_t objectIncrement;
};

TrackGrid trackGrid(const MoQTestParameters& params) {
  return TrackGrid{
      params.startGroup,
      snapDown(
          params.lastGroupInTrack, params.startGroup, params.groupIncrement),
      params.groupIncrement,
      params.startObject,
      lastObjectInGroup(params),
      params.objectIncrement};
}

// First location the grid generates at or after `loc`, or nullopt if `loc` is
// past the end of the track.
std::optional<AbsoluteLocation> snapLocationUp(
    const TrackGrid& grid,
    AbsoluteLocation loc) {
  auto group = snapUp(loc.group, grid.firstGroup, grid.groupIncrement);
  uint64_t object = grid.firstObject;
  if (group == loc.group) {
    object = snapUp(loc.object, grid.firstObject, grid.objectIncrement);
    if (object > grid.lastObject) {
      group += grid.groupIncrement;
      object = grid.firstObject;
    }
  }
  if (group > grid.lastGroup) {
    return std::nullopt;
  }
  return AbsoluteLocation{group, object};
}

// On the wire an end object of 0 asks for all of the end group; every other
// value is already one past the last object.
AbsoluteLocation toExclusiveEnd(AbsoluteLocation wireEnd) {
  if (wireEnd.object != 0) {
    return wireEnd;
  }
  return wireEnd.nextGroup().value_or(kLocationMax);
}

// Last location the grid generates at or before `loc`, or nullopt if `loc` is
// before the start of the track.
std::optional<AbsoluteLocation> snapLocationDown(
    const TrackGrid& grid,
    AbsoluteLocation loc) {
  if (loc.group < grid.firstGroup) {
    return std::nullopt;
  }
  if (loc.group > grid.lastGroup) {
    return AbsoluteLocation{grid.lastGroup, grid.lastObject};
  }
  auto group = snapDown(loc.group, grid.firstGroup, grid.groupIncrement);
  if (group == loc.group) {
    if (loc.object >= grid.firstObject) {
      return AbsoluteLocation{
          group,
          std::min(
              snapDown(loc.object, grid.firstObject, grid.objectIncrement),
              grid.lastObject)};
    }
    if (group == grid.firstGroup) {
      return std::nullopt;
    }
    group -= grid.groupIncrement;
  }
  return AbsoluteLocation{group, grid.lastObject};
}

} // namespace

ForwardingPreference fetchForwardingPreference(
    ForwardingPreference preference) {
  return preference == ForwardingPreference::DATAGRAM
      ? ForwardingPreference::ONE_SUBGROUP_PER_GROUP
      : preference;
}

uint64_t fetchSubgroupID(const MoQTestParameters& params, uint64_t objectID) {
  switch (fetchForwardingPreference(params.forwardingPreference)) {
    case ForwardingPreference::ONE_SUBGROUP_PER_OBJECT:
      return objectID;
    case ForwardingPreference::TWO_SUBGROUPS_PER_GROUP:
      return objectID % 2;
    case ForwardingPreference::ONE_SUBGROUP_PER_GROUP:
    case ForwardingPreference::DATAGRAM:
      break;
  }
  return 0;
}

StandaloneFetch wholeTrackFetch(const MoQTestParameters& params) {
  return StandaloneFetch(
      AbsoluteLocation{params.startGroup, params.startObject},
      AbsoluteLocation{params.lastGroupInTrack, 0});
}

AbsoluteLocation fetchEndLocation(
    const MoQTestParameters& params,
    const StandaloneFetch& fetch) {
  const auto grid = trackGrid(params);
  const AbsoluteLocation trackStart{grid.firstGroup, grid.firstObject};
  const AbsoluteLocation trackEnd{grid.lastGroup, grid.lastObject + 1};
  const auto end = std::min(toExclusiveEnd(fetch.end), trackEnd);
  // A range that ends before the track begins delivers nothing, the mirror of
  // one that begins after the track ends.
  if (end <= trackStart) {
    return fetch.start;
  }
  return std::max(end, fetch.start);
}

MoQTestFetchWindow resolveFetchWindow(
    const MoQTestParameters& params,
    const StandaloneFetch& fetch) {
  const auto grid = trackGrid(params);
  MoQTestFetchWindow window;
  window.firstObjectPerGroup = grid.firstObject;
  window.lastObjectPerGroup = grid.lastObject;

  // toExclusiveEnd folds in "an end object of 0 selects the whole end group";
  // the location before that end is the last one requested.
  const auto requestedLast = toExclusiveEnd(fetch.end).prev();

  const auto first = snapLocationUp(grid, fetch.start);
  const auto last =
      requestedLast ? snapLocationDown(grid, *requestedLast) : std::nullopt;
  if (!first || !last || *last < *first) {
    return window;
  }

  window.first = *first;
  window.last = *last;
  window.endOfTrack =
      *last == AbsoluteLocation{grid.lastGroup, grid.lastObject};
  return window;
}

MoQTestFetchWindow resolveFetchWindow(const MoQTestParameters& params) {
  return resolveFetchWindow(params, wholeTrackFetch(params));
}

std::set<std::pair<uint64_t, uint64_t>> expectedObjectsIn(
    const MoQTestParameters& params,
    const MoQTestFetchWindow& window) {
  std::set<std::pair<uint64_t, uint64_t>> objects;
  for (uint64_t group = window.first.group; group <= window.last.group;
       group += params.groupIncrement) {
    const uint64_t lastObject = window.lastObjectIn(group);
    for (uint64_t object = window.firstObjectIn(group); object <= lastObject;
         object += params.objectIncrement) {
      objects.insert({group, object});
    }
  }
  return objects;
}

folly::Expected<AbsoluteLocation, std::runtime_error> parseLocation(
    const std::string& value) {
  std::vector<folly::StringPiece> parts;
  folly::split(',', value, parts);
  if (parts.size() == 2) {
    auto group = folly::tryTo<uint64_t>(parts[0]);
    auto object = folly::tryTo<uint64_t>(parts[1]);
    if (group.hasValue() && object.hasValue()) {
      return AbsoluteLocation{group.value(), object.value()};
    }
  }
  return folly::makeUnexpected(
      std::runtime_error(
          folly::to<std::string>(
              "expected \"group,object\", got \"", value, "\"")));
}

// Extension Validation Helper Functions
bool validateExtensionSize(
    std::vector<Extension> extensions,
    MoQTestParameters* params) {
  return extensions.size() ==
      static_cast<size_t>(params->testIntegerExtension >= 0) +
      static_cast<size_t>(params->testVariableExtension >= 0);
}

bool validateIntExtensions(Extension intExt, MoQTestParameters* params) {
  if (params->testIntegerExtension < 0) {
    return false;
  }
  return intExt.type == static_cast<uint64_t>(2 * params->testIntegerExtension);
}

bool validateVarExtensions(Extension varExt, MoQTestParameters* params) {
  if (params->testVariableExtension < 0) {
    return false;
  }
  return (
      varExt.type ==
      static_cast<uint64_t>(2 * params->testVariableExtension + 1));
}

namespace {
constexpr size_t kPayloadPeriod = 1 << 16;

const std::string& payloadPattern() {
  static const std::string pattern = [] {
    std::string p(kPayloadPeriod, 't');
    for (size_t offset = 0; offset < kPayloadPeriod; offset += 256) {
      p[offset] = static_cast<char>(offset >> 8);
    }
    return p;
  }();
  return pattern;
}
} // namespace

std::unique_ptr<folly::IOBuf> makePayload(size_t objectSize) {
  const auto& pattern = payloadPattern();
  auto payload = folly::IOBuf::wrapBuffer(
      pattern.data(), std::min(kPayloadPeriod, objectSize));
  for (size_t offset = kPayloadPeriod; offset < objectSize;
       offset += kPayloadPeriod) {
    payload->appendToChain(
        folly::IOBuf::wrapBuffer(
            pattern.data(), std::min(kPayloadPeriod, objectSize - offset)));
  }
  return payload;
}

size_t findPayloadMismatch(const folly::IOBuf* payload) {
  if (!payload) {
    return 0;
  }
  auto pattern = reinterpret_cast<const uint8_t*>(payloadPattern().data());
  size_t offset = 0;
  for (auto range : *payload) {
    while (!range.empty()) {
      size_t patternOffset = offset % kPayloadPeriod;
      size_t len = std::min(range.size(), kPayloadPeriod - patternOffset);
      auto end = range.begin() + len;
      auto it =
          std::mismatch(range.begin(), end, pattern + patternOffset).first;
      if (it != end) {
        return offset + (it - range.begin());
      }
      offset += len;
      range.advance(len);
    }
  }
  return offset;
}

// Payload Validation Helper Function
bool validatePayload(int objectSize, const folly::IOBuf* payload) {
  size_t length = payload ? payload->computeChainDataLength() : 0;
  return objectSize >= 0 && length == static_cast<size_t>(objectSize) &&
      findPayloadMismatch(payload) == length;
}
} // namespace moxygen
