/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <folly/Expected.h>
#include <folly/hash/Hash.h>
#include <folly/io/IOBuf.h>
#include <folly/logging/xlog.h>
#include <proxygen/lib/http/webtransport/WebTransport.h>
#include <algorithm>
#include <limits>
#include <optional>
#include <vector>

namespace moxygen {

//////// Constants ////////
const size_t kMaxNamespaceLength = 32;
const uint8_t kDefaultPriority = 128;
const uint64_t kMaxPriority = 255;

// From QUIC, until MOQ supports 64 bit varint
constexpr uint64_t kEightByteLimit = 0x3FFFFFFFFFFFFFFF;

// Extension types
const uint64_t kImmutableExtensionType = 0xB;
const uint64_t kPriorGroupIdGapExtensionType = 0x3C;
const uint64_t kPriorObjectIdGapExtensionType = 0x3E;

// Track Property Extension Types
constexpr uint64_t kDeliveryTimeoutExtensionType = 0x02;
constexpr uint64_t kMaxCacheDurationExtensionType = 0x04;
constexpr uint64_t kPublisherPriorityExtensionType = 0x0E;
constexpr uint64_t kPublisherGroupOrderExtensionType = 0x22;
constexpr uint64_t kDynamicGroupsExtensionType = 0x30;

// End of Range serialization flags (MOQT spec)
// Used in FETCH responses to indicate ranges of missing/unknown objects
constexpr uint64_t kSerializationFlagEndOfNonExistentRange = 0x8C;
constexpr uint64_t kSerializationFlagEndOfUnknownRange = 0x10C;

// The kind of range that a FETCH End of Range marker closes.
enum class FetchRangeEnd : uint8_t { NonExistent, Unknown, TimedOut };

//////// Types ////////

using Payload = std::unique_ptr<folly::IOBuf>;
using Priority = uint8_t;

// Undefine Windows macros that conflict with our enum values
#ifdef NO_ERROR
#undef NO_ERROR
#endif
#ifdef DELETE
#undef DELETE
#endif

enum class SessionCloseErrorCode : uint32_t {
  NO_ERROR = 0,
  INTERNAL_ERROR = 1,
  UNAUTHORIZED = 2,
  PROTOCOL_VIOLATION = 3,
  INVALID_REQUEST_ID = 4,
  DUPLICATE_TRACK_ALIAS = 5,
  KEY_VALUE_FORMATTING_ERROR = 6,
  TOO_MANY_REQUESTS = 7,
  INVALID_PATH = 8,
  MALFORMED_PATH = 9,
  GOAWAY_TIMEOUT = 0x10,
  CONTROL_MESSAGE_TIMEOUT = 0x11,
  DATA_STREAM_TIMEOUT = 0x12,
  AUTH_TOKEN_CACHE_OVERFLOW = 0x13,
  DUPLICATE_AUTH_TOKEN_ALIAS = 0x14,
  VERSION_NEGOTIATION_FAILED = 0x15,
  MALFORMED_AUTH_TOKEN = 0x16,
  UNKNOWN_AUTH_TOKEN_ALIAS = 0x17,
  EXPIRED_AUTH_TOKEN = 0x18,
  INVALID_AUTHORITY = 0x19,
  MALFORMED_AUTHORITY = 0x1A,

  PARSE_UNDERFLOW = std::numeric_limits<uint32_t>::max(),
};

using ErrorCode = SessionCloseErrorCode;

// SubscribeErrorCode is now an alias for RequestErrorCode - see below

enum class PublishDoneStatusCode : uint32_t {
  INTERNAL_ERROR = 0x0,
  UNAUTHORIZED = 0x1,
  TRACK_ENDED = 0x2,
  SUBSCRIPTION_ENDED = 0x3,
  GOING_AWAY = 0x4,
  TOO_FAR_BEHIND = 0x5,
  EXPIRED = 0x6,
  UPDATE_FAILED = 0x8,
  EXCESSIVE_LOAD = 0x9,
  MALFORMED_TRACK = 0x12,
  //
  SESSION_CLOSED = std::numeric_limits<uint32_t>::max()
};

// PublishDoneStatusCode stores semantic values; use these conversions at wire
// boundaries because EXPIRED and TOO_FAR_BEHIND changed in draft 18.
uint32_t toWirePublishDoneStatusCode(
    PublishDoneStatusCode statusCode,
    uint64_t negotiatedVersion);
PublishDoneStatusCode fromWirePublishDoneStatusCode(
    uint32_t statusCode,
    uint64_t negotiatedVersion);

// FetchErrorCode is now an alias for RequestErrorCode - see below

// SubscribeNamespaceErrorCode is now an alias for RequestErrorCode - see below

// PublishNamespaceErrorCode is now an alias for RequestErrorCode - see below

// PublishError is now an alias for RequestError - see below

// Consolidated error code enum for all request types
enum class RequestErrorCode : uint32_t {
  // Shared error codes (same semantic meaning across request types)
  INTERNAL_ERROR = 0x0,
  UNAUTHORIZED = 0x1,
  TIMEOUT = 0x2,
  NOT_SUPPORTED = 0x3,
  MALFORMED_AUTH_TOKEN = 0x4,
  EXPIRED_AUTH_TOKEN = 0x5,
  GOING_AWAY = 0x6,
  EXCESSIVE_LOAD = 0x9, // draft 18+
  DOES_NOT_EXIST = 0x10,
  NAMESPACE_PREFIX_UNKNOWN = 0x10, // alias of DOES_NOT_EXIST
  INVALID_RANGE = 0x11,
  MALFORMED_TRACK = 0x12,
  DUPLICATE_SUBSCRIPTION = 0x19,
  UNINTERESTED = 0x20,

  // Draft 18+: returned by SUBSCRIBE_TRACKS when the requesting session
  // already has an established SUBSCRIBE_TRACKS at an overlapping prefix
  // (ancestor, descendant, or exact). See draft-ietf-moq-transport §10.19
  // for the semantics and §15.10.2 for the on-wire value.
  PREFIX_OVERLAP = 0x30,
  NAMESPACE_TOO_LARGE = 0x31, // draft 18+
  INVALID_JOINING_REQUEST_ID = 0x32,
  UNSUPPORTED_EXTENSION = 0x33, // draft 18+
  REDIRECT = 0x34,              // draft 18+

  // Special values
  CANCELLED = std::numeric_limits<uint32_t>::max(),
};

enum class ResetStreamErrorCode : uint32_t {
  INTERNAL_ERROR = 0x0,
  CANCELLED = 0x1, // received UNSUBSCRIBE / FETCH_CANCEL / STOP_SENDING
  DELIVERY_TIMEOUT = 0x2,
  SESSION_CLOSED = 0x3,
  GOING_AWAY = 0x4,            // draft 18+
  TOO_FAR_BEHIND = 0x5,        // draft 18+
  UNKNOWN_OBJECT_STATUS = 0x6, // draft 18+ (was 0x4 in draft 16)
  EXPIRED_AUTH_TOKEN = 0x7,    // draft 18+
  EXCESSIVE_LOAD = 0x9,        // draft 18+
  MALFORMED_TRACK = 0x12,      // track violated protocol ordering constraints
};

// ResetStreamErrorCode stores draft-18 semantic values; use these conversions
// at wire boundaries to preserve the deployed legacy registry.
uint32_t toWireResetStreamErrorCode(
    ResetStreamErrorCode errorCode,
    uint64_t negotiatedVersion);
ResetStreamErrorCode fromWireResetStreamErrorCode(
    uint32_t errorCode,
    uint64_t negotiatedVersion);

// The code for a cancel or end that an application asked for. Codes that
// describe one session or stream become INTERNAL_ERROR.
ResetStreamErrorCode appResetStreamErrorCode(ResetStreamErrorCode code);

enum class FrameType : uint64_t {
  SUBSCRIBE_UPDATE = 2,
  REQUEST_UPDATE = 2,
  SUBSCRIBE = 3,
  SUBSCRIBE_OK = 4,
  SUBSCRIBE_ERROR = 5,
  REQUEST_ERROR = 5,
  PUBLISH_NAMESPACE = 0x6,
  PUBLISH_NAMESPACE_OK = 0x7,
  REQUEST_OK = 0x7,
  PUBLISH_NAMESPACE_ERROR = 0x8, // semantic type for PUBLISH_NAMESPACE errors;
                                 // 0x8 on the wire is NAMESPACE
  NAMESPACE = 0x8,
  PUBLISH_NAMESPACE_DONE = 9,
  UNSUBSCRIBE = 0xA,
  PUBLISH_DONE = 0xB,
  PUBLISH_NAMESPACE_CANCEL = 0xC,
  TRACK_STATUS = 0xD,
  TRACK_STATUS_OK = 0xE, // semantic type; 0xE on the wire is NAMESPACE_DONE
  NAMESPACE_DONE = 0xE,
  TRACK_STATUS_ERROR = 0xF, // Draft 16 and below
  PUBLISH_BLOCKED = 0xF,    // Draft 18 and above
  GOAWAY = 0x10,
  LEGACY_SUBSCRIBE_NAMESPACE = 0x11, // Drafts <= 17
  SUBSCRIBE_NAMESPACE_OK = 0x12,
  SUBSCRIBE_NAMESPACE_ERROR = 0x13,
  UNSUBSCRIBE_NAMESPACE = 0x14,
  MAX_REQUEST_ID = 0x15,
  FETCH = 0x16,
  FETCH_CANCEL = 0x17,
  FETCH_OK = 0x18,
  FETCH_ERROR = 0x19,
  REQUESTS_BLOCKED = 0x1A,
  PUBLISH = 0x1D,
  PUBLISH_OK = 0x1E,
  PUBLISH_ERROR = 0x1F,
  CLIENT_SETUP = 0x20,
  SERVER_SETUP = 0x21,
  SUBSCRIBE_NAMESPACE = 0x50, // Draft 18+
  SUBSCRIBE_TRACKS = 0x51,    // Draft 18+
  SETUP = 0x2F00,
};

enum class DatagramType : uint64_t {
  OBJECT_DATAGRAM_NO_EXT = 0x0,
  OBJECT_DATAGRAM_EXT = 0x1,
  OBJECT_DATAGRAM_NO_EXT_EOG = 0x2,
  OBJECT_DATAGRAM_EXT_EOG = 0x3,
  OBJECT_DATAGRAM_NO_EXT_ID_ZERO = 0x4,
  OBJECT_DATAGRAM_EXT_ID_ZERO = 0x5,
  OBJECT_DATAGRAM_NO_EXT_EOG_ID_ZERO = 0x6,
  OBJECT_DATAGRAM_EXT_EOG_ID_ZERO = 0x7,
  OBJECT_DATAGRAM_STATUS = 0x20,
  OBJECT_DATAGRAM_STATUS_EXT = 0x21,
  OBJECT_DATAGRAM_STATUS_ID_ZERO = 0x24,
  OBJECT_DATAGRAM_STATUS_EXT_ID_ZERO = 0x25,

  // Datagram types without priority
  OBJECT_DATAGRAM_NO_EXT_NO_PRI = 0x8,
  OBJECT_DATAGRAM_EXT_NO_PRI = 0x9,
  OBJECT_DATAGRAM_NO_EXT_EOG_NO_PRI = 0xA,
  OBJECT_DATAGRAM_EXT_EOG_NO_PRI = 0xB,
  OBJECT_DATAGRAM_NO_EXT_ID_ZERO_NO_PRI = 0xC,
  OBJECT_DATAGRAM_EXT_ID_ZERO_NO_PRI = 0xD,
  OBJECT_DATAGRAM_NO_EXT_EOG_ID_ZERO_NO_PRI = 0xE,
  OBJECT_DATAGRAM_EXT_EOG_ID_ZERO_NO_PRI = 0xF,
  OBJECT_DATAGRAM_STATUS_NO_PRI = 0x28,
  OBJECT_DATAGRAM_STATUS_EXT_NO_PRI = 0x29,
  OBJECT_DATAGRAM_STATUS_ID_ZERO_NO_PRI = 0x2C,
  OBJECT_DATAGRAM_STATUS_EXT_ID_ZERO_NO_PRI = 0x2D,
  PADDING = 0x132B3E29,
};

enum class StreamType : uint64_t {
  FETCH_HEADER = 0x5,
  PADDING = 0x132B3E28,

  SUBGROUP_HEADER_MASK = 0x10,
  SUBGROUP_HEADER_SG_ZERO = 0x10,
  SUBGROUP_HEADER_SG_ZERO_EXT = 0x11,
  SUBGROUP_HEADER_SG_FIRST = 0x12,
  SUBGROUP_HEADER_SG_FIRST_EXT = 0x13,
  SUBGROUP_HEADER_SG = 0x14,
  SUBGROUP_HEADER_SG_EXT = 0x15,
  SUBGROUP_HEADER_SG_ZERO_EOG = 0x18,
  SUBGROUP_HEADER_SG_ZERO_EXT_EOG = 0x19,
  SUBGROUP_HEADER_SG_FIRST_EOG = 0x1A,
  SUBGROUP_HEADER_SG_FIRST_EXT_EOG = 0x1B,
  SUBGROUP_HEADER_SG_EOG = 0x1C,
  SUBGROUP_HEADER_SG_EXT_EOG = 0x1D,

  // Subgroup types without priority
  SUBGROUP_HEADER_SG_ZERO_NO_PRI = 0x30,
  SUBGROUP_HEADER_SG_ZERO_EXT_NO_PRI = 0x31,
  SUBGROUP_HEADER_SG_FIRST_NO_PRI = 0x32,
  SUBGROUP_HEADER_SG_FIRST_EXT_NO_PRI = 0x33,
  SUBGROUP_HEADER_SG_NO_PRI = 0x34,
  SUBGROUP_HEADER_SG_EXT_NO_PRI = 0x35,
  SUBGROUP_HEADER_SG_ZERO_EOG_NO_PRI = 0x38,
  SUBGROUP_HEADER_SG_ZERO_EXT_EOG_NO_PRI = 0x39,
  SUBGROUP_HEADER_SG_FIRST_EOG_NO_PRI = 0x3A,
  SUBGROUP_HEADER_SG_FIRST_EXT_EOG_NO_PRI = 0x3B,
  SUBGROUP_HEADER_SG_EOG_NO_PRI = 0x3C,
  SUBGROUP_HEADER_SG_EXT_EOG_NO_PRI = 0x3D,
};

// Subgroup Bit Fields
constexpr uint8_t SG_HAS_EXTENSIONS = 0x1;
constexpr uint8_t SG_SUBGROUP_VALUE = 0x2;
constexpr uint8_t SG_HAS_SUBGROUP_ID = 0x4;
constexpr uint8_t SG_HAS_END_OF_GROUP = 0x8;
constexpr uint8_t SG_PRIORITY_NOT_PRESENT = 0x20;
constexpr uint8_t SG_FIRST_OBJECT = 0x40;

// Datagram Type Bit Fields
constexpr uint8_t DG_HAS_EXTENSIONS = 0x1;
constexpr uint8_t DG_HAS_END_OF_GROUP = 0x2;
constexpr uint8_t DG_OBJECT_ID_ZERO = 0x4;
constexpr uint8_t DG_PRIORITY_NOT_PRESENT = 0x8;
constexpr uint8_t DG_IS_STATUS = 0x20;

enum class SubgroupIDFormat : uint8_t { Present, Zero, FirstObject };

struct SubgroupOptions {
  bool hasExtensions{false};
  SubgroupIDFormat subgroupIDFormat{SubgroupIDFormat::Present};
  bool hasEndOfGroup{false};
  bool priorityPresent{true};
  bool beginsWithFirstObject{false};
};

std::ostream& operator<<(std::ostream& os, FrameType type);

std::ostream& operator<<(std::ostream& os, StreamType type);

enum class SetupKey : uint64_t {
  PATH = 1,
  MAX_REQUEST_ID = 2,
  AUTHORIZATION_TOKEN = 3,
  MAX_AUTH_TOKEN_CACHE_SIZE = 4,
  AUTHORITY = 5,
  MOQT_IMPLEMENTATION = 7
};

constexpr uint64_t kDefaultMaxRequestID = 100;
constexpr uint64_t kDefaultMaxAuthTokenCacheSize = 1024;

enum class AliasType : uint8_t {
  DELETE_ALIAS = 0x0,
  REGISTER = 0x1,
  USE_ALIAS = 0x2,
  USE_VALUE = 0x3
};

struct AuthToken {
  uint64_t tokenType{0};
  std::string tokenValue;
  std::optional<uint64_t> alias;
  // Set alias to one of these constants when sending an AuthToken parameter
  // Register: Will attempt to save the token in the cache, there is space
  // DontRegister: Will not attempt to save the token in the cache
  static constexpr uint64_t Register = 1;
  static constexpr std::optional<uint64_t> DontRegister = std::nullopt;
};

struct AbsoluteLocation {
  uint64_t group{0};
  uint64_t object{0};

  AbsoluteLocation() = default;
  constexpr AbsoluteLocation(uint64_t g, uint64_t o) : group(g), object(o) {}

  bool operator==(const AbsoluteLocation& other) const {
    return group == other.group && object == other.object;
  }

  bool operator!=(const AbsoluteLocation& other) const {
    return !(*this == other);
  }

  bool operator<(const AbsoluteLocation& other) const {
    if (group < other.group) {
      return true;
    } else if (group == other.group) {
      return object < other.object;
    }
    return false;
  }

  bool operator<=(const AbsoluteLocation& other) const {
    return *this < other || *this == other;
  }

  bool operator>(const AbsoluteLocation& other) const {
    return !(*this <= other);
  }

  bool operator>=(const AbsoluteLocation& other) const {
    return !(*this < other);
  }

  friend std::ostream& operator<<(
      std::ostream& os,
      const AbsoluteLocation& loc) {
    os << loc.describe();
    return os;
  }

  std::string describe() const;

  /**
   * Get the successor location (next position in lexicographic order).
   * Returns nullopt if this is kLocationMax.
   */
  std::optional<AbsoluteLocation> next() const {
    if (group == kEightByteLimit && object == kEightByteLimit) {
      return std::nullopt;
    }
    if (object == kEightByteLimit) {
      return AbsoluteLocation{group + 1, 0};
    }
    return AbsoluteLocation{group, object + 1};
  }

  /**
   * Get the predecessor location.
   * Returns nullopt if this is kLocationMin.
   */
  std::optional<AbsoluteLocation> prev() const {
    if (group == 0 && object == 0) {
      return std::nullopt;
    }
    if (object == 0) {
      return AbsoluteLocation{group - 1, kEightByteLimit};
    }
    return AbsoluteLocation{group, object - 1};
  }

  /**
   * Get the next object within the same group.
   * Returns nullopt if object is at max.
   */
  std::optional<AbsoluteLocation> nextInGroup() const {
    if (object == kEightByteLimit) {
      return std::nullopt;
    }
    return AbsoluteLocation{group, object + 1};
  }

  /**
   * Get the start of the next group {group+1, 0}.
   * Returns nullopt if group is at max.
   */
  std::optional<AbsoluteLocation> nextGroup() const {
    if (group == kEightByteLimit) {
      return std::nullopt;
    }
    return AbsoluteLocation{group + 1, 0};
  }

  /**
   * Get the start of the previous group {group-1, 0}.
   * Returns nullopt if group is 0.
   */
  std::optional<AbsoluteLocation> prevGroup() const {
    if (group == 0) {
      return std::nullopt;
    }
    return AbsoluteLocation{group - 1, 0};
  }

  /**
   * Get the last location in the previous group {group-1, MAX}.
   * Returns nullopt if group is 0.
   */
  std::optional<AbsoluteLocation> prevGroupEnd() const {
    if (group == 0) {
      return std::nullopt;
    }
    return AbsoluteLocation{group - 1, kEightByteLimit};
  }

  /**
   * Get the previous object within the same group.
   * Returns nullopt if object is 0.
   */
  std::optional<AbsoluteLocation> prevInGroup() const {
    if (object == 0) {
      return std::nullopt;
    }
    return AbsoluteLocation{group, object - 1};
  }
};

constexpr AbsoluteLocation kLocationMin;
constexpr AbsoluteLocation kLocationMax{kEightByteLimit, kEightByteLimit};

struct SubscribeRange {
  AbsoluteLocation start;
  AbsoluteLocation end; // inclusive
};

// Draft-22 Location Filter. The Location Filter Type decides which fields
// follow it: types 0-4 carry that many fields, Next Object carries none.
class LocationFilter {
 public:
  static constexpr uint8_t kMaxFields = 4;
  static constexpr uint8_t kNextObjectType = 5;

  LocationFilter() = default;

  static LocationFilter none() {
    return LocationFilter{};
  }

  // N groups back from the Next Group: 0 is the next group, 1 the current one.
  static LocationFilter relativeStart(uint64_t groupsBack) {
    return LocationFilter{1, {groupsBack, 0}, {}};
  }

  static LocationFilter nextObject() {
    return LocationFilter{kNextObjectType, kLocationMin, {}};
  }

  // An open-ended filter starting at {0,0} selects the same Objects as no
  // filter.
  static LocationFilter absoluteStart(AbsoluteLocation start) {
    if (start == kLocationMin) {
      return none();
    }
    return LocationFilter{2, start, {}};
  }

  // Through the last Object of endGroup, inclusive.
  static LocationFilter range(AbsoluteLocation start, uint64_t endGroup) {
    return LocationFilter{3, start, {endGroup, 0}};
  }

  // Through end, inclusive.
  static LocationFilter range(AbsoluteLocation start, AbsoluteLocation end) {
    return LocationFilter{4, start, end};
  }

  // The draft < 22 inclusive End Group, or nullopt if open-ended. An end at a
  // specific Object rounds up to the end of that Group.
  std::optional<uint64_t> legacyEndGroup() const {
    if (isOpenEnded()) {
      return std::nullopt;
    }
    return end_.group;
  }

  bool isOpenEnded() const {
    return type_ != 3 && type_ != 4;
  }

  // Whether the start depends on Largest Object, which is not available at
  // parse time. Resolving one without a largest yields {0,0}.
  bool needsLargest() const {
    return type_ == 1 || isNextObjectForm();
  }

  // Groups back from the Next Group, for the relative form only.
  std::optional<uint64_t> relativeStartGroupsBack() const {
    return type_ == 1 ? std::optional<uint64_t>(start_.group) : std::nullopt;
  }

  // The Start Location as written, for the callers that must not resolve it
  // against Largest Object. The relative forms have none until resolved.
  std::optional<AbsoluteLocation> absoluteStartLocation() const {
    if (type_ == 0) {
      return kLocationMin;
    }
    if (type_ == 1 || isNextObjectForm()) {
      return std::nullopt;
    }
    return start_;
  }

  bool operator==(const LocationFilter& other) const {
    return type_ == other.type_ && start_ == other.start_ && end_ == other.end_;
  }

  // Applies the Location Filter table. An omitted end is Largest Object for a
  // fetch and open for a subscription.
  SubscribeRange resolve(std::optional<AbsoluteLocation> largest, bool isFetch)
      const;

  // The half-open [start, end) a FETCH covers, the form StandaloneFetch uses.
  std::pair<AbsoluteLocation, AbsoluteLocation> fetchRange(
      std::optional<AbsoluteLocation> largest) const;

  std::string describe() const;

  friend std::ostream& operator<<(
      std::ostream& os,
      const LocationFilter& filter) {
    os << filter.describe();
    return os;
  }

  // Number of fields a Location Filter Type carries, or nullopt if the type is
  // undefined.
  static std::optional<uint8_t> fieldCountForType(uint64_t type) {
    if (type == kNextObjectType) {
      return 0;
    }
    if (type > kMaxFields) {
      return std::nullopt;
    }
    return static_cast<uint8_t>(type);
  }

  // Wire form, for the framer. The end group goes out delta encoded, which
  // cannot represent an end before the start.
  uint8_t type() const {
    return endBeforeStart() ? kMaxFields : type_;
  }
  uint8_t fieldCount() const {
    return fieldCountForType(type()).value_or(0);
  }
  std::array<uint64_t, kMaxFields> fields() const {
    // The wire forms do not encode an empty range, so an end before the start
    // becomes the single start object, in the four field form.
    if (endBeforeStart()) {
      return {start_.group, start_.object, 0, start_.object};
    }
    return {
        start_.group, start_.object, end_.group - start_.group, end_.object};
  }

  // Rejects the forms the draft calls a PROTOCOL_VIOLATION: an undefined
  // type, or an EndGroup that overflows. Only the type's fields are read.
  static folly::Expected<LocationFilter, ErrorCode> fromWire(
      uint64_t type,
      const std::array<uint64_t, kMaxFields>& fields);

 private:
  LocationFilter(uint8_t type, AbsoluteLocation start, AbsoluteLocation end)
      : type_(type), start_(start), end_(end) {}

  bool isNextObjectForm() const {
    return type_ == kNextObjectType;
  }

  // Only an earlier end group counts, since the unsigned delta cannot carry
  // it. An inverted end object goes on the wire for the peer to reject.
  bool endBeforeStart() const {
    return !isOpenEnded() && end_.group < start_.group;
  }

  static uint64_t saturatingAdd(uint64_t a, uint64_t b) {
    return (b > kEightByteLimit - a) ? kEightByteLimit : a + b;
  }

  uint8_t type_{0}; // 0..kNextObjectType
  // For the relative form, start_.group is a count of groups back rather than
  // a group ID.
  AbsoluteLocation start_;
  // Absolute, not the delta the wire carries: drafts below 22 can send an end
  // group behind the start, and the endpoint has to see that to reject it.
  AbsoluteLocation end_;
};

enum class LocationType : uint8_t {
  NextGroupStart = 1,
  LargestObject = 2,
  AbsoluteStart = 3,
  AbsoluteRange = 4,
  LargestGroup = 250,
};

std::string toString(LocationType locType);

struct SubscriptionFilter {
  LocationType filterType{LocationType::AbsoluteStart};
  std::optional<AbsoluteLocation> location;
  std::optional<uint64_t> endGroup;

  SubscriptionFilter() = default;
  SubscriptionFilter(
      LocationType ft,
      std::optional<AbsoluteLocation> loc,
      std::optional<uint64_t> eg)
      : filterType(ft), location(loc), endGroup(std::move(eg)) {}
};

// Lossless out of the legacy form. Back into it, a relative start more than
// one group back and an end that falls mid-group both have to approximate.
SubscriptionFilter toSubscriptionFilter(const LocationFilter& filter);
LocationFilter fromSubscriptionFilter(const SubscriptionFilter& filter);

enum class GroupOrder : uint8_t { OldestFirst = 0x1, NewestFirst = 0x2 };

std::optional<GroupOrder> toGroupOrder(uint64_t value);

// Draft-22 FILL_PARAMETERS, which requests a fill fetch stream. Each member
// overrides the subscription's value for that stream only.
struct FillParameters {
  // Absent means the fill covers the subscription's own range; a zero-length
  // filter on the wire means the whole track up to Largest Object.
  std::optional<LocationFilter> locationFilter;
  std::optional<uint8_t> subscriberPriority;
  // Not inherited from the subscription: absent means ascending, as on a FETCH.
  std::optional<GroupOrder> groupOrder;
  // Carried through but not enforced yet.
  std::optional<std::chrono::milliseconds> fillTimeout;

  bool operator==(const FillParameters& other) const {
    return locationFilter == other.locationFilter &&
        subscriberPriority == other.subscriberPriority &&
        groupOrder == other.groupOrder && fillTimeout == other.fillTimeout;
  }
};

struct Parameter {
  uint64_t key = 0;
  std::string asString;
  uint64_t asUint64 = 0;
  AuthToken asAuthToken;
  LocationFilter asLocationFilter;
  FillParameters asFillParameters;
  std::optional<AbsoluteLocation> largestObject;

  // Constructors for Parameter for each type, provided the key and the type

  // String parameter
  Parameter(uint64_t keyIn, const std::string& str)
      : key(keyIn),
        asString(str),
        asUint64(0),
        asAuthToken(),
        asLocationFilter(),
        asFillParameters(),
        largestObject() {}

  // uint64_t parameter
  Parameter(uint64_t keyIn, uint64_t uint64)
      : key(keyIn),
        asString(),
        asUint64(uint64),
        asAuthToken(),
        asLocationFilter(),
        asFillParameters(),
        largestObject() {}

  // AuthToken parameter
  Parameter(uint64_t keyIn, const AuthToken& token)
      : key(keyIn),
        asString(),
        asUint64(0),
        asAuthToken(token),
        asLocationFilter(),
        asFillParameters(),
        largestObject() {}

  // FillParameters parameter
  Parameter(uint64_t keyIn, const FillParameters& fill)
      : key(keyIn),
        asString(),
        asUint64(0),
        asAuthToken(),
        asLocationFilter(),
        asFillParameters(fill),
        largestObject() {}

  // LocationFilter parameter
  Parameter(uint64_t keyIn, const LocationFilter& filter)
      : key(keyIn),
        asString(),
        asUint64(0),
        asAuthToken(),
        asLocationFilter(filter),
        asFillParameters(),
        largestObject() {}

  // LargestObject parameter (std::optional<AbsoluteLocation>)
  Parameter(uint64_t keyIn, const std::optional<AbsoluteLocation>& loc)
      : key(keyIn),
        asString(),
        asUint64(0),
        asAuthToken(),
        asLocationFilter(),
        largestObject(loc) {}

  // Default constructor
  Parameter() = default;
};

using SetupParameter = Parameter;
using TrackRequestParameter = Parameter;

enum class TrackRequestParamKey : uint64_t {
  AUTHORIZATION_TOKEN = 3,
  // Key 0x02: DELIVERY_TIMEOUT for drafts < 18
  // OBJECT_DELIVERY_TIMEOUT for drafts >= 18.
  DELIVERY_TIMEOUT = 2,
  OBJECT_DELIVERY_TIMEOUT = 2,
  SUBGROUP_DELIVERY_TIMEOUT = 6,
  // Key 0x04: MAX_CACHE_DURATION for drafts < 18
  // RENDEZVOUS_TIMEOUT for drafts >= 18.
  MAX_CACHE_DURATION = 4,
  RENDEZVOUS_TIMEOUT = 4,
  PUBLISHER_PRIORITY = 0x0E,
  SUBSCRIBER_PRIORITY = 0x20,
  // Key 0x21: SUBSCRIPTION_FILTER for drafts < 22, LOCATION_FILTER for
  // drafts >= 22.
  SUBSCRIPTION_FILTER = 0x21,
  LOCATION_FILTER = 0x21,
  EXPIRES = 8,
  GROUP_ORDER = 0x22,
  FILL_PARAMETERS = 0x23, // draft 22+
  LARGEST_OBJECT = 0x9,
  FILL_TIMEOUT = 0x0A,
  FORWARD = 0x10,
  NEW_GROUP_REQUEST = 0x32,
  TRACK_NAMESPACE_PREFIX = 0x34,
  INCLUDE_PROPERTIES = 0x35,
};

bool isPublishSubscriptionParameter(TrackRequestParamKey key);

inline bool isRendezvousTimeoutParam(uint64_t key, uint64_t majorVersion) {
  return key ==
      static_cast<uint64_t>(TrackRequestParamKey::RENDEZVOUS_TIMEOUT) &&
      majorVersion >= 18;
}

class Parameters {
 public:
  using const_iterator = std::vector<Parameter>::const_iterator;

  explicit Parameters(FrameType frameType) : frameType_(frameType) {}

  FrameType getFrameType() const {
    return frameType_;
  }

  void setMajorVersion(uint64_t majorVersion) {
    majorVersion_ = majorVersion;
  }

  // Validates if a parameter is allowed for frameType_
  bool isParamAllowed(TrackRequestParamKey key) const;

  // Returns true if key is a known parameter key for the negotiated draft
  // version. Keys introduced in draft 18 are treated as unknown below v18.
  static bool isKnownParamKey(uint64_t key, uint64_t majorVersion);

  const Parameter& getParam(size_t position) const {
    return params_.at(position);
  }

  const Parameter& at(size_t position) const {
    return params_.at(position);
  }

  // The first parameter with `key`, or nullptr. Invalidated by any mutation.
  const Parameter* getFirstParam(uint64_t key) const {
    auto it = std::find_if(
        params_.begin(), params_.end(), [key](const Parameter& param) {
          return param.key == key;
        });
    return it == params_.end() ? nullptr : &*it;
  }

  bool hasParam(uint64_t key) const {
    return getFirstParam(key) != nullptr;
  }

  folly::Expected<folly::Unit, ErrorCode> insertParam(Parameter&& param) {
    auto key = static_cast<TrackRequestParamKey>(param.key);
    if (!isParamAllowed(key)) {
      return folly::makeUnexpected(ErrorCode::INVALID_REQUEST_ID);
    }
    params_.emplace_back(std::move(param));
    return folly::unit;
  }

  folly::Expected<folly::Unit, ErrorCode> insertParam(const Parameter& param) {
    auto key = static_cast<TrackRequestParamKey>(param.key);
    if (!isParamAllowed(key)) {
      return folly::makeUnexpected(ErrorCode::INVALID_REQUEST_ID);
    }
    params_.emplace_back(param);
    return folly::unit;
  }

  folly::Expected<folly::Unit, ErrorCode> insertParam(
      size_t position,
      Parameter&& param) {
    auto key = static_cast<TrackRequestParamKey>(param.key);
    if (!isParamAllowed(key)) {
      return folly::makeUnexpected(ErrorCode::INVALID_REQUEST_ID);
    }
    XCHECK_LE(position, params_.size());
    params_.insert(params_.begin() + position, std::move(param));
    return folly::unit;
  }

  void eraseParam(size_t position) {
    XCHECK_LT(position, params_.size());
    params_.erase(params_.begin() + position);
  }

  void modifyString(size_t position, const std::string& newValue) {
    params_.at(position).asString = newValue;
  }

  void eraseAllParamsOfType(TrackRequestParamKey key) {
    eraseAllParamsOfType(folly::to_underlying(key));
  }

  void eraseAllParamsOfType(uint64_t targetKey) {
    params_.erase(
        std::remove_if(
            params_.begin(),
            params_.end(),
            [targetKey](const Parameter& param) {
              return param.key == targetKey;
            }),
        params_.end());
  }

  void modifyParam(
      size_t position,
      const std::string& newString,
      uint64_t newInt64,
      AuthToken newAuthToken) {
    params_.at(position).asString = newString;
    params_.at(position).asUint64 = newInt64;
    params_.at(position).asAuthToken = std::move(newAuthToken);
  }

  const_iterator begin() const {
    return params_.begin();
  }

  const_iterator end() const {
    return params_.end();
  }

  size_t size() const {
    return params_.size();
  }

  bool empty() const {
    return params_.empty();
  }

 private:
  FrameType frameType_{};
  std::optional<uint64_t> majorVersion_;
  std::vector<Parameter> params_;
};

using SetupParameters = Parameters;
using TrackRequestParameters = Parameters;

// Helper function to extract an integer parameter by key from a parameter list
template <class T>
std::optional<uint64_t> getFirstIntParam(
    const T& params,
    TrackRequestParamKey key) {
  auto keyValue = folly::to_underlying(key);
  for (const auto& param : params) {
    if (param.key == keyValue) {
      return param.asUint64;
    }
  }
  return std::nullopt;
}

template <class T>
std::optional<GroupOrder> getGroupOrderParam(const T& params) {
  auto value = getFirstIntParam(params, TrackRequestParamKey::GROUP_ORDER);
  return value ? toGroupOrder(*value) : std::nullopt;
}

// Helper function to extract a string parameter by key from a parameter list
inline std::string getFirstStringParam(
    const SetupParameters& params,
    uint64_t key) {
  const auto* param = params.getFirstParam(key);
  return param ? param->asString : std::string();
}

struct Setup {
  SetupParameters params{FrameType::CLIENT_SETUP};
};

using ClientSetup = Setup;
using ServerSetup = Setup;

enum class ObjectStatus : uint64_t {
  NORMAL = 0,
  // Values 1 and 2 were OBJECT_NOT_EXIST and GROUP_NOT_EXIST, now removed
  END_OF_GROUP = 3,
  END_OF_TRACK = 4,
};

std::ostream& operator<<(std::ostream& os, ObjectStatus type);

// Opaque identity for a MoQSession, distinct among all live sessions. Key on
// this when you only need to tell peers apart; holding the session would also
// let an identity check turn into a call on the peer.
struct SessionId {
  constexpr SessionId() = default;
  constexpr explicit SessionId(uint64_t v) : value(v) {}
  uint64_t value{0};
  constexpr bool operator==(const SessionId& other) const {
    return value == other.value;
  }
  constexpr bool operator!=(const SessionId& other) const {
    return value != other.value;
  }
  struct hash {
    size_t operator()(const SessionId& id) const {
      return std::hash<uint64_t>{}(id.value);
    }
  };
};
std::ostream& operator<<(std::ostream& os, SessionId id);

// 0 is never a real session, so it identifies no session. Compare against this
// rather than a bare 0 when a SessionId may not have been filled in yet.
inline constexpr SessionId kUnsetSessionId{};

struct TrackAlias {
  /* implicit */ TrackAlias(uint64_t v) : value(v) {}
  TrackAlias() = default;
  uint64_t value{0};
  bool operator==(const TrackAlias& a) const {
    return value == a.value;
  }
  bool operator!=(const TrackAlias& a) const {
    return !(*this == a);
  }
  struct hash {
    size_t operator()(const TrackAlias& a) const {
      return std::hash<uint64_t>{}(a.value);
    }
  };
};
std::ostream& operator<<(std::ostream& os, TrackAlias alias);

struct RequestID {
  /* implicit */ RequestID(uint64_t v) : value(v) {}
  RequestID() = default;
  uint64_t value{0};
  bool operator==(const RequestID& s) const {
    return value == s.value;
  }
  bool operator!=(const RequestID& s) const {
    return value != s.value;
  }
  bool operator<(const RequestID& other) const {
    return value < other.value;
  }
  bool operator<=(const RequestID& other) const {
    return value <= other.value;
  }
  bool operator>(const RequestID& other) const {
    return value > other.value;
  }
  bool operator>=(const RequestID& other) const {
    return value >= other.value;
  }
  struct hash {
    size_t operator()(const RequestID& s) const {
      return std::hash<uint64_t>{}(s.value);
    }
  };
};
std::ostream& operator<<(std::ostream& os, RequestID id);

// TrackIdentifier variant removed - ObjectHeader now uses TrackAlias directly

struct Extension {
  // Even type => holds value in intValue
  // Odd type => holds value in arrayValue
  uint64_t type{0};
  uint64_t intValue{0};
  std::unique_ptr<folly::IOBuf> arrayValue;

  Extension() noexcept : Extension(0, 0) {}
  Extension(uint64_t type, uint64_t intValue) noexcept
      : type(type), intValue(intValue), arrayValue(nullptr) {}
  Extension(uint64_t type, std::unique_ptr<folly::IOBuf> arrayValue) noexcept
      : type(type), intValue(0), arrayValue(std::move(arrayValue)) {}

  Extension(const Extension& other) noexcept {
    copyFrom(other);
  }

  Extension& operator=(const Extension& other) noexcept {
    copyFrom(other);
    return *this;
  }

  Extension(Extension&& other) noexcept {
    moveFrom(std::move(other));
  }

  Extension& operator=(Extension&& other) noexcept {
    moveFrom(std::move(other));
    return *this;
  }

  bool operator==(const Extension& other) const noexcept {
    if (type == other.type) {
      if (isOddType()) {
        folly::IOBufEqualTo eq;
        return eq(arrayValue, other.arrayValue);
      } else {
        return intValue == other.intValue;
      }
    }
    return false;
  }

  bool isOddType() const {
    return type & 0x1;
  }

 private:
  void copyFrom(const Extension& other) {
    type = other.type;
    intValue = other.intValue;
    arrayValue = other.arrayValue ? other.arrayValue->clone() : nullptr;
  }
  void moveFrom(Extension&& other) {
    type = other.type;
    intValue = other.intValue;
    arrayValue = std::move(other.arrayValue);
  }
};

class Extensions {
 private:
  std::vector<Extension> mutableExtensions;
  std::vector<Extension> immutableExtensions;

 public:
  Extensions() = default;

  // Constructor that takes both mutable and immutable extensions
  Extensions(
      const std::vector<Extension>& mutableExts,
      const std::vector<Extension>& immutableExts)
      : mutableExtensions(mutableExts), immutableExtensions(immutableExts) {}

  // Getter for mutableExtensions (returns reference)
  std::vector<Extension>& getMutableExtensions() {
    return mutableExtensions;
  }

  // Getter for mutableExtensions (returns const reference)
  const std::vector<Extension>& getMutableExtensions() const {
    return mutableExtensions;
  }

  // Getter for immutableExtensions (returns const reference)
  const std::vector<Extension>& getImmutableExtensions() const {
    return immutableExtensions;
  }

  // Member functions to insert extensions
  void insertMutableExtension(Extension&& ext) {
    mutableExtensions.emplace_back(std::move(ext));
  }

  void insertImmutableExtension(Extension&& ext) {
    immutableExtensions.emplace_back(std::move(ext));
  }

  void insertMutableExtensions(const std::vector<Extension>& extensions) {
    mutableExtensions.insert(
        mutableExtensions.end(), extensions.begin(), extensions.end());
  }

  void insertImmutableExtensions(const std::vector<Extension>& extensions) {
    immutableExtensions.insert(
        immutableExtensions.end(), extensions.begin(), extensions.end());
  }

  size_t size() const {
    return mutableExtensions.size() + immutableExtensions.size();
  }

  bool empty() const {
    return mutableExtensions.empty() && immutableExtensions.empty();
  }

  // Returns the integer value of the first extension with the given type
  // from either mutable or immutable sections, or nullopt if not found.
  // Only valid for even-typed extensions (which use intValue).
  std::optional<uint64_t> getIntExtension(uint64_t type) const {
    for (const auto& ext : mutableExtensions) {
      if (ext.type == type) {
        return ext.intValue;
      }
    }
    for (const auto& ext : immutableExtensions) {
      if (ext.type == type) {
        return ext.intValue;
      }
    }
    return std::nullopt;
  }

  // For backward compatibility and testing
  bool operator==(const Extensions& other) const {
    return mutableExtensions == other.mutableExtensions &&
        immutableExtensions == other.immutableExtensions;
  }
};

Extensions noExtensions();

struct ObjectHeader {
  ObjectHeader() = default;
  ObjectHeader(
      uint64_t groupIn,
      uint64_t subgroupIn,
      uint64_t idIn,
      std::optional<uint8_t> priorityIn = kDefaultPriority,
      ObjectStatus statusIn = ObjectStatus::NORMAL,
      Extensions extensionsIn = noExtensions(),
      std::optional<uint64_t> lengthIn = std::nullopt)
      : group(groupIn),
        subgroup(subgroupIn),
        id(idIn),
        priority(priorityIn),
        status(statusIn),
        extensions(std::move(extensionsIn)),
        length(std::move(lengthIn)) {}
  ObjectHeader(
      uint64_t groupIn,
      uint64_t subgroupIn,
      uint64_t idIn,
      std::optional<uint8_t> priorityIn,
      uint64_t lengthIn,
      Extensions extensionsIn = noExtensions())
      : group(groupIn),
        subgroup(subgroupIn),
        id(idIn),
        priority(priorityIn),
        status(ObjectStatus::NORMAL),
        extensions(std::move(extensionsIn)),
        length(lengthIn) {}
  uint64_t group{0};
  uint64_t subgroup{0}; // meaningless for Datagram
  uint64_t id{0};
  std::optional<uint8_t> priority{kDefaultPriority};
  ObjectStatus status{ObjectStatus::NORMAL};
  Extensions extensions;
  std::optional<uint64_t> length{std::nullopt};
  // Forwarding preference: true = Datagram, false = Subgroup (stream)
  // Used in FETCH serialization to indicate how this object should be forwarded
  bool forwardingPreferenceIsDatagram{false};

  // == Operator For Datagram Testing
  bool operator==(const ObjectHeader& other) const {
    return group == other.group && subgroup == other.subgroup &&
        id == other.id && priority == other.priority &&
        status == other.status && extensions == other.extensions &&
        length == other.length &&
        forwardingPreferenceIsDatagram == other.forwardingPreferenceIsDatagram;
  }
};

// Struct to hold both TrackAlias and ObjectHeader for datagram parsing
struct DatagramObjectHeader {
  TrackAlias trackAlias;
  ObjectHeader objectHeader;
  bool endOfGroup{false};

  DatagramObjectHeader(TrackAlias alias, ObjectHeader header, bool eog = false)
      : trackAlias(alias), objectHeader(std::move(header)), endOfGroup(eog) {}
};

std::ostream& operator<<(std::ostream& os, const ObjectHeader& type);

struct TrackNamespace {
  std::vector<std::string> trackNamespace;

  TrackNamespace() = default;
  explicit TrackNamespace(std::vector<std::string> tns) {
    trackNamespace = std::move(tns);
  }
  explicit TrackNamespace(const std::string& tns, const std::string& delimiter);

  bool operator==(const TrackNamespace& other) const {
    return trackNamespace == other.trackNamespace;
  }
  bool operator<(const TrackNamespace& other) const {
    return trackNamespace < other.trackNamespace;
  }
  const std::string& operator[](size_t i) const {
    return trackNamespace[i];
  }
  struct hash {
    size_t operator()(const TrackNamespace& tn) const {
      return folly::hash::hash_range(
          tn.trackNamespace.begin(), tn.trackNamespace.end());
    }
  };
  friend std::ostream& operator<<(
      std::ostream& os,
      const TrackNamespace& trackNs) {
    os << trackNs.describe();
    return os;
  }

  std::string describe() const {
    std::string result;
    if (trackNamespace.empty()) {
      return result;
    }

    // Iterate through all elements except the last one
    for (size_t i = 0; i < trackNamespace.size() - 1; ++i) {
      result += trackNamespace[i];
      result += '/';
    }

    // Add the last element without a trailing slash
    result += trackNamespace.back();
    return result;
  }
  bool empty() const {
    return trackNamespace.empty();
  }
  size_t size() const {
    return trackNamespace.size();
  }
  void append(std::string token) {
    trackNamespace.emplace_back(std::move(token));
  }
  bool startsWith(const TrackNamespace& other) const {
    if (other.trackNamespace.size() > trackNamespace.size()) {
      return false;
    }
    for (size_t i = 0; i < other.trackNamespace.size(); ++i) {
      if (other.trackNamespace[i] != trackNamespace[i]) {
        return false;
      }
    }
    return true;
  }
  void trimEnd() {
    XCHECK_GT(size(), 0u);
    trackNamespace.pop_back();
  }
};

struct FullTrackName {
  TrackNamespace trackNamespace;
  std::string trackName;
  bool operator==(const FullTrackName& other) const {
    return trackNamespace == other.trackNamespace &&
        trackName == other.trackName;
  }
  bool operator!=(const FullTrackName& other) const {
    return !(*this == other);
  }
  bool operator<(const FullTrackName& other) const {
    return trackNamespace < other.trackNamespace ||
        (trackNamespace == other.trackNamespace && trackName < other.trackName);
  }
  friend std::ostream& operator<<(std::ostream& os, const FullTrackName& ftn) {
    os << ftn.describe();
    return os;
  }
  std::string describe() const;
  struct hash {
    size_t operator()(const FullTrackName& ftn) const {
      return folly::hash::hash_combine(
          TrackNamespace::hash()(ftn.trackNamespace), ftn.trackName);
    }
  };
};

struct SubscribeRequest {
  static SubscribeRequest make(
      const FullTrackName& fullTrackName,
      uint8_t priority = kDefaultPriority,
      std::optional<GroupOrder> groupOrder = std::nullopt,
      bool forward = true,
      LocationFilter filter = LocationFilter::relativeStart(1),
      const std::vector<Parameter>& inputParams = {});

  // Deprecated: build a LocationFilter instead. Kept so existing callers
  // keep compiling, and goes away once they migrate.
  static SubscribeRequest make(
      const FullTrackName& fullTrackName,
      uint8_t priority,
      std::optional<GroupOrder> groupOrder,
      bool forward,
      LocationType locType,
      std::optional<AbsoluteLocation> start = std::nullopt,
      uint64_t endGroup = 0,
      const std::vector<Parameter>& inputParams = {});

  RequestID requestID;
  FullTrackName fullTrackName;
  uint8_t priority{kDefaultPriority};
  std::optional<GroupOrder> groupOrder;
  bool forward{true};
  LocationFilter filter{LocationFilter::nextObject()};
  std::optional<FillParameters> fill; // draft 22+
  TrackRequestParameters params{FrameType::SUBSCRIBE};
  bool includeProperties{true};
};

struct RequestUpdate {
  RequestID requestID;
  RequestID existingRequestID;
  // Absent leaves the subscription's filter alone.
  std::optional<LocationFilter> filter;
  std::optional<uint8_t> priority;
  // Optional forward field. When absent, existing forward state is
  // preserved.
  std::optional<bool> forward;
  std::optional<FillParameters> fill; // draft 22+
  TrackRequestParameters params{FrameType::SUBSCRIBE_UPDATE};
};

// Backward compatibility alias
using SubscribeUpdate = RequestUpdate;

struct SubscribeOk {
  RequestID requestID;
  TrackAlias trackAlias;
  std::chrono::milliseconds expires{std::chrono::milliseconds(0)};
  GroupOrder groupOrder{GroupOrder::OldestFirst};
  // context exists is inferred from presence of largest
  std::optional<AbsoluteLocation> largest;
  Extensions extensions;
  TrackRequestParameters params{FrameType::SUBSCRIBE_OK};
};

// SubscribeError is now an alias for RequestError

struct Unsubscribe {
  RequestID requestID;
  ResetStreamErrorCode errorCode{ResetStreamErrorCode::CANCELLED};
};

struct PublishDone {
  RequestID requestID;
  PublishDoneStatusCode statusCode;
  uint64_t streamCount{0};
  std::string reasonPhrase;
};

struct PublishRequest {
  RequestID requestID{0};
  FullTrackName fullTrackName;
  TrackAlias trackAlias{0};
  GroupOrder groupOrder{GroupOrder::OldestFirst};
  std::optional<AbsoluteLocation> largest;
  bool forward{false};
  Extensions extensions;
  TrackRequestParameters params{FrameType::PUBLISH};
};

struct PublishOk {
  RequestID requestID;
  bool forward{true};
  uint8_t subscriberPriority{kDefaultPriority};
  std::optional<GroupOrder> groupOrder;
  LocationFilter filter{LocationFilter::nextObject()};
  TrackRequestParameters params{FrameType::PUBLISH_OK};
};

// PublishError is now an alias for RequestError

struct PublishNamespace {
  RequestID requestID;
  TrackNamespace trackNamespace;
  TrackRequestParameters params{FrameType::PUBLISH_NAMESPACE};
};

// PublishNamespaceError is now an alias for RequestError - see below

struct PublishNamespaceDone {
  std::optional<RequestID> requestID;
  ResetStreamErrorCode errorCode{ResetStreamErrorCode::CANCELLED};
};

struct PublishNamespaceCancel {
  std::optional<RequestID> requestID;
  RequestErrorCode errorCode;
  std::string reasonPhrase;
};

using TrackStatus = SubscribeRequest;

// Has fields that are not in SubscribeOk, so it cannot alias it.
struct TrackStatusOk {
  RequestID requestID;
  TrackAlias trackAlias;
  std::chrono::milliseconds expires{std::chrono::milliseconds(0)};
  GroupOrder groupOrder{GroupOrder::OldestFirst};
  // context exists is inferred from presence of largest
  std::optional<AbsoluteLocation> largest;
  TrackRequestParameters params{FrameType::REQUEST_OK};
  // Track Properties block at the end of REQUEST_OK in draft 18+. Carried via
  // the same Extensions container used for SUBSCRIBE_OK/PUBLISH/FETCH_OK.
  Extensions trackProperties;
};

struct Goaway {
  std::string newSessionUri;
  uint64_t timeout{0};
  std::optional<RequestID> requestID; // Draft 18-21 control stream only.
};

struct MaxRequestID {
  RequestID requestID;
};

struct RequestsBlocked {
  RequestID maxRequestID;
};

enum class FetchType : uint8_t {
  STANDALONE = 0x1,
  RELATIVE_JOINING = 0x2,
  ABSOLUTE_JOINING = 0x3,
};

struct StandaloneFetch {
  StandaloneFetch() = default;
  StandaloneFetch(AbsoluteLocation s, AbsoluteLocation e) : start(s), end(e) {}
  AbsoluteLocation start;
  AbsoluteLocation end;
};

// The Location Filter covering a half-open [start, end) fetch range.
LocationFilter toLocationFilter(const StandaloneFetch& range);

struct JoiningFetch {
  JoiningFetch(
      std::optional<RequestID> jsid,
      uint64_t joiningStartIn,
      FetchType fetchTypeIn)
      : joiningRequestID(jsid),
        joiningStart(joiningStartIn),
        fetchType(fetchTypeIn) {
    XCHECK(
        fetchType == FetchType::RELATIVE_JOINING ||
        fetchType == FetchType::ABSOLUTE_JOINING);
  }
  // std::nullopt means "let the session resolve the request ID automatically"
  // by matching the FullTrackName against pending requests and active tracks.
  std::optional<RequestID> joiningRequestID;
  // For absolute joining, this is the starting group id. For relative joining,
  // this is the group offset prior and relative to the current group of the
  // corresponding subscribe.
  uint64_t joiningStart;
  FetchType fetchType; // Can be either RELATIVE_JOINING or ABSOLUTE_JOINING
};

struct Fetch {
  Fetch() : args(StandaloneFetch()) {}

  // Used for standalone fetches
  Fetch(
      RequestID su,
      FullTrackName ftn,
      AbsoluteLocation st,
      AbsoluteLocation e,
      uint8_t p = kDefaultPriority,
      GroupOrder g = GroupOrder::OldestFirst,
      const std::vector<Parameter>& pa = {});

  // Used for absolute or relative joining fetches. Pass std::nullopt for jsid
  // to let the session resolve the joining request ID by FullTrackName.
  Fetch(
      RequestID su,
      std::optional<RequestID> jsid,
      uint64_t joiningStart,
      FetchType fetchType,
      uint8_t p = kDefaultPriority,
      GroupOrder g = GroupOrder::OldestFirst,
      const std::vector<Parameter>& pa = {});

  RequestID requestID;
  FullTrackName fullTrackName;
  uint8_t priority{kDefaultPriority};
  GroupOrder groupOrder{GroupOrder::OldestFirst};
  TrackRequestParameters params{FrameType::FETCH};
  // Draft 22+ carries the range in LOCATION_FILTER. `args` holds it resolved,
  // so code below the framer reads the range from `args` at every draft.
  LocationFilter filter{LocationFilter::none()};
  std::variant<StandaloneFetch, JoiningFetch> args;
  bool includeProperties{true};
};

std::pair<StandaloneFetch*, JoiningFetch*> fetchType(Fetch& fetch);

std::pair<const StandaloneFetch*, const JoiningFetch*> fetchType(
    const Fetch& fetch);

struct FetchCancel {
  RequestID requestID;
  ResetStreamErrorCode errorCode{ResetStreamErrorCode::CANCELLED};
};

struct FetchOk {
  RequestID requestID;
  GroupOrder groupOrder{GroupOrder::OldestFirst};
  uint8_t endOfTrack{0};
  AbsoluteLocation endLocation;
  Extensions extensions;
  TrackRequestParameters params{FrameType::FETCH_OK};
};

// FetchError is now an alias for RequestError - see below
enum SubscribeNamespaceOptions {
  PUBLISH = 0,
  NAMESPACE = 1,
  BOTH = 2,
};

struct SubscribeNamespace {
  RequestID requestID;
  TrackNamespace trackNamespacePrefix;
  bool forward{true};
  TrackRequestParameters params{FrameType::SUBSCRIBE_NAMESPACE};
  SubscribeNamespaceOptions options{
      SubscribeNamespaceOptions::BOTH}; // On the wire only in drafts 16-17
};

// Draft 18+ only
struct SubscribeTracks {
  RequestID requestID;
  TrackNamespace trackNamespacePrefix;
  bool forward{true};
  TrackRequestParameters params{FrameType::SUBSCRIBE_TRACKS};
  bool includeProperties{true};
};

// Draft 18+ only.
struct PublishBlocked {
  TrackNamespace trackNamespaceSuffix;
  std::string trackName;
};

struct NamespaceDone {
  TrackNamespace trackNamespaceSuffix;
};

struct Namespace {
  TrackNamespace trackNamespaceSuffix;
  // On the wire only when a negotiated extension allows NAMESPACE parameters.
  TrackRequestParameters params{FrameType::NAMESPACE};
};

// SubscribeNamespaceError is now an alias for RequestError - see below

struct UnsubscribeNamespace {
  std::optional<RequestID> requestID;
  ResetStreamErrorCode errorCode{ResetStreamErrorCode::CANCELLED};
};

struct RequestOk {
  RequestID requestID;
  TrackRequestParameters params{FrameType::REQUEST_OK};
  std::vector<Parameter> requestSpecificParams;
  // Track Properties (draft 18+). Populated only for TRACK_STATUS_OK; must be
  // empty for PUBLISH_OK, REQUEST_UPDATE_OK, SUBSCRIBE_NAMESPACE_OK and
  // PUBLISH_NAMESPACE_OK.
  Extensions trackProperties;

  TrackStatusOk toTrackStatusOk() const;
  static RequestOk fromTrackStatusOk(const TrackStatusOk& trackStatusOk);
  folly::Expected<PublishOk, ErrorCode> toPublishOk(
      uint64_t majorVersion) const;
  static RequestOk fromPublishOk(
      const PublishOk& publishOk,
      uint64_t majorVersion);
};

using SubscribeNamespaceOk = RequestOk;
using SubscribeTracksOk = RequestOk;
using PublishNamespaceOk = RequestOk;
using SubscribeUpdateOk = RequestOk;

struct Redirect {
  std::string connectUri;
  FullTrackName fullTrackName;
};

// Consolidated request error structure
struct RequestError {
  RequestID requestID;
  RequestErrorCode errorCode;
  std::string reasonPhrase;
  // Retry Interval: The time (in milliseconds) before the request SHOULD be
  // sent again, plus one.
  // If the value is 0, the request SHOULD NOT be retried.
  // A value of 1 indicates the request can be retried immediately.
  std::optional<std::chrono::milliseconds> retryInterval = std::nullopt;
  // Draft 18+: present only when errorCode == REDIRECT.
  std::optional<Redirect> redirect = std::nullopt;
  std::optional<proxygen::WebTransport::ErrorCode> webTransportError =
      std::nullopt;
};

// Type aliases for backward compatibility
using SubscribeError = RequestError;
using FetchError = RequestError;
using SubscribeNamespaceError = RequestError;
using SubscribeTracksError = RequestError;
using PublishNamespaceError = RequestError;
using PublishError = RequestError;
using TrackStatusError = RequestError;
using SubscribeUpdateError = RequestError;

// Error code aliases
using SubscribeErrorCode = RequestErrorCode;
using FetchErrorCode = RequestErrorCode;
using SubscribeNamespaceErrorCode = RequestErrorCode;
using SubscribeTracksErrorCode = RequestErrorCode;
using PublishNamespaceErrorCode = RequestErrorCode;
using PublishErrorCode = RequestErrorCode;
using TrackStatusErrorCode = RequestErrorCode;
using SubscribeUpdateErrorCode = RequestErrorCode;

} // namespace moxygen
