/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <fizz/crypto/aead/Aead.h>
#include <folly/Expected.h>
#include <folly/Range.h>
#include <folly/io/IOBuf.h>
#include <moxygen/MoQTypes.h>

#include <array>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

// MoQ Secure Objects (draft-ietf-moq-secure-objects-01) over MoQT-18 wire
// encoding. Only cipher suite 0x0004 (AES_128_GCM_SHA256_128) is supported.
// No Encrypted Properties List and no padding: the plaintext is exactly
// varint(length) || payload.
namespace moxygen::secure {

constexpr uint16_t kAes128GcmSha256 = 0x0004;

// Key ID object property, carried inside the immutable (0x0B) container. Not
// the draft's 0x02: moxygen and MoQT-23 read 0x02 as a delivery timeout, and
// getIntExtension searches the immutable list too. Revisit when the draft
// assigns a free number.
constexpr uint64_t kKeyIdPropertyType = 0x2A;

constexpr size_t kKeyLength = 16;
constexpr size_t kSaltLength = 12;
constexpr size_t kNonceLength = 12;
constexpr size_t kTagLength = 16;
constexpr size_t kMinBaseKeyLength = 16;
constexpr uint64_t kMaxObjectId = 0xFFFFFFFF;
constexpr uint64_t kMaxObjectsPerKey = uint64_t(1) << 24;
constexpr uint64_t kDuplicateWindowGroups = 64;
// moxygen relays close the session on a 0x0B value longer than this, so the
// cap applies to the whole container, not to each property in it.
constexpr size_t kMaxImmutableLength = 1024;

enum class SecureObjectsError : uint8_t {
  UnsupportedSuite,
  InvalidBaseKey,
  ObjectIdTooLarge,
  InvalidProperty,
  DuplicateProperty,
  MissingKeyId,
  UnknownKeyId,
  MissingPriority,
  NotNormalObject,
  AuthFailed,
  MalformedPlaintext,
  TrailingBytes,
  NotIncreasing,
  CapReached,
  Duplicate,
  OutsideWindow,
  CryptoFailure,
};

folly::StringPiece toString(SecureObjectsError error);

using Nonce = std::array<uint8_t, kNonceLength>;

struct TrackKeyMaterial {
  uint16_t suite{kAes128GcmSha256};
  uint64_t keyId{0};
  std::array<uint8_t, kKeyLength> key{};
  std::array<uint8_t, kSaltLength> salt{};
};

// SO 3.3.1: varint tuple count, varint length and bytes per namespace field,
// then varint length and bytes of the track name (MoQT-18 varints).
std::string serializeFullTrackName(const FullTrackName& fullTrackName);

// SO 3.7, on HKDF-SHA256:
//   secret = Extract("", baseKey)
//   key    = Expand(secret, "MOQ 1.0 Secure Objects Secret key " || ftn ||
//                   u16 suite || u64 keyId, 16)
//   salt   = Expand(secret, "MOQ 1.0 Secret salt " || ftn || u16 suite ||
//                   u64 keyId, 12)
folly::Expected<TrackKeyMaterial, SecureObjectsError> deriveKeySalt(
    uint16_t suite,
    uint64_t keyId,
    folly::ByteRange baseKey,
    folly::ByteRange serializedFullTrackName);

// SO 3.6: salt XOR (u64 group || u32 object).
folly::Expected<Nonce, SecureObjectsError> makeNonce(
    const std::array<uint8_t, kSaltLength>& salt,
    uint64_t group,
    uint64_t object);

// Canonical MoQT-18 Key-Value-Pair bytes for an immutable property list:
// ascending types, delta-encoded, minimal varints, no duplicate types, no
// nested 0x0B. These are the 0x0B container's inner bytes and the property
// bytes of the AAD. moxygen relays re-encode the container in exactly this
// form, so a publisher that writes anything else fails authentication after
// one hop.
folly::Expected<std::string, SecureObjectsError> canonicalImmutable(
    const std::vector<Extension>& immutable);

// Returns the Key ID property's value from an immutable property list.
folly::Expected<uint64_t, SecureObjectsError> findKeyId(
    const std::vector<Extension>& immutable);

// SO 3.5: u64 group || u32 object || u8 priority || immutable bytes. The
// immutable bytes are the container's inner bytes and include the Key ID.
folly::Expected<std::string, SecureObjectsError> makeAad(
    uint64_t group,
    uint64_t object,
    uint8_t priority,
    folly::ByteRange immutable);

// AEAD state for one (track, Key ID). Not thread safe: the fizz cipher keeps
// per-call state.
class TrackCipher {
 public:
  static folly::Expected<TrackCipher, SecureObjectsError> create(
      const TrackKeyMaterial& material);

  static folly::Expected<TrackCipher, SecureObjectsError> create(
      uint16_t suite,
      uint64_t keyId,
      folly::ByteRange baseKey,
      const FullTrackName& fullTrackName);

  uint64_t keyId() const {
    return keyId_;
  }

  folly::Expected<Nonce, SecureObjectsError> nonce(
      uint64_t group,
      uint64_t object) const {
    return makeNonce(salt_, group, object);
  }

  // Returns ciphertext || tag over varint(len(payload)) || payload. Does not
  // track nonce use; callers that seal more than once per key use Sealer.
  folly::Expected<std::unique_ptr<folly::IOBuf>, SecureObjectsError> seal(
      uint64_t group,
      uint64_t object,
      uint8_t priority,
      folly::ByteRange immutable,
      const folly::IOBuf& payload) const;

  // Returns the payload. Fails on authentication failure, a malformed length,
  // or any bytes after the payload (an Encrypted Properties List or padding).
  folly::Expected<std::unique_ptr<folly::IOBuf>, SecureObjectsError> open(
      uint64_t group,
      uint64_t object,
      uint8_t priority,
      folly::ByteRange immutable,
      std::unique_ptr<folly::IOBuf> wirePayload) const;

  // Raw AEAD with a caller-built plaintext and AAD, for test vectors.
  folly::Expected<std::unique_ptr<folly::IOBuf>, SecureObjectsError> encryptRaw(
      const Nonce& nonce,
      folly::ByteRange aad,
      std::unique_ptr<folly::IOBuf> plaintext) const;

  folly::Expected<std::unique_ptr<folly::IOBuf>, SecureObjectsError> decryptRaw(
      const Nonce& nonce,
      folly::ByteRange aad,
      std::unique_ptr<folly::IOBuf> ciphertext) const;

 private:
  TrackCipher(
      std::unique_ptr<fizz::Aead> aead,
      const std::array<uint8_t, kSaltLength>& salt,
      uint64_t keyId)
      : aead_(std::move(aead)), salt_(salt), keyId_(keyId) {}

  std::unique_ptr<fizz::Aead> aead_;
  std::array<uint8_t, kSaltLength> salt_;
  uint64_t keyId_;
};

// Seals every object of one track under one key. (group, object) must be
// strictly increasing across calls, so a nonce is never used twice, and the
// key stops after maxObjects seals.
class Sealer {
 public:
  // maxObjects is clamped to kMaxObjectsPerKey.
  static folly::Expected<Sealer, SecureObjectsError> create(
      uint16_t suite,
      uint64_t keyId,
      folly::ByteRange baseKey,
      const FullTrackName& fullTrackName,
      uint64_t maxObjects = kMaxObjectsPerKey);

  // Seals a NORMAL object with an explicit priority. Moves every mutable
  // property into the immutable list, adds the Key ID, and replaces
  // header.extensions with the canonical immutable list and header.length
  // with the wire payload length. Refuses the relay gap properties (0x3C,
  // 0x3E) and an immutable container longer than kMaxImmutableLength. On
  // failure the header is unchanged and no nonce is consumed.
  folly::Expected<std::unique_ptr<folly::IOBuf>, SecureObjectsError> seal(
      ObjectHeader& header,
      const folly::IOBuf& payload);

  uint64_t sealedCount() const {
    return count_;
  }

  uint64_t maxObjects() const {
    return maxObjects_;
  }

 private:
  Sealer(TrackCipher cipher, uint64_t maxObjects)
      : cipher_(std::move(cipher)), maxObjects_(maxObjects) {}

  TrackCipher cipher_;
  uint64_t maxObjects_;
  uint64_t count_{0};
  std::optional<std::pair<uint64_t, uint64_t>> last_;
};

// Opens the objects of one track under one key. Accepts each (group, object)
// at most once: it keeps the highest accepted object ID for each of the last
// kDuplicateWindowGroups groups and drops anything older or repeated. Only
// authenticated objects update the window.
class Opener {
 public:
  static folly::Expected<Opener, SecureObjectsError> create(
      uint16_t suite,
      uint64_t keyId,
      folly::ByteRange baseKey,
      const FullTrackName& fullTrackName);

  // header.priority must be the effective publisher priority. Mutable
  // properties are not authenticated and are ignored.
  folly::Expected<std::unique_ptr<folly::IOBuf>, SecureObjectsError> open(
      const ObjectHeader& header,
      std::unique_ptr<folly::IOBuf> wirePayload);

 private:
  explicit Opener(TrackCipher cipher) : cipher_(std::move(cipher)) {}

  folly::Expected<folly::Unit, SecureObjectsError> checkWindow(
      uint64_t group,
      uint64_t object) const;
  void record(uint64_t group, uint64_t object);

  TrackCipher cipher_;
  std::optional<uint64_t> maxGroup_;
  // group -> highest accepted object ID, for groups inside the window.
  std::map<uint64_t, uint64_t> accepted_;
};

} // namespace moxygen::secure
