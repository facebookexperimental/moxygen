/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "moxygen/secure/SecureObjects.h"

#include <fizz/backend/openssl/OpenSSL.h>
#include <folly/io/Cursor.h>
#include <folly/io/IOBufQueue.h>
#include <folly/lang/Bits.h>
#include <folly/logging/xlog.h>
#include <openssl/crypto.h>
#include "moxygen/MoQVarint.h"

#include <algorithm>

namespace moxygen::secure {

namespace {

constexpr folly::StringPiece kKeyLabel{"MOQ 1.0 Secure Objects Secret key "};
constexpr folly::StringPiece kSaltLabel{"MOQ 1.0 Secret salt "};

using folly::makeUnexpected;

void writeVarint(folly::io::QueueAppender& appender, uint64_t value) {
  auto res = encodeMoQVarint(value, appender);
  XDCHECK(res.hasValue());
}

void writeBytes(folly::io::QueueAppender& appender, folly::ByteRange bytes) {
  if (!bytes.empty()) {
    appender.push(bytes.data(), bytes.size());
  }
}

void writeLengthPrefixed(
    folly::io::QueueAppender& appender,
    folly::StringPiece bytes) {
  writeVarint(appender, bytes.size());
  writeBytes(appender, folly::ByteRange(bytes));
}

std::string drain(folly::IOBufQueue& queue) {
  std::string out;
  if (auto buf = queue.move()) {
    out.reserve(buf->computeChainDataLength());
    for (auto range : *buf) {
      out.append(reinterpret_cast<const char*>(range.data()), range.size());
    }
  }
  return out;
}

template <typename T>
void appendBigEndian(std::string& out, T value) {
  auto be = folly::Endian::big(value);
  out.append(reinterpret_cast<const char*>(&be), sizeof(be));
}

folly::Expected<folly::Unit, SecureObjectsError> expandInto(
    const fizz::Hkdf& hkdf,
    folly::ByteRange secret,
    folly::StringPiece label,
    folly::ByteRange context,
    folly::MutableByteRange out) {
  std::string info = label.str();
  info.append(reinterpret_cast<const char*>(context.data()), context.size());
  auto infoBuf = folly::IOBuf::wrapBufferAsValue(folly::StringPiece(info));

  fizz::Error err;
  std::unique_ptr<folly::IOBuf> okm;
  if (hkdf.expand(okm, err, secret, infoBuf, out.size()) !=
      fizz::Status::Success) {
    return makeUnexpected(SecureObjectsError::CryptoFailure);
  }
  okm->coalesce();
  std::copy_n(okm->data(), out.size(), out.data());
  OPENSSL_cleanse(okm->writableData(), okm->length());
  return folly::unit;
}

} // namespace

folly::StringPiece toString(SecureObjectsError error) {
  switch (error) {
    case SecureObjectsError::UnsupportedSuite:
      return "UnsupportedSuite";
    case SecureObjectsError::InvalidBaseKey:
      return "InvalidBaseKey";
    case SecureObjectsError::ObjectIdTooLarge:
      return "ObjectIdTooLarge";
    case SecureObjectsError::InvalidProperty:
      return "InvalidProperty";
    case SecureObjectsError::DuplicateProperty:
      return "DuplicateProperty";
    case SecureObjectsError::MissingKeyId:
      return "MissingKeyId";
    case SecureObjectsError::UnknownKeyId:
      return "UnknownKeyId";
    case SecureObjectsError::MissingPriority:
      return "MissingPriority";
    case SecureObjectsError::NotNormalObject:
      return "NotNormalObject";
    case SecureObjectsError::AuthFailed:
      return "AuthFailed";
    case SecureObjectsError::MalformedPlaintext:
      return "MalformedPlaintext";
    case SecureObjectsError::TrailingBytes:
      return "TrailingBytes";
    case SecureObjectsError::NotIncreasing:
      return "NotIncreasing";
    case SecureObjectsError::CapReached:
      return "CapReached";
    case SecureObjectsError::Duplicate:
      return "Duplicate";
    case SecureObjectsError::OutsideWindow:
      return "OutsideWindow";
    case SecureObjectsError::CryptoFailure:
      return "CryptoFailure";
  }
  return "Unknown";
}

std::string serializeFullTrackName(const FullTrackName& fullTrackName) {
  folly::IOBufQueue queue{folly::IOBufQueue::cacheChainLength()};
  folly::io::QueueAppender appender(&queue, 128);
  const auto& fields = fullTrackName.trackNamespace.trackNamespace;
  writeVarint(appender, fields.size());
  for (const auto& field : fields) {
    writeLengthPrefixed(appender, field);
  }
  writeLengthPrefixed(appender, fullTrackName.trackName);
  return drain(queue);
}

folly::Expected<TrackKeyMaterial, SecureObjectsError> deriveKeySalt(
    uint16_t suite,
    uint64_t keyId,
    folly::ByteRange baseKey,
    folly::ByteRange serializedFullTrackName) {
  if (suite != kAes128GcmSha256) {
    return makeUnexpected(SecureObjectsError::UnsupportedSuite);
  }
  if (baseKey.size() < kMinBaseKeyLength) {
    return makeUnexpected(SecureObjectsError::InvalidBaseKey);
  }

  auto hkdf = fizz::openssl::createHkdf<fizz::Sha256>();
  fizz::Error err;
  std::vector<uint8_t> secret;
  if (hkdf.extract(secret, err, folly::ByteRange(), baseKey) !=
      fizz::Status::Success) {
    return makeUnexpected(SecureObjectsError::CryptoFailure);
  }

  std::string context(
      reinterpret_cast<const char*>(serializedFullTrackName.data()),
      serializedFullTrackName.size());
  appendBigEndian<uint16_t>(context, suite);
  appendBigEndian<uint64_t>(context, keyId);

  TrackKeyMaterial material;
  material.suite = suite;
  material.keyId = keyId;
  auto res = expandInto(
      hkdf,
      folly::range(secret),
      kKeyLabel,
      folly::StringPiece(context),
      folly::range(material.key));
  if (res) {
    res = expandInto(
        hkdf,
        folly::range(secret),
        kSaltLabel,
        folly::StringPiece(context),
        folly::range(material.salt));
  }
  OPENSSL_cleanse(secret.data(), secret.size());
  if (!res) {
    OPENSSL_cleanse(material.key.data(), material.key.size());
    return makeUnexpected(res.error());
  }
  return material;
}

folly::Expected<Nonce, SecureObjectsError> makeNonce(
    const std::array<uint8_t, kSaltLength>& salt,
    uint64_t group,
    uint64_t object) {
  if (object > kMaxObjectId) {
    return makeUnexpected(SecureObjectsError::ObjectIdTooLarge);
  }
  Nonce nonce = salt;
  for (size_t i = 0; i < 8; ++i) {
    nonce[i] ^= static_cast<uint8_t>(group >> (56 - 8 * i));
  }
  for (size_t i = 0; i < 4; ++i) {
    nonce[8 + i] ^= static_cast<uint8_t>(object >> (24 - 8 * i));
  }
  return nonce;
}

folly::Expected<std::string, SecureObjectsError> canonicalImmutable(
    const std::vector<Extension>& immutable) {
  std::vector<const Extension*> sorted;
  sorted.reserve(immutable.size());
  for (const auto& ext : immutable) {
    if (ext.type == kImmutableExtensionType) {
      return makeUnexpected(SecureObjectsError::InvalidProperty);
    }
    sorted.push_back(&ext);
  }
  std::sort(sorted.begin(), sorted.end(), [](const auto* a, const auto* b) {
    return a->type < b->type;
  });

  folly::IOBufQueue queue{folly::IOBufQueue::cacheChainLength()};
  folly::io::QueueAppender appender(&queue, 64);
  std::optional<uint64_t> previousType;
  for (const auto* ext : sorted) {
    if (previousType && *previousType == ext->type) {
      return makeUnexpected(SecureObjectsError::DuplicateProperty);
    }
    writeVarint(appender, ext->type - previousType.value_or(0));
    previousType = ext->type;
    if (ext->isOddType()) {
      size_t length =
          ext->arrayValue ? ext->arrayValue->computeChainDataLength() : 0;
      if (length > kMaxImmutableLength) {
        return makeUnexpected(SecureObjectsError::InvalidProperty);
      }
      writeVarint(appender, length);
      if (ext->arrayValue) {
        for (auto range : *ext->arrayValue) {
          writeBytes(appender, range);
        }
      }
    } else {
      writeVarint(appender, ext->intValue);
    }
  }
  if (queue.chainLength() > kMaxImmutableLength) {
    return makeUnexpected(SecureObjectsError::InvalidProperty);
  }
  return drain(queue);
}

folly::Expected<uint64_t, SecureObjectsError> findKeyId(
    const std::vector<Extension>& immutable) {
  std::optional<uint64_t> keyId;
  for (const auto& ext : immutable) {
    if (ext.type == kKeyIdPropertyType) {
      if (keyId) {
        return makeUnexpected(SecureObjectsError::DuplicateProperty);
      }
      keyId = ext.intValue;
    }
  }
  if (!keyId) {
    return makeUnexpected(SecureObjectsError::MissingKeyId);
  }
  return *keyId;
}

folly::Expected<std::string, SecureObjectsError> makeAad(
    uint64_t group,
    uint64_t object,
    uint8_t priority,
    folly::ByteRange immutable) {
  if (object > kMaxObjectId) {
    return makeUnexpected(SecureObjectsError::ObjectIdTooLarge);
  }
  std::string aad;
  aad.reserve(13 + immutable.size());
  appendBigEndian<uint64_t>(aad, group);
  appendBigEndian<uint32_t>(aad, static_cast<uint32_t>(object));
  aad.push_back(static_cast<char>(priority));
  aad.append(reinterpret_cast<const char*>(immutable.data()), immutable.size());
  return aad;
}

folly::Expected<TrackCipher, SecureObjectsError> TrackCipher::create(
    const TrackKeyMaterial& material) {
  if (material.suite != kAes128GcmSha256) {
    return makeUnexpected(SecureObjectsError::UnsupportedSuite);
  }
  fizz::Error err;
  std::unique_ptr<fizz::Aead> aead;
  if (fizz::openssl::OpenSSLEVPCipher::makeCipher<fizz::AESGCM128>(aead, err) !=
      fizz::Status::Success) {
    return makeUnexpected(SecureObjectsError::CryptoFailure);
  }
  // fizz only reads the IV for sequence-number nonces, which are never used.
  fizz::TrafficKey trafficKey{
      folly::IOBuf::copyBuffer(material.key.data(), material.key.size()),
      folly::IOBuf::copyBuffer(material.salt.data(), material.salt.size())};
  if (aead->setKey(err, std::move(trafficKey)) != fizz::Status::Success) {
    return makeUnexpected(SecureObjectsError::CryptoFailure);
  }
  return TrackCipher(std::move(aead), material.salt, material.keyId);
}

folly::Expected<TrackCipher, SecureObjectsError> TrackCipher::create(
    uint16_t suite,
    uint64_t keyId,
    folly::ByteRange baseKey,
    const FullTrackName& fullTrackName) {
  auto ftn = serializeFullTrackName(fullTrackName);
  auto material = deriveKeySalt(suite, keyId, baseKey, folly::StringPiece(ftn));
  if (!material) {
    return makeUnexpected(material.error());
  }
  auto cipher = create(*material);
  OPENSSL_cleanse(material->key.data(), material->key.size());
  return cipher;
}

folly::Expected<std::unique_ptr<folly::IOBuf>, SecureObjectsError>
TrackCipher::seal(
    uint64_t group,
    uint64_t object,
    uint8_t priority,
    folly::ByteRange immutable,
    const folly::IOBuf& payload) const {
  auto nonceBytes = nonce(group, object);
  if (!nonceBytes) {
    return makeUnexpected(nonceBytes.error());
  }
  auto aad = makeAad(group, object, priority, immutable);
  if (!aad) {
    return makeUnexpected(aad.error());
  }
  const size_t length = payload.computeChainDataLength();
  folly::IOBufQueue plaintext{folly::IOBufQueue::cacheChainLength()};
  folly::io::QueueAppender appender(
      &plaintext, getMoQVarintSize(length) + length + kTagLength);
  writeVarint(appender, length);
  for (auto range : payload) {
    writeBytes(appender, range);
  }
  return encryptRaw(*nonceBytes, folly::StringPiece(*aad), plaintext.move());
}

folly::Expected<std::unique_ptr<folly::IOBuf>, SecureObjectsError>
TrackCipher::open(
    uint64_t group,
    uint64_t object,
    uint8_t priority,
    folly::ByteRange immutable,
    std::unique_ptr<folly::IOBuf> wirePayload) const {
  auto nonceBytes = nonce(group, object);
  if (!nonceBytes) {
    return makeUnexpected(nonceBytes.error());
  }
  auto aad = makeAad(group, object, priority, immutable);
  if (!aad) {
    return makeUnexpected(aad.error());
  }
  auto plaintext =
      decryptRaw(*nonceBytes, folly::StringPiece(*aad), std::move(wirePayload));
  if (!plaintext) {
    return makeUnexpected(plaintext.error());
  }

  const size_t total = (*plaintext)->computeChainDataLength();
  folly::io::Cursor cursor(plaintext->get());
  auto length = decodeMoQVarint(cursor, total);
  if (!length) {
    return makeUnexpected(SecureObjectsError::MalformedPlaintext);
  }
  const size_t remaining = total - length->second;
  if (length->first > remaining) {
    return makeUnexpected(SecureObjectsError::MalformedPlaintext);
  }
  if (length->first < remaining) {
    return makeUnexpected(SecureObjectsError::TrailingBytes);
  }
  folly::IOBufQueue queue{folly::IOBufQueue::cacheChainLength()};
  queue.append(std::move(*plaintext));
  queue.trimStart(length->second);
  auto payload = queue.move();
  if (!payload) {
    payload = folly::IOBuf::create(0);
  }
  return payload;
}

folly::Expected<std::unique_ptr<folly::IOBuf>, SecureObjectsError>
TrackCipher::encryptRaw(
    const Nonce& nonce,
    folly::ByteRange aad,
    std::unique_ptr<folly::IOBuf> plaintext) const {
  if (!plaintext) {
    plaintext = folly::IOBuf::create(0);
  }
  auto aadBuf = folly::IOBuf::wrapBufferAsValue(aad);
  fizz::Error err;
  std::unique_ptr<folly::IOBuf> ciphertext;
  if (aead_->encrypt(
          ciphertext,
          err,
          std::move(plaintext),
          &aadBuf,
          folly::range(nonce),
          fizz::Aead::AeadOptions()) != fizz::Status::Success) {
    return makeUnexpected(SecureObjectsError::CryptoFailure);
  }
  return ciphertext;
}

folly::Expected<std::unique_ptr<folly::IOBuf>, SecureObjectsError>
TrackCipher::decryptRaw(
    const Nonce& nonce,
    folly::ByteRange aad,
    std::unique_ptr<folly::IOBuf> ciphertext) const {
  if (!ciphertext) {
    return makeUnexpected(SecureObjectsError::AuthFailed);
  }
  auto aadBuf = folly::IOBuf::wrapBufferAsValue(aad);
  fizz::Error err;
  folly::Optional<std::unique_ptr<folly::IOBuf>> plaintext;
  if (aead_->tryDecrypt(
          plaintext,
          err,
          std::move(ciphertext),
          &aadBuf,
          folly::range(nonce),
          fizz::Aead::AeadOptions()) != fizz::Status::Success) {
    return makeUnexpected(SecureObjectsError::CryptoFailure);
  }
  if (!plaintext) {
    return makeUnexpected(SecureObjectsError::AuthFailed);
  }
  return std::move(*plaintext);
}

folly::Expected<Sealer, SecureObjectsError> Sealer::create(
    uint16_t suite,
    uint64_t keyId,
    folly::ByteRange baseKey,
    const FullTrackName& fullTrackName,
    uint64_t maxObjects) {
  auto cipher = TrackCipher::create(suite, keyId, baseKey, fullTrackName);
  if (!cipher) {
    return makeUnexpected(cipher.error());
  }
  return Sealer(std::move(*cipher), std::min(maxObjects, kMaxObjectsPerKey));
}

folly::Expected<std::unique_ptr<folly::IOBuf>, SecureObjectsError> Sealer::seal(
    ObjectHeader& header,
    const folly::IOBuf& payload) {
  if (header.status != ObjectStatus::NORMAL) {
    return makeUnexpected(SecureObjectsError::NotNormalObject);
  }
  if (!header.priority) {
    return makeUnexpected(SecureObjectsError::MissingPriority);
  }
  if (header.id > kMaxObjectId) {
    return makeUnexpected(SecureObjectsError::ObjectIdTooLarge);
  }
  if (count_ >= maxObjects_) {
    return makeUnexpected(SecureObjectsError::CapReached);
  }
  const std::pair<uint64_t, uint64_t> location{header.group, header.id};
  if (last_ && location <= *last_) {
    return makeUnexpected(SecureObjectsError::NotIncreasing);
  }

  std::vector<Extension> immutable = header.extensions.getImmutableExtensions();
  const auto& mutableExts = header.extensions.getMutableExtensions();
  immutable.insert(immutable.end(), mutableExts.begin(), mutableExts.end());
  for (const auto& ext : immutable) {
    if (ext.type == kKeyIdPropertyType) {
      return makeUnexpected(SecureObjectsError::DuplicateProperty);
    }
    // Relay caches act on the gap properties; sealed objects never carry them.
    if (ext.type == kPriorGroupIdGapExtensionType ||
        ext.type == kPriorObjectIdGapExtensionType) {
      return makeUnexpected(SecureObjectsError::InvalidProperty);
    }
  }
  immutable.emplace_back(kKeyIdPropertyType, cipher_.keyId());
  std::stable_sort(
      immutable.begin(),
      immutable.end(),
      [](const Extension& a, const Extension& b) { return a.type < b.type; });

  auto immutableBytes = canonicalImmutable(immutable);
  if (!immutableBytes) {
    return makeUnexpected(immutableBytes.error());
  }
  auto wire = cipher_.seal(
      header.group,
      header.id,
      *header.priority,
      folly::StringPiece(*immutableBytes),
      payload);
  if (!wire) {
    return makeUnexpected(wire.error());
  }
  last_ = location;
  ++count_;
  header.extensions = Extensions({}, immutable);
  header.length = (*wire)->computeChainDataLength();
  return std::move(*wire);
}

folly::Expected<Opener, SecureObjectsError> Opener::create(
    uint16_t suite,
    uint64_t keyId,
    folly::ByteRange baseKey,
    const FullTrackName& fullTrackName) {
  auto cipher = TrackCipher::create(suite, keyId, baseKey, fullTrackName);
  if (!cipher) {
    return makeUnexpected(cipher.error());
  }
  return Opener(std::move(*cipher));
}

folly::Expected<std::unique_ptr<folly::IOBuf>, SecureObjectsError> Opener::open(
    const ObjectHeader& header,
    std::unique_ptr<folly::IOBuf> wirePayload) {
  if (header.status != ObjectStatus::NORMAL) {
    return makeUnexpected(SecureObjectsError::NotNormalObject);
  }
  if (!header.priority) {
    return makeUnexpected(SecureObjectsError::MissingPriority);
  }
  if (header.id > kMaxObjectId) {
    return makeUnexpected(SecureObjectsError::ObjectIdTooLarge);
  }
  const auto& immutable = header.extensions.getImmutableExtensions();
  auto keyId = findKeyId(immutable);
  if (!keyId) {
    return makeUnexpected(keyId.error());
  }
  if (*keyId != cipher_.keyId()) {
    return makeUnexpected(SecureObjectsError::UnknownKeyId);
  }
  auto window = checkWindow(header.group, header.id);
  if (!window) {
    return makeUnexpected(window.error());
  }
  auto immutableBytes = canonicalImmutable(immutable);
  if (!immutableBytes) {
    return makeUnexpected(immutableBytes.error());
  }
  auto payload = cipher_.open(
      header.group,
      header.id,
      *header.priority,
      folly::StringPiece(*immutableBytes),
      std::move(wirePayload));
  if (!payload) {
    return makeUnexpected(payload.error());
  }
  record(header.group, header.id);
  return std::move(*payload);
}

folly::Expected<folly::Unit, SecureObjectsError> Opener::checkWindow(
    uint64_t group,
    uint64_t object) const {
  if (maxGroup_ && group < *maxGroup_ &&
      *maxGroup_ - group >= kDuplicateWindowGroups) {
    return makeUnexpected(SecureObjectsError::OutsideWindow);
  }
  auto it = accepted_.find(group);
  if (it != accepted_.end() && object <= it->second) {
    return makeUnexpected(SecureObjectsError::Duplicate);
  }
  return folly::unit;
}

void Opener::record(uint64_t group, uint64_t object) {
  auto [it, inserted] = accepted_.try_emplace(group, object);
  if (!inserted) {
    it->second = std::max(it->second, object);
  }
  if (!maxGroup_ || group > *maxGroup_) {
    maxGroup_ = group;
    if (group >= kDuplicateWindowGroups) {
      accepted_.erase(
          accepted_.begin(),
          accepted_.upper_bound(group - kDuplicateWindowGroups));
    }
  }
}

} // namespace moxygen::secure
