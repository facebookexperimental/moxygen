/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "moxygen/secure/SecureObjects.h"

#include <folly/FileUtil.h>
#include <folly/String.h>
#include <folly/io/Cursor.h>
#include <folly/io/IOBufQueue.h>
#include <folly/json/dynamic.h>
#include <folly/json/json.h>
#include <folly/portability/GTest.h>
#include <folly/testing/TestUtil.h>
#include "moxygen/MoQFramer.h"
#include "moxygen/MoQVarint.h"
#include "moxygen/MoQVersions.h"

#include <algorithm>
#include <limits>

using namespace moxygen;
using namespace moxygen::secure;

namespace {

constexpr uint64_t kMaxGroup = std::numeric_limits<uint64_t>::max();

folly::ByteRange bytesOf(const std::string& s) {
  return folly::StringPiece(s);
}

std::string hex(folly::ByteRange bytes) {
  return folly::hexlify(bytes);
}

std::string hex(const folly::IOBuf& buf) {
  auto coalesced = buf.cloneCoalescedAsValue();
  return folly::hexlify(folly::ByteRange(coalesced.data(), coalesced.length()));
}

std::unique_ptr<folly::IOBuf> fromHex(folly::StringPiece hexBytes) {
  return folly::IOBuf::copyBuffer(folly::unhexlify(hexBytes));
}

// A private, writable copy, as a receiver gets from the network.
std::unique_ptr<folly::IOBuf> copyOf(const folly::IOBuf& buf) {
  auto coalesced = buf.cloneCoalescedAsValue();
  return folly::IOBuf::copyBuffer(coalesced.data(), coalesced.length());
}

FullTrackName track(std::vector<std::string> ns, std::string name) {
  return FullTrackName{TrackNamespace(std::move(ns)), std::move(name)};
}

FullTrackName callTrack(const std::string& role, const std::string& name) {
  return track({"hatch", "voice", "TESTclientufragXXXXXXXX", "1", role}, name);
}

std::string baseKey(uint8_t first, int step) {
  std::string key(32, '\0');
  for (size_t i = 0; i < key.size(); ++i) {
    key[i] = static_cast<char>(first + step * static_cast<int>(i));
  }
  return key;
}

const std::string kBaseKey = baseKey(0x00, 1);
const std::string kOtherBaseKey = baseKey(0xff, -1);

std::unique_ptr<folly::IOBuf> patternPayload(uint8_t first, size_t length) {
  auto buf = folly::IOBuf::create(length);
  for (size_t i = 0; i < length; ++i) {
    buf->writableTail()[i] = static_cast<uint8_t>(first + i);
  }
  buf->append(length);
  return buf;
}

std::vector<Extension> locProperties(uint64_t timescale) {
  std::vector<Extension> props;
  props.emplace_back(8, timescale);
  props.emplace_back(16, 123456789);
  props.emplace_back(17, folly::IOBuf::copyBuffer("opus"));
  return props;
}

bool sameBytes(const folly::IOBuf& a, const folly::IOBuf& b) {
  return folly::IOBufEqualTo()(a, b);
}

Sealer makeSealer(
    const FullTrackName& ftn,
    uint64_t maxObjects = kMaxObjectsPerKey) {
  auto sealer =
      Sealer::create(kAes128GcmSha256, 1, bytesOf(kBaseKey), ftn, maxObjects);
  EXPECT_TRUE(sealer.hasValue());
  return std::move(*sealer);
}

Opener makeOpener(
    const FullTrackName& ftn,
    const std::string& key = kBaseKey,
    uint64_t keyId = 1) {
  auto opener = Opener::create(kAes128GcmSha256, keyId, bytesOf(key), ftn);
  EXPECT_TRUE(opener.hasValue());
  return std::move(*opener);
}

ObjectHeader objectHeader(
    uint64_t group,
    uint64_t object,
    uint8_t priority = 128,
    const std::vector<Extension>& immutable = {}) {
  return ObjectHeader(
      group,
      0,
      object,
      priority,
      ObjectStatus::NORMAL,
      Extensions({}, immutable));
}

// --- draft-ietf-moq-secure-objects-01 Appendix B ---

const std::string kDraftBaseKey = "sixteen byte key";
const FullTrackName kDraftTrack =
    track({"example.com", "meeting-123"}, "video");
constexpr folly::StringPiece kDraftSalt = "dc11a8d516c299f44b24be8d";
// The draft encodes Key ID 7 with a fixed 16-bit type and a length byte,
// which is not MoQT-18 Key-Value-Pair encoding. These bytes exercise the AAD
// layout only.
constexpr folly::StringPiece kDraftKeyIdBytes = "00020107";

TEST(SecureObjectsVectors, FullTrackNameB1) {
  EXPECT_EQ(
      folly::hexlify(serializeFullTrackName(track({"example.com"}, "audio"))),
      "010b6578616d706c652e636f6d05617564696f");
  EXPECT_EQ(
      folly::hexlify(serializeFullTrackName(kDraftTrack)),
      "020b6578616d706c652e636f6d0b6d656574696e672d31323305766964656f");
  EXPECT_EQ(
      folly::hexlify(serializeFullTrackName(
          track({"example.com", "meeting-123", "floor-1"}, "slides"))),
      "030b6578616d706c652e636f6d0b6d656574696e672d31323307666c6f6f722d3106"
      "736c69646573");
}

TEST(SecureObjectsVectors, FullTrackNameUsesMoqVarints) {
  std::string longName(200, 'n');
  auto ftn = serializeFullTrackName(track({}, longName));
  EXPECT_EQ(folly::hexlify(ftn.substr(0, 3)), "0080c8");
  EXPECT_EQ(ftn.size(), 3 + longName.size());
}

TEST(SecureObjectsVectors, KeyDerivationB2Suite4) {
  auto ftn = serializeFullTrackName(kDraftTrack);
  auto material = deriveKeySalt(
      kAes128GcmSha256, 7, bytesOf(kDraftBaseKey), folly::StringPiece(ftn));
  ASSERT_TRUE(material.hasValue());
  EXPECT_EQ(
      hex(folly::range(material->key)), "eb3b95606d7c4775688c121e8f06832c");
  EXPECT_EQ(hex(folly::range(material->salt)), kDraftSalt.str());
  EXPECT_EQ(material->keyId, 7);
  EXPECT_EQ(material->suite, kAes128GcmSha256);
}

TEST(SecureObjectsVectors, NonceAndAadB3) {
  struct Vector {
    uint64_t group;
    uint64_t object;
    uint8_t priority;
    folly::StringPiece nonce;
    folly::StringPiece aad;
  };
  const Vector vectors[] = {
      {0,
       0,
       0,
       "dc11a8d516c299f44b24be8d",
       "0000000000000000000000000000020107"},
      {42,
       1,
       128,
       "dc11a8d516c299de4b24be8c",
       "000000000000002a000000018000020107"},
      {kMaxGroup,
       kMaxObjectId,
       255,
       "23ee572ae93d660bb4db4172",
       "ffffffffffffffffffffffffff00020107"},
  };
  std::array<uint8_t, kSaltLength> salt{};
  auto saltBytes = folly::unhexlify(kDraftSalt);
  std::copy_n(saltBytes.begin(), salt.size(), salt.begin());
  auto immutable = folly::unhexlify(kDraftKeyIdBytes);
  for (const auto& v : vectors) {
    auto nonce = makeNonce(salt, v.group, v.object);
    ASSERT_TRUE(nonce.hasValue());
    EXPECT_EQ(hex(folly::range(*nonce)), v.nonce.str());
    auto aad =
        makeAad(v.group, v.object, v.priority, folly::StringPiece(immutable));
    ASSERT_TRUE(aad.hasValue());
    EXPECT_EQ(folly::hexlify(*aad), v.aad.str());
  }
}

TEST(SecureObjectsVectors, EncryptionB4Suite4) {
  auto cipher = TrackCipher::create(
      kAes128GcmSha256, 7, bytesOf(kDraftBaseKey), kDraftTrack);
  ASSERT_TRUE(cipher.hasValue());
  auto nonce = cipher->nonce(42, 1);
  ASSERT_TRUE(nonce.hasValue());
  EXPECT_EQ(hex(folly::range(*nonce)), "dc11a8d516c299de4b24be8c");

  auto immutable = folly::unhexlify(
      std::string(kDraftKeyIdBytes) + "00040872656c61792d6f6b");
  auto aad = makeAad(42, 1, 128, folly::StringPiece(immutable));
  ASSERT_TRUE(aad.hasValue());
  EXPECT_EQ(
      folly::hexlify(*aad),
      "000000000000002a00000001800002010700040872656c61792d6f6b");

  // varint(14) || "hello from moq" || Encrypted Properties List
  constexpr folly::StringPiece kPlaintext =
      "0e68656c6c6f2066726f6d206d6f71000a1001000d666f722d657965732d6f6e6c79";
  constexpr folly::StringPiece kCiphertext =
      "facafee5c450bd140759bdffa6eef6948ae6dbfdb7ba87cf3e161a641b27f952eb4f13"
      "b18e351d4e7e344675f0dc96e0cd5e";
  auto ciphertext =
      cipher->encryptRaw(*nonce, folly::StringPiece(*aad), fromHex(kPlaintext));
  ASSERT_TRUE(ciphertext.hasValue());
  EXPECT_EQ(hex(**ciphertext), kCiphertext.str());

  auto plaintext = cipher->decryptRaw(
      *nonce, folly::StringPiece(*aad), fromHex(kCiphertext));
  ASSERT_TRUE(plaintext.hasValue());
  EXPECT_EQ(hex(**plaintext), kPlaintext.str());

  // We never accept an Encrypted Properties List.
  auto opened = cipher->open(
      42, 1, 128, folly::StringPiece(immutable), fromHex(kCiphertext));
  ASSERT_TRUE(opened.hasError());
  EXPECT_EQ(opened.error(), SecureObjectsError::TrailingBytes);

  // GCM is a stream cipher: sealing just the payload reproduces the vector's
  // first 15 ciphertext bytes, the encrypted varint(14) || payload.
  auto sealed = cipher->seal(
      42,
      1,
      128,
      folly::StringPiece(immutable),
      *folly::IOBuf::copyBuffer("hello from moq"));
  ASSERT_TRUE(sealed.hasValue());
  EXPECT_EQ((*sealed)->computeChainDataLength(), 15 + kTagLength);
  EXPECT_EQ(hex(**sealed).substr(0, 30), kCiphertext.subpiece(0, 30).str());
  auto roundTrip =
      cipher->open(42, 1, 128, folly::StringPiece(immutable), copyOf(**sealed));
  ASSERT_TRUE(roundTrip.hasValue());
  EXPECT_EQ((*roundTrip)->moveToFbString().toStdString(), "hello from moq");
}

TEST(SecureObjects, RejectsOtherSuites) {
  auto ftn = serializeFullTrackName(kDraftTrack);
  for (uint16_t suite : {0x0000, 0x0001, 0x0002, 0x0003, 0x0005, 0xF000}) {
    auto material = deriveKeySalt(
        suite, 7, bytesOf(kDraftBaseKey), folly::StringPiece(ftn));
    ASSERT_TRUE(material.hasError()) << suite;
    EXPECT_EQ(material.error(), SecureObjectsError::UnsupportedSuite);
    EXPECT_EQ(
        Sealer::create(suite, 1, bytesOf(kBaseKey), kDraftTrack).error(),
        SecureObjectsError::UnsupportedSuite);
    EXPECT_EQ(
        Opener::create(suite, 1, bytesOf(kBaseKey), kDraftTrack).error(),
        SecureObjectsError::UnsupportedSuite);
  }
  TrackKeyMaterial material;
  material.suite = 0x0005;
  EXPECT_EQ(
      TrackCipher::create(material).error(),
      SecureObjectsError::UnsupportedSuite);
}

TEST(SecureObjects, RejectsShortBaseKey) {
  auto ftn = serializeFullTrackName(kDraftTrack);
  for (size_t length : {0, 1, 15}) {
    std::string key(length, 'k');
    auto material = deriveKeySalt(
        kAes128GcmSha256, 1, folly::StringPiece(key), folly::StringPiece(ftn));
    ASSERT_TRUE(material.hasError());
    EXPECT_EQ(material.error(), SecureObjectsError::InvalidBaseKey);
  }
}

TEST(SecureObjects, ObjectIdLimit) {
  std::array<uint8_t, kSaltLength> salt{};
  EXPECT_TRUE(makeNonce(salt, kMaxGroup, kMaxObjectId).hasValue());
  EXPECT_EQ(
      makeNonce(salt, 0, kMaxObjectId + 1).error(),
      SecureObjectsError::ObjectIdTooLarge);
  EXPECT_EQ(
      makeAad(0, kMaxObjectId + 1, 0, {}).error(),
      SecureObjectsError::ObjectIdTooLarge);

  auto cipher =
      TrackCipher::create(kAes128GcmSha256, 1, bytesOf(kBaseKey), kDraftTrack);
  ASSERT_TRUE(cipher.hasValue());
  auto payload = folly::IOBuf::copyBuffer("x");
  EXPECT_EQ(
      cipher->seal(0, kMaxObjectId + 1, 0, {}, *payload).error(),
      SecureObjectsError::ObjectIdTooLarge);
  auto wire = cipher->seal(kMaxGroup, kMaxObjectId, 0, {}, *payload);
  ASSERT_TRUE(wire.hasValue());
  EXPECT_TRUE(
      cipher->open(kMaxGroup, kMaxObjectId, 0, {}, copyOf(**wire)).hasValue());
  EXPECT_EQ(
      cipher->open(kMaxGroup, kMaxObjectId + 1, 0, {}, copyOf(**wire)).error(),
      SecureObjectsError::ObjectIdTooLarge);
}

// --- Canonical immutable properties ---

TEST(SecureObjectsCanonical, Encoding) {
  EXPECT_EQ(canonicalImmutable({}).value(), "");

  std::vector<Extension> keyIdOnly;
  keyIdOnly.emplace_back(kKeyIdPropertyType, 7);
  EXPECT_EQ(folly::hexlify(canonicalImmutable(keyIdOnly).value()), "2a07");

  // Unsorted input; even types carry a varint, odd types length || bytes.
  std::vector<Extension> props;
  props.emplace_back(17, folly::IOBuf::copyBuffer("opus"));
  props.emplace_back(16, 123456789);
  props.emplace_back(kKeyIdPropertyType, 1);
  props.emplace_back(8, 48000);
  EXPECT_EQ(
      folly::hexlify(canonicalImmutable(props).value()),
      "08c0bb80"
      "08e75bcd15"
      "01046f707573"
      "1901");
}

TEST(SecureObjectsCanonical, MinimalVarints) {
  struct Case {
    uint64_t value;
    folly::StringPiece encoded;
  };
  const Case cases[] = {
      {0, "00"},
      {127, "7f"},
      {128, "8080"},
      {16383, "bfff"},
      {16384, "c04000"},
      {kMaxGroup, "ffffffffffffffffff"},
  };
  for (const auto& c : cases) {
    std::vector<Extension> props;
    props.emplace_back(kKeyIdPropertyType, c.value);
    EXPECT_EQ(
        folly::hexlify(canonicalImmutable(props).value()),
        "2a" + c.encoded.str());
  }

  std::vector<Extension> props;
  props.emplace_back(kPriorObjectIdGapExtensionType, 1);
  props.emplace_back(201, nullptr);
  EXPECT_EQ(folly::hexlify(canonicalImmutable(props).value()), "3e01808b00");
}

TEST(SecureObjectsCanonical, Rejects) {
  std::vector<Extension> duplicate;
  duplicate.emplace_back(8, 1);
  duplicate.emplace_back(8, 1);
  EXPECT_EQ(
      canonicalImmutable(duplicate).error(),
      SecureObjectsError::DuplicateProperty);

  std::vector<Extension> nested;
  nested.emplace_back(kImmutableExtensionType, folly::IOBuf::create(0));
  EXPECT_EQ(
      canonicalImmutable(nested).error(), SecureObjectsError::InvalidProperty);

  std::vector<Extension> oversizedValue;
  oversizedValue.emplace_back(
      17, folly::IOBuf::copyBuffer(std::string(kMaxImmutableLength + 1, 'v')));
  EXPECT_EQ(
      canonicalImmutable(oversizedValue).error(),
      SecureObjectsError::InvalidProperty);

  std::vector<Extension> oversizedTotal;
  oversizedTotal.emplace_back(
      17, folly::IOBuf::copyBuffer(std::string(600, 'v')));
  oversizedTotal.emplace_back(
      19, folly::IOBuf::copyBuffer(std::string(600, 'v')));
  EXPECT_EQ(
      canonicalImmutable(oversizedTotal).error(),
      SecureObjectsError::InvalidProperty);

  std::vector<Extension> twoKeyIds;
  twoKeyIds.emplace_back(kKeyIdPropertyType, 1);
  twoKeyIds.emplace_back(kKeyIdPropertyType, 2);
  EXPECT_EQ(
      findKeyId(twoKeyIds).error(), SecureObjectsError::DuplicateProperty);
  EXPECT_EQ(
      findKeyId(locProperties(48000)).error(),
      SecureObjectsError::MissingKeyId);
}

// Builds the object property block (length-prefixed when asked) holding only
// a 0x0B container with `inner`.
std::unique_ptr<folly::IOBuf> containerBlock(
    folly::StringPiece inner,
    bool withLengthPrefix) {
  folly::IOBufQueue block{folly::IOBufQueue::cacheChainLength()};
  folly::io::QueueAppender appender(&block, 64);
  EXPECT_TRUE(encodeMoQVarint(kImmutableExtensionType, appender).hasValue());
  EXPECT_TRUE(encodeMoQVarint(inner.size(), appender).hasValue());
  appender.push(folly::ByteRange(inner));
  if (!withLengthPrefix) {
    return block.move();
  }
  folly::IOBufQueue prefixed{folly::IOBufQueue::cacheChainLength()};
  folly::io::QueueAppender prefixAppender(&prefixed, 16);
  EXPECT_TRUE(encodeMoQVarint(block.chainLength(), prefixAppender).hasValue());
  prefixed.append(block.move());
  return prefixed.move();
}

ObjectHeader parseWithMoxygen(const folly::IOBuf& prefixedBlock) {
  MoQFrameParser parser;
  parser.initializeVersion(kVersionDraft18);
  folly::io::Cursor cursor(&prefixedBlock);
  size_t length = prefixedBlock.computeChainDataLength();
  ObjectHeader header;
  auto res = parser.parseExtensions(cursor, length, header);
  EXPECT_TRUE(res.hasValue());
  EXPECT_EQ(length, 0);
  return header;
}

std::string writeWithMoxygen(const Extensions& extensions) {
  MoQFrameWriter writer;
  writer.initializeVersion(kVersionDraft18);
  folly::IOBufQueue out{folly::IOBufQueue::cacheChainLength()};
  size_t size = 0;
  bool error = false;
  writer.writeExtensions(
      out, extensions, size, error, /*withLengthPrefix=*/false);
  EXPECT_FALSE(error);
  return hex(*out.move());
}

std::vector<std::vector<Extension>> canonicalCases() {
  std::vector<std::vector<Extension>> cases;
  cases.emplace_back();
  cases.back().emplace_back(kKeyIdPropertyType, 1);

  cases.push_back(locProperties(48000));
  cases.back().emplace_back(kKeyIdPropertyType, 1);

  cases.emplace_back();
  cases.back().emplace_back(kKeyIdPropertyType, kMaxGroup);
  cases.back().emplace_back(8, 16384);
  cases.back().emplace_back(
      15, folly::IOBuf::copyBuffer(std::string(200, 'a')));
  cases.back().emplace_back(kPriorGroupIdGapExtensionType, 3);
  cases.back().emplace_back(1001, folly::IOBuf::create(0));
  return cases;
}

// An RTG relay parses the 0x0B container and writes it again with moxygen's
// writer. Canonical bytes survive that byte for byte.
TEST(SecureObjectsCanonical, MoxygenRoundTripIsByteIdentical) {
  for (const auto& props : canonicalCases()) {
    auto inner = canonicalImmutable(props);
    ASSERT_TRUE(inner.hasValue());

    auto header = parseWithMoxygen(*containerBlock(*inner, true));
    EXPECT_TRUE(header.extensions.getMutableExtensions().empty());
    EXPECT_EQ(header.extensions.getImmutableExtensions().size(), props.size());
    EXPECT_EQ(
        canonicalImmutable(header.extensions.getImmutableExtensions()).value(),
        *inner);
    EXPECT_EQ(
        writeWithMoxygen(header.extensions),
        hex(*containerBlock(*inner, false)));

    // Mutable properties around the container leave its bytes unchanged.
    std::vector<Extension> mutableExts;
    mutableExts.emplace_back(4, 9);
    mutableExts.emplace_back(0x40, 1);
    Extensions withMutable(
        mutableExts, header.extensions.getImmutableExtensions());
    auto reparsed = parseWithMoxygen(*[&] {
      MoQFrameWriter writer;
      writer.initializeVersion(kVersionDraft18);
      folly::IOBufQueue out{folly::IOBufQueue::cacheChainLength()};
      size_t size = 0;
      bool error = false;
      writer.writeExtensions(out, withMutable, size, error);
      EXPECT_FALSE(error);
      return out.move();
    }());
    EXPECT_EQ(
        canonicalImmutable(reparsed.extensions.getImmutableExtensions())
            .value(),
        *inner);
  }
}

// A non-minimal varint does not survive a relay, which is why the AAD is
// built from the canonical form rather than the received bytes.
TEST(SecureObjectsCanonical, MoxygenNormalizesNonCanonicalBytes) {
  auto nonMinimal = folly::unhexlify("2a8001");
  auto header =
      parseWithMoxygen(*containerBlock(folly::StringPiece(nonMinimal), true));
  EXPECT_EQ(findKeyId(header.extensions.getImmutableExtensions()).value(), 1);
  EXPECT_EQ(writeWithMoxygen(header.extensions), "0b022a01");
}

// --- Seal and open ---

TEST(SecureObjectsCipher, LengthPrefixes) {
  auto cipher =
      TrackCipher::create(kAes128GcmSha256, 1, bytesOf(kBaseKey), kDraftTrack);
  ASSERT_TRUE(cipher.hasValue());
  auto immutable = canonicalImmutable({Extension(kKeyIdPropertyType, 1)});
  ASSERT_TRUE(immutable.hasValue());
  struct Case {
    size_t length;
    size_t prefix;
  };
  const Case cases[] = {
      {0, 1}, {1, 1}, {127, 1}, {128, 2}, {16383, 2}, {16384, 3}};
  uint64_t object = 0;
  for (const auto& c : cases) {
    auto payload = patternPayload(0x10, c.length);
    auto wire =
        cipher->seal(0, object, 7, folly::StringPiece(*immutable), *payload);
    ASSERT_TRUE(wire.hasValue());
    EXPECT_EQ(
        (*wire)->computeChainDataLength(), c.prefix + c.length + kTagLength);
    auto opened = cipher->open(
        0, object, 7, folly::StringPiece(*immutable), copyOf(**wire));
    ASSERT_TRUE(opened.hasValue()) << c.length;
    EXPECT_TRUE(sameBytes(**opened, *payload));
    ++object;
  }
}

TEST(SecureObjectsCipher, ChainedAndSharedBuffers) {
  auto cipher =
      TrackCipher::create(kAes128GcmSha256, 1, bytesOf(kBaseKey), kDraftTrack);
  ASSERT_TRUE(cipher.hasValue());
  auto payload = folly::IOBuf::copyBuffer("first-");
  payload->appendToChain(folly::IOBuf::copyBuffer("second-"));
  payload->appendToChain(folly::IOBuf::copyBuffer("third"));
  auto wire = cipher->seal(3, 4, 5, {}, *payload);
  ASSERT_TRUE(wire.hasValue());
  const auto wireHex = hex(**wire);

  // Relays and caches hand out clones of one buffer; opening must not modify
  // it.
  for (int i = 0; i < 2; ++i) {
    auto opened = cipher->open(3, 4, 5, {}, (*wire)->clone());
    ASSERT_TRUE(opened.hasValue());
    EXPECT_EQ((*opened)->moveToFbString().toStdString(), "first-second-third");
  }
  EXPECT_EQ(hex(**wire), wireHex);

  // A wire payload split across buffers, including inside the tag.
  auto coalesced = (*wire)->cloneCoalescedAsValue();
  auto split = folly::IOBuf::copyBuffer(coalesced.data(), 5);
  split->appendToChain(
      folly::IOBuf::copyBuffer(
          coalesced.data() + 5, coalesced.length() - 5 - 3));
  split->appendToChain(
      folly::IOBuf::copyBuffer(coalesced.data() + coalesced.length() - 3, 3));
  auto opened = cipher->open(3, 4, 5, {}, std::move(split));
  ASSERT_TRUE(opened.hasValue());
  EXPECT_EQ((*opened)->moveToFbString().toStdString(), "first-second-third");
}

TEST(SecureObjectsCipher, RejectsMalformedPlaintext) {
  auto cipher =
      TrackCipher::create(kAes128GcmSha256, 1, bytesOf(kBaseKey), kDraftTrack);
  ASSERT_TRUE(cipher.hasValue());
  auto nonce = cipher->nonce(1, 2);
  ASSERT_TRUE(nonce.hasValue());
  auto aad = makeAad(1, 2, 3, {});
  ASSERT_TRUE(aad.hasValue());
  auto openPlaintext =
      [&](folly::StringPiece plaintextHex) -> SecureObjectsError {
    auto wire = cipher->encryptRaw(
        *nonce, folly::StringPiece(*aad), fromHex(plaintextHex));
    EXPECT_TRUE(wire.hasValue());
    auto opened = cipher->open(1, 2, 3, {}, std::move(*wire));
    EXPECT_TRUE(opened.hasError());
    return opened.error();
  };
  EXPECT_EQ(openPlaintext("03aabbcc00"), SecureObjectsError::TrailingBytes);
  EXPECT_EQ(openPlaintext("0000"), SecureObjectsError::TrailingBytes);
  EXPECT_EQ(openPlaintext("04aabbcc"), SecureObjectsError::MalformedPlaintext);
  EXPECT_EQ(openPlaintext(""), SecureObjectsError::MalformedPlaintext);
  EXPECT_EQ(openPlaintext("80"), SecureObjectsError::MalformedPlaintext);

  auto opened = cipher->open(1, 2, 3, {}, folly::IOBuf::copyBuffer("short"));
  EXPECT_EQ(opened.error(), SecureObjectsError::AuthFailed);
  EXPECT_EQ(
      cipher->open(1, 2, 3, {}, nullptr).error(),
      SecureObjectsError::AuthFailed);
}

// --- Negative mutations, over the cases in vectors/inputs.json ---

struct CorpusCase {
  std::string name;
  const std::string* baseKey{};
  std::string role;
  std::string trackName;
  uint64_t group{};
  uint64_t object{};
  uint8_t priority{};
  std::vector<Extension> immutable;
  uint8_t firstByte{};
  size_t length{};
};

std::vector<CorpusCase> corpusCases() {
  const auto* key = &kBaseKey;
  return {
      {"mic-first", key, "c", "input/mic/audio", 0, 0, 128, {}, 1, 160},
      {"mic-loc",
       key,
       "c",
       "input/mic/audio",
       3,
       7,
       128,
       locProperties(48000),
       2,
       160},
      {"reply-audio",
       key,
       "s",
       "output/1/audio",
       0,
       9,
       64,
       locProperties(48000),
       3,
       120},
      {"events-record", key, "s", "server/events", 5, 0, 0, {}, 4, 1200},
      {"descriptor", key, "s", "descriptor", 0, 0, 0, {}, 5, 300},
      {"commands", key, "c", "client/commands", 2, 1, 32, {}, 6, 80},
      {"video-frame",
       key,
       "s",
       "session/video",
       11,
       0,
       96,
       {Extension(8, 90000)},
       7,
       16384},
      {"empty-payload", key, "s", "server/progress", 1, 1, 0, {}, 8, 0},
      {"len-127", key, "c", "client/progress", 0, 1, 0, {}, 9, 127},
      {"len-128", key, "c", "client/progress", 0, 2, 0, {}, 10, 128},
      {"max-ids",
       key,
       "c",
       "input/mic/audio",
       kMaxGroup,
       kMaxObjectId,
       255,
       {},
       11,
       32},
      {"other-key",
       &kOtherBaseKey,
       "c",
       "input/mic/audio",
       0,
       0,
       128,
       {},
       1,
       160},
  };
}

class SecureObjectsMutationTest : public ::testing::TestWithParam<size_t> {
 protected:
  void SetUp() override {
    c_ = std::move(corpusCases()[GetParam()]);
    track_ = callTrack(c_.role, c_.trackName);
    payload_ = patternPayload(c_.firstByte, c_.length);
    header_ = objectHeader(c_.group, c_.object, c_.priority, c_.immutable);
    auto sealer =
        Sealer::create(kAes128GcmSha256, 1, bytesOf(*c_.baseKey), track_);
    ASSERT_TRUE(sealer.hasValue());
    auto wire = sealer->seal(header_, *payload_);
    ASSERT_TRUE(wire.hasValue());
    wire_ = std::move(*wire);
  }

  folly::Expected<std::unique_ptr<folly::IOBuf>, SecureObjectsError> openWith(
      const ObjectHeader& header,
      std::unique_ptr<folly::IOBuf> wire,
      const FullTrackName& ftn,
      const std::string& key,
      uint64_t keyId = 1) {
    auto opener = Opener::create(kAes128GcmSha256, keyId, bytesOf(key), ftn);
    EXPECT_TRUE(opener.hasValue());
    return opener->open(header, std::move(wire));
  }

  void expectRejected(
      const ObjectHeader& header,
      std::unique_ptr<folly::IOBuf> wire,
      SecureObjectsError expected,
      const FullTrackName* ftn = nullptr,
      const std::string* key = nullptr,
      uint64_t keyId = 1) {
    auto opened = openWith(
        header,
        std::move(wire),
        ftn ? *ftn : track_,
        key ? *key : *c_.baseKey,
        keyId);
    ASSERT_TRUE(opened.hasError()) << c_.name;
    EXPECT_EQ(opened.error(), expected)
        << c_.name << ": " << toString(opened.error());
  }

  std::unique_ptr<folly::IOBuf> flippedWire(size_t index) {
    auto wire = copyOf(*wire_);
    wire->writableData()[index] ^= 0x01;
    return wire;
  }

  ObjectHeader withImmutable(const std::vector<Extension>& immutable) const {
    auto header = header_;
    header.extensions = Extensions({}, immutable);
    return header;
  }

  CorpusCase c_;
  FullTrackName track_;
  std::unique_ptr<folly::IOBuf> payload_;
  ObjectHeader header_;
  std::unique_ptr<folly::IOBuf> wire_;
};

TEST_P(SecureObjectsMutationTest, OpensUnmodified) {
  auto opened = openWith(header_, copyOf(*wire_), track_, *c_.baseKey);
  ASSERT_TRUE(opened.hasValue()) << toString(opened.error());
  EXPECT_TRUE(sameBytes(**opened, *payload_));
}

TEST_P(SecureObjectsMutationTest, FlipCiphertextByte0) {
  expectRejected(header_, flippedWire(0), SecureObjectsError::AuthFailed);
}

TEST_P(SecureObjectsMutationTest, FlipLastTagByte) {
  expectRejected(
      header_,
      flippedWire(wire_->computeChainDataLength() - 1),
      SecureObjectsError::AuthFailed);
}

TEST_P(SecureObjectsMutationTest, GroupPlus1) {
  auto header = header_;
  ++header.group;
  expectRejected(header, copyOf(*wire_), SecureObjectsError::AuthFailed);
}

TEST_P(SecureObjectsMutationTest, ObjectPlus1) {
  auto header = header_;
  ++header.id;
  expectRejected(
      header,
      copyOf(*wire_),
      header.id > kMaxObjectId ? SecureObjectsError::ObjectIdTooLarge
                               : SecureObjectsError::AuthFailed);
}

TEST_P(SecureObjectsMutationTest, PriorityPlus1) {
  auto header = header_;
  header.priority = static_cast<uint8_t>(*header.priority + 1);
  expectRejected(header, copyOf(*wire_), SecureObjectsError::AuthFailed);
}

TEST_P(SecureObjectsMutationTest, DropImmutablePropertyOrAddOne) {
  auto immutable = header_.extensions.getImmutableExtensions();
  auto it = std::find_if(immutable.begin(), immutable.end(), [](auto& ext) {
    return ext.type != kKeyIdPropertyType;
  });
  if (it != immutable.end()) {
    immutable.erase(it);
  } else {
    immutable.emplace_back(8, 48000);
  }
  expectRejected(
      withImmutable(immutable), copyOf(*wire_), SecureObjectsError::AuthFailed);
}

TEST_P(SecureObjectsMutationTest, KeyId2) {
  auto immutable = header_.extensions.getImmutableExtensions();
  for (auto& ext : immutable) {
    if (ext.type == kKeyIdPropertyType) {
      ext.intValue = 2;
    }
  }
  auto header = withImmutable(immutable);
  expectRejected(header, copyOf(*wire_), SecureObjectsError::UnknownKeyId);
  // Even with a key for Key ID 2 from the same base key.
  expectRejected(
      header,
      copyOf(*wire_),
      SecureObjectsError::AuthFailed,
      nullptr,
      nullptr,
      2);
}

TEST_P(SecureObjectsMutationTest, WrongBaseKey) {
  const auto& wrongKey = c_.baseKey == &kBaseKey ? kOtherBaseKey : kBaseKey;
  expectRejected(
      header_,
      copyOf(*wire_),
      SecureObjectsError::AuthFailed,
      nullptr,
      &wrongKey);
}

TEST_P(SecureObjectsMutationTest, WrongTrackName) {
  auto wrongTrack = callTrack(c_.role, c_.trackName + "x");
  expectRejected(
      header_, copyOf(*wire_), SecureObjectsError::AuthFailed, &wrongTrack);
}

TEST_P(SecureObjectsMutationTest, WrongNamespaceRole) {
  auto wrongTrack = callTrack(c_.role == "c" ? "s" : "c", c_.trackName);
  expectRejected(
      header_, copyOf(*wire_), SecureObjectsError::AuthFailed, &wrongTrack);
}

TEST_P(SecureObjectsMutationTest, TrailingByteAfterPayloadInPlaintext) {
  auto cipher =
      TrackCipher::create(kAes128GcmSha256, 1, bytesOf(*c_.baseKey), track_);
  ASSERT_TRUE(cipher.hasValue());
  auto immutable =
      canonicalImmutable(header_.extensions.getImmutableExtensions());
  ASSERT_TRUE(immutable.hasValue());
  auto aad =
      makeAad(c_.group, c_.object, c_.priority, folly::StringPiece(*immutable));
  ASSERT_TRUE(aad.hasValue());
  auto nonce = cipher->nonce(c_.group, c_.object);
  ASSERT_TRUE(nonce.hasValue());

  folly::IOBufQueue plaintext{folly::IOBufQueue::cacheChainLength()};
  folly::io::QueueAppender appender(&plaintext, c_.length + 16);
  ASSERT_TRUE(encodeMoQVarint(c_.length, appender).hasValue());
  plaintext.append(payload_->clone());
  plaintext.append(folly::IOBuf::copyBuffer("\0", 1));
  auto wire =
      cipher->encryptRaw(*nonce, folly::StringPiece(*aad), plaintext.move());
  ASSERT_TRUE(wire.hasValue());
  expectRejected(header_, std::move(*wire), SecureObjectsError::TrailingBytes);
}

TEST_P(SecureObjectsMutationTest, ObjectId2Pow32) {
  auto header = header_;
  header.id = kMaxObjectId + 1;
  expectRejected(header, copyOf(*wire_), SecureObjectsError::ObjectIdTooLarge);
}

TEST_P(SecureObjectsMutationTest, PlaintextObjectWithoutKeyId) {
  expectRejected(
      objectHeader(c_.group, c_.object, c_.priority, c_.immutable),
      payload_->clone(),
      SecureObjectsError::MissingKeyId);
}

INSTANTIATE_TEST_SUITE_P(
    Cases,
    SecureObjectsMutationTest,
    ::testing::Range<size_t>(0, 12),
    [](const ::testing::TestParamInfo<size_t>& info) {
      auto name = corpusCases()[info.param].name;
      std::replace(name.begin(), name.end(), '-', '_');
      return name;
    });

// --- Sealer ---

TEST(SecureObjectsSealer, StrictlyIncreasing) {
  auto ftn = callTrack("c", "input/mic/audio");
  auto sealer = makeSealer(ftn);
  auto payload = folly::IOBuf::copyBuffer("frame");
  auto sealAt = [&](uint64_t group, uint64_t object) {
    auto header = objectHeader(group, object);
    return sealer.seal(header, *payload);
  };
  for (auto [group, object] : std::vector<std::pair<uint64_t, uint64_t>>{
           {0, 0}, {0, 1}, {0, 5}, {1, 0}, {7, 3}}) {
    EXPECT_TRUE(sealAt(group, object).hasValue()) << group << "," << object;
  }
  EXPECT_EQ(sealAt(7, 3).error(), SecureObjectsError::NotIncreasing);
  EXPECT_EQ(sealAt(7, 2).error(), SecureObjectsError::NotIncreasing);
  EXPECT_EQ(sealAt(6, 100).error(), SecureObjectsError::NotIncreasing);
  EXPECT_EQ(sealAt(0, 0).error(), SecureObjectsError::NotIncreasing);
  EXPECT_EQ(
      sealAt(8, kMaxObjectId + 1).error(),
      SecureObjectsError::ObjectIdTooLarge);
  EXPECT_EQ(sealer.sealedCount(), 5);
  EXPECT_TRUE(sealAt(7, 4).hasValue());
  EXPECT_TRUE(sealAt(8, kMaxObjectId).hasValue());
  EXPECT_TRUE(sealAt(kMaxGroup, kMaxObjectId).hasValue());
  EXPECT_EQ(
      sealAt(kMaxGroup, kMaxObjectId).error(),
      SecureObjectsError::NotIncreasing);
  EXPECT_EQ(sealer.sealedCount(), 8);
}

TEST(SecureObjectsSealer, Cap) {
  static_assert(kMaxObjectsPerKey == 16777216);
  auto ftn = callTrack("s", "output/1/audio");
  EXPECT_EQ(makeSealer(ftn).maxObjects(), kMaxObjectsPerKey);
  EXPECT_EQ(
      makeSealer(ftn, std::numeric_limits<uint64_t>::max()).maxObjects(),
      kMaxObjectsPerKey);

  auto sealer = makeSealer(ftn, 3);
  auto payload = folly::IOBuf::copyBuffer("frame");
  for (uint64_t object = 0; object < 3; ++object) {
    auto header = objectHeader(0, object);
    EXPECT_TRUE(sealer.seal(header, *payload).hasValue());
  }
  auto header = objectHeader(0, 3);
  EXPECT_EQ(
      sealer.seal(header, *payload).error(), SecureObjectsError::CapReached);
  header = objectHeader(1, 0);
  EXPECT_EQ(
      sealer.seal(header, *payload).error(), SecureObjectsError::CapReached);
  EXPECT_EQ(sealer.sealedCount(), 3);
}

TEST(SecureObjectsSealer, MovesMutablePropertiesIntoImmutable) {
  auto ftn = callTrack("s", "output/1/audio");
  auto sealer = makeSealer(ftn);
  std::vector<Extension> mutableExts;
  mutableExts.emplace_back(16, 123456789);
  mutableExts.emplace_back(8, 48000);
  std::vector<Extension> immutableExts;
  immutableExts.emplace_back(17, folly::IOBuf::copyBuffer("opus"));
  ObjectHeader header(
      2,
      0,
      5,
      64,
      ObjectStatus::NORMAL,
      Extensions(mutableExts, immutableExts));
  auto payload = folly::IOBuf::copyBuffer("opus frame");
  auto wire = sealer.seal(header, *payload);
  ASSERT_TRUE(wire.hasValue());

  EXPECT_TRUE(header.extensions.getMutableExtensions().empty());
  std::vector<Extension> expected;
  expected.emplace_back(8, 48000);
  expected.emplace_back(16, 123456789);
  expected.emplace_back(17, folly::IOBuf::copyBuffer("opus"));
  expected.emplace_back(kKeyIdPropertyType, 1);
  EXPECT_EQ(header.extensions.getImmutableExtensions(), expected);
  EXPECT_EQ(header.length, (*wire)->computeChainDataLength());
  // A relay must not read the Key ID as a delivery timeout.
  EXPECT_FALSE(
      header.extensions.getIntExtension(kDeliveryTimeoutExtensionType));

  auto opener = makeOpener(ftn);
  auto opened = opener.open(header, copyOf(**wire));
  ASSERT_TRUE(opened.hasValue());
  EXPECT_TRUE(sameBytes(**opened, *payload));
}

TEST(SecureObjectsSealer, RejectsWithoutConsumingNonce) {
  auto ftn = callTrack("c", "client/commands");
  auto sealer = makeSealer(ftn);
  auto payload = folly::IOBuf::copyBuffer("cmd");

  std::vector<Extension> withKeyId;
  withKeyId.emplace_back(kKeyIdPropertyType, 1);
  auto header = objectHeader(0, 0, 32, withKeyId);
  EXPECT_EQ(
      sealer.seal(header, *payload).error(),
      SecureObjectsError::DuplicateProperty);
  EXPECT_EQ(header.extensions.getImmutableExtensions(), withKeyId);

  std::vector<Extension> both;
  both.emplace_back(8, 1);
  header =
      ObjectHeader(0, 0, 0, 32, ObjectStatus::NORMAL, Extensions(both, both));
  EXPECT_EQ(
      sealer.seal(header, *payload).error(),
      SecureObjectsError::DuplicateProperty);

  for (auto gapType :
       {kPriorGroupIdGapExtensionType, kPriorObjectIdGapExtensionType}) {
    std::vector<Extension> gap;
    gap.emplace_back(gapType, 1);
    header =
        ObjectHeader(0, 0, 0, 32, ObjectStatus::NORMAL, Extensions(gap, {}));
    EXPECT_EQ(
        sealer.seal(header, *payload).error(),
        SecureObjectsError::InvalidProperty);
    header = objectHeader(0, 0, 32, gap);
    EXPECT_EQ(
        sealer.seal(header, *payload).error(),
        SecureObjectsError::InvalidProperty);
  }

  header = objectHeader(0, 0);
  header.priority = std::nullopt;
  EXPECT_EQ(
      sealer.seal(header, *payload).error(),
      SecureObjectsError::MissingPriority);

  header = objectHeader(0, 0);
  header.status = ObjectStatus::END_OF_GROUP;
  EXPECT_EQ(
      sealer.seal(header, *payload).error(),
      SecureObjectsError::NotNormalObject);

  EXPECT_EQ(sealer.sealedCount(), 0);
  header = objectHeader(0, 0);
  EXPECT_TRUE(sealer.seal(header, *payload).hasValue());
}

TEST(SecureObjectsSealer, ImmutableContainerCapIsTotal) {
  auto ftn = callTrack("s", "output/1/video");
  auto sealer = makeSealer(ftn);
  auto payload = folly::IOBuf::copyBuffer("frame");
  // With the Key ID, the canonical container is 8 + 600 + immutableLength
  // bytes; every value stays under the per-value cap.
  auto headerWith = [](uint64_t object, size_t immutableLength) {
    std::vector<Extension> mutableExts;
    mutableExts.emplace_back(
        17, folly::IOBuf::copyBuffer(std::string(600, 'm')));
    std::vector<Extension> immutableExts;
    immutableExts.emplace_back(
        19, folly::IOBuf::copyBuffer(std::string(immutableLength, 'i')));
    return ObjectHeader(
        0,
        0,
        object,
        128,
        ObjectStatus::NORMAL,
        Extensions(mutableExts, immutableExts));
  };

  auto header = headerWith(0, 417);
  auto before = header.extensions;
  EXPECT_EQ(
      sealer.seal(header, *payload).error(),
      SecureObjectsError::InvalidProperty);
  EXPECT_EQ(
      header.extensions.getMutableExtensions(), before.getMutableExtensions());
  EXPECT_EQ(
      header.extensions.getImmutableExtensions(),
      before.getImmutableExtensions());
  EXPECT_EQ(sealer.sealedCount(), 0);

  header = headerWith(0, 416);
  auto wire = sealer.seal(header, *payload);
  ASSERT_TRUE(wire.hasValue());
  EXPECT_EQ(
      canonicalImmutable(header.extensions.getImmutableExtensions())->size(),
      kMaxImmutableLength);
  auto opener = makeOpener(ftn);
  EXPECT_TRUE(opener.open(header, copyOf(**wire)).hasValue());
}

// --- Opener ---

struct SealedObject {
  ObjectHeader header;
  std::unique_ptr<folly::IOBuf> wire;
};

std::vector<SealedObject> sealAll(
    const FullTrackName& ftn,
    const std::vector<std::pair<uint64_t, uint64_t>>& locations) {
  auto sealer = makeSealer(ftn);
  std::vector<SealedObject> sealed;
  for (auto [group, object] : locations) {
    auto header = objectHeader(group, object);
    auto wire = sealer.seal(header, *folly::IOBuf::copyBuffer("obj"));
    EXPECT_TRUE(wire.hasValue());
    sealed.push_back({std::move(header), std::move(*wire)});
  }
  return sealed;
}

folly::Expected<std::unique_ptr<folly::IOBuf>, SecureObjectsError> openSealed(
    Opener& opener,
    const SealedObject& obj) {
  return opener.open(obj.header, obj.wire->clone());
}

TEST(SecureObjectsOpener, RejectsDuplicatesAndOlderObjects) {
  auto ftn = callTrack("c", "input/mic/audio");
  auto sealed = sealAll(ftn, {{0, 0}, {0, 1}, {0, 2}, {1, 0}});
  auto opener = makeOpener(ftn);
  EXPECT_TRUE(openSealed(opener, sealed[0]).hasValue());
  EXPECT_EQ(
      openSealed(opener, sealed[0]).error(), SecureObjectsError::Duplicate);
  EXPECT_TRUE(openSealed(opener, sealed[2]).hasValue());
  EXPECT_EQ(
      openSealed(opener, sealed[1]).error(), SecureObjectsError::Duplicate);
  EXPECT_TRUE(openSealed(opener, sealed[3]).hasValue());
  EXPECT_EQ(
      openSealed(opener, sealed[3]).error(), SecureObjectsError::Duplicate);
}

TEST(SecureObjectsOpener, SixtyFourGroupWindow) {
  auto ftn = callTrack("s", "server/events");
  std::vector<std::pair<uint64_t, uint64_t>> locations;
  for (uint64_t group = 0; group <= 70; ++group) {
    locations.emplace_back(group, 0);
  }
  auto sealed = sealAll(ftn, locations);
  auto opener = makeOpener(ftn);
  EXPECT_TRUE(openSealed(opener, sealed[0]).hasValue());
  EXPECT_TRUE(openSealed(opener, sealed[70]).hasValue());
  EXPECT_EQ(
      openSealed(opener, sealed[6]).error(), SecureObjectsError::OutsideWindow);
  EXPECT_EQ(
      openSealed(opener, sealed[0]).error(), SecureObjectsError::OutsideWindow);
  EXPECT_TRUE(openSealed(opener, sealed[7]).hasValue());
  EXPECT_EQ(
      openSealed(opener, sealed[7]).error(), SecureObjectsError::Duplicate);
  EXPECT_TRUE(openSealed(opener, sealed[69]).hasValue());
}

TEST(SecureObjectsOpener, AuthFailureDoesNotUpdateWindow) {
  auto ftn = callTrack("c", "input/mic/audio");
  auto sealed = sealAll(ftn, {{0, 0}, {100, 0}});
  auto opener = makeOpener(ftn);

  auto forged = copyOf(*sealed[1].wire);
  forged->writableData()[0] ^= 0x80;
  EXPECT_EQ(
      opener.open(sealed[1].header, std::move(forged)).error(),
      SecureObjectsError::AuthFailed);
  // A forged high group must not push genuine older groups out.
  EXPECT_TRUE(openSealed(opener, sealed[0]).hasValue());
  EXPECT_TRUE(openSealed(opener, sealed[1]).hasValue());
}

TEST(SecureObjectsOpener, MaxIds) {
  auto ftn = callTrack("c", "input/mic/audio");
  auto sealed = sealAll(ftn, {{0, 0}, {kMaxGroup, kMaxObjectId}});
  auto opener = makeOpener(ftn);
  EXPECT_TRUE(openSealed(opener, sealed[1]).hasValue());
  EXPECT_EQ(
      openSealed(opener, sealed[1]).error(), SecureObjectsError::Duplicate);
  EXPECT_EQ(
      openSealed(opener, sealed[0]).error(), SecureObjectsError::OutsideWindow);
}

TEST(SecureObjectsOpener, KeyIdAndHeaderChecks) {
  auto ftn = callTrack("c", "input/mic/audio");
  auto sealed = sealAll(ftn, {{0, 0}});
  auto opener = makeOpener(ftn);
  const auto& keyId = sealed[0].header.extensions.getImmutableExtensions();

  auto header = sealed[0].header;
  header.extensions = Extensions(keyId, {});
  EXPECT_EQ(
      opener.open(header, sealed[0].wire->clone()).error(),
      SecureObjectsError::MissingKeyId);

  std::vector<Extension> twoKeyIds = keyId;
  twoKeyIds.emplace_back(kKeyIdPropertyType, 1);
  header.extensions = Extensions({}, twoKeyIds);
  EXPECT_EQ(
      opener.open(header, sealed[0].wire->clone()).error(),
      SecureObjectsError::DuplicateProperty);

  header = sealed[0].header;
  header.priority = std::nullopt;
  EXPECT_EQ(
      opener.open(header, sealed[0].wire->clone()).error(),
      SecureObjectsError::MissingPriority);

  header = sealed[0].header;
  header.status = ObjectStatus::END_OF_TRACK;
  EXPECT_EQ(
      opener.open(header, sealed[0].wire->clone()).error(),
      SecureObjectsError::NotNormalObject);

  // Relays may add mutable properties; they are not authenticated.
  header = sealed[0].header;
  header.extensions.insertMutableExtension(Extension(4, 9));
  EXPECT_TRUE(opener.open(header, sealed[0].wire->clone()).hasValue());
}

// --- Interop with the moq-web codec ---

// so-corpus-ts.json is moq-web's scripts/so-corpus.ts output for
// vectors/inputs.json, the same cases as corpusCases().
folly::dynamic loadTsCorpus() {
  const auto path = folly::test::find_resource(
      "ti/experimental/moxygen/secure/test/resources/so-corpus-ts.json");
  std::string text;
  EXPECT_TRUE(folly::readFile(path.string().c_str(), text));
  return folly::parseJson(text);
}

TEST(SecureObjectsInterop, OpensTsCorpus) {
  const auto corpus = loadTsCorpus();
  ASSERT_EQ(corpus["suite"].asInt(), kAes128GcmSha256);
  const auto cases = corpusCases();
  ASSERT_EQ(corpus["cases"].size(), cases.size());
  for (size_t i = 0; i < cases.size(); ++i) {
    const auto& c = cases[i];
    const auto& ts = corpus["cases"][i];
    SCOPED_TRACE(c.name);
    ASSERT_EQ(ts["name"].asString(), c.name);

    // moq-web's container, as an RTG relay parses it.
    const auto inner = folly::unhexlify(ts["immutable_bytes_hex"].asString());
    auto header = parseWithMoxygen(*containerBlock(inner, true));
    header.group = c.group;
    header.id = c.object;
    header.priority = c.priority;
    auto opener = makeOpener(callTrack(c.role, c.trackName), *c.baseKey);
    auto opened =
        opener.open(header, fromHex(ts["wire_payload_hex"].asString()));
    ASSERT_TRUE(opened.hasValue()) << toString(opened.error());
    EXPECT_TRUE(sameBytes(**opened, *patternPayload(c.firstByte, c.length)));
    EXPECT_EQ(
        opener.open(header, fromHex(ts["wire_payload_hex"].asString())).error(),
        SecureObjectsError::Duplicate);
  }
}

TEST(SecureObjectsInterop, SealsTsCorpusBytes) {
  const auto corpus = loadTsCorpus();
  const auto cases = corpusCases();
  ASSERT_EQ(corpus["cases"].size(), cases.size());
  for (size_t i = 0; i < cases.size(); ++i) {
    const auto& c = cases[i];
    const auto& ts = corpus["cases"][i];
    SCOPED_TRACE(c.name);
    const auto ftn = callTrack(c.role, c.trackName);
    const auto serialized = serializeFullTrackName(ftn);
    auto material = deriveKeySalt(
        kAes128GcmSha256,
        1,
        bytesOf(*c.baseKey),
        folly::StringPiece(serialized));
    ASSERT_TRUE(material.hasValue());
    EXPECT_EQ(hex(folly::range(material->key)), ts["key_hex"].asString());
    EXPECT_EQ(hex(folly::range(material->salt)), ts["salt_hex"].asString());
    auto nonce = makeNonce(material->salt, c.group, c.object);
    ASSERT_TRUE(nonce.hasValue());
    EXPECT_EQ(hex(folly::range(*nonce)), ts["nonce_hex"].asString());

    auto sealer = Sealer::create(kAes128GcmSha256, 1, bytesOf(*c.baseKey), ftn);
    ASSERT_TRUE(sealer.hasValue());
    auto header = objectHeader(c.group, c.object, c.priority, c.immutable);
    auto wire = sealer->seal(header, *patternPayload(c.firstByte, c.length));
    ASSERT_TRUE(wire.hasValue());
    EXPECT_EQ(hex(**wire), ts["wire_payload_hex"].asString());
    auto immutable =
        canonicalImmutable(header.extensions.getImmutableExtensions());
    ASSERT_TRUE(immutable.hasValue());
    EXPECT_EQ(folly::hexlify(*immutable), ts["immutable_bytes_hex"].asString());
    auto aad =
        makeAad(c.group, c.object, c.priority, folly::StringPiece(*immutable));
    ASSERT_TRUE(aad.hasValue());
    EXPECT_EQ(folly::hexlify(*aad), ts["aad_hex"].asString());
  }
}

} // namespace
