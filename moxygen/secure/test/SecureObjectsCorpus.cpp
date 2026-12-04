/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

// Seals every case of the shared Secure Objects inputs (vectors/inputs.json),
// opens it back, and writes the C++ interop corpus.

#include "moxygen/secure/SecureObjects.h"

#include <folly/Conv.h>
#include <folly/FileUtil.h>
#include <folly/String.h>
#include <folly/init/Init.h>
#include <folly/json/dynamic.h>
#include <folly/json/json.h>

#include <iostream>

using namespace moxygen;
using namespace moxygen::secure;

namespace {

uint64_t toUint64(const folly::dynamic& value) {
  return value.isString() ? folly::to<uint64_t>(value.asString())
                          : folly::to<uint64_t>(value.asInt());
}

std::string hex(const folly::IOBuf& buf) {
  auto coalesced = buf.cloneCoalescedAsValue();
  return folly::hexlify(folly::ByteRange(coalesced.data(), coalesced.length()));
}

folly::Expected<folly::dynamic, SecureObjectsError> runCase(
    uint16_t suite,
    const folly::dynamic& c) {
  const auto baseKey = folly::unhexlify(c["base_key_hex"].asString());
  const folly::ByteRange baseKeyBytes = folly::StringPiece(baseKey);
  const uint64_t keyId = toUint64(c["key_id"]);
  std::vector<std::string> ns;
  for (const auto& field : c["namespace"]) {
    ns.push_back(field.asString());
  }
  const FullTrackName track{
      TrackNamespace(std::move(ns)), c["track_name"].asString()};
  const uint64_t group = toUint64(c["group"]);
  const uint64_t object = toUint64(c["object"]);
  const auto priority = folly::to<uint8_t>(c["priority"].asInt());
  std::vector<Extension> immutable;
  for (const auto& prop : c["immutable_properties"]) {
    const uint64_t type = toUint64(prop["type"]);
    if (prop.count("bytes_hex")) {
      immutable.emplace_back(
          type,
          folly::IOBuf::copyBuffer(
              folly::unhexlify(prop["bytes_hex"].asString())));
    } else {
      immutable.emplace_back(type, toUint64(prop["varint"]));
    }
  }
  const auto payload =
      folly::IOBuf::copyBuffer(folly::unhexlify(c["plaintext_hex"].asString()));

  const auto ftn = serializeFullTrackName(track);
  auto material =
      deriveKeySalt(suite, keyId, baseKeyBytes, folly::StringPiece(ftn));
  if (!material) {
    return folly::makeUnexpected(material.error());
  }
  auto sealer = Sealer::create(suite, keyId, baseKeyBytes, track);
  if (!sealer) {
    return folly::makeUnexpected(sealer.error());
  }
  ObjectHeader header(
      group,
      0,
      object,
      priority,
      ObjectStatus::NORMAL,
      Extensions({}, immutable));
  auto wire = sealer->seal(header, *payload);
  if (!wire) {
    return folly::makeUnexpected(wire.error());
  }
  auto immutableBytes =
      canonicalImmutable(header.extensions.getImmutableExtensions());
  if (!immutableBytes) {
    return folly::makeUnexpected(immutableBytes.error());
  }
  auto aad =
      makeAad(group, object, priority, folly::StringPiece(*immutableBytes));
  if (!aad) {
    return folly::makeUnexpected(aad.error());
  }
  auto nonce = makeNonce(material->salt, group, object);
  if (!nonce) {
    return folly::makeUnexpected(nonce.error());
  }

  auto opener = Opener::create(suite, keyId, baseKeyBytes, track);
  if (!opener) {
    return folly::makeUnexpected(opener.error());
  }
  auto opened = opener->open(header, (*wire)->clone());
  const bool openOk =
      opened.hasValue() && folly::IOBufEqualTo()(**opened, *payload);
  if (!opened) {
    std::cerr << c["name"].asString()
              << ": open failed: " << toString(opened.error()) << "\n";
  }

  return folly::dynamic::object("name", c["name"])(
      "immutable_bytes_hex", folly::hexlify(*immutableBytes))(
      "aad_hex", folly::hexlify(*aad))(
      "nonce_hex", folly::hexlify(folly::range(*nonce)))(
      "key_hex", folly::hexlify(folly::range(material->key)))(
      "salt_hex", folly::hexlify(folly::range(material->salt)))(
      "wire_payload_hex", hex(**wire))("open_ok", openOk);
}

} // namespace

int main(int argc, char** argv) {
  const folly::Init init(&argc, &argv);
  if (argc != 3) {
    std::cerr << "usage: " << argv[0] << " <inputs.json> <output.json>\n";
    return 2;
  }
  std::string text;
  if (!folly::readFile(argv[1], text)) {
    std::cerr << "cannot read " << argv[1] << "\n";
    return 1;
  }
  const auto input = folly::parseJson(text);
  const auto suite = folly::to<uint16_t>(input["suite"].asInt());

  folly::dynamic cases = folly::dynamic::array;
  bool allOpened = true;
  for (const auto& c : input["cases"]) {
    auto result = runCase(suite, c);
    if (!result) {
      std::cerr << c["name"].asString() << ": " << toString(result.error())
                << "\n";
      return 1;
    }
    allOpened = allOpened && (*result)["open_ok"].asBool();
    cases.push_back(std::move(*result));
  }

  const folly::dynamic corpus =
      folly::dynamic::object("version", 1)("suite", suite)(
          "source", "moxygen/secure/test:so_corpus")("cases", std::move(cases));
  folly::json::serialization_opts opts;
  opts.pretty_formatting = true;
  opts.sort_keys = true;
  if (!folly::writeFile(folly::json::serialize(corpus, opts) + "\n", argv[2])) {
    std::cerr << "cannot write " << argv[2] << "\n";
    return 1;
  }
  std::cerr << "wrote " << corpus["cases"].size() << " cases to " << argv[2]
            << "\n";
  return allOpened ? 0 : 1;
}
