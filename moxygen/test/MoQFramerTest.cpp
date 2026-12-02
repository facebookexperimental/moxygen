/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "moxygen/MoQFramer.h"
#include "moxygen/MoQVarint.h"

#include <folly/portability/GMock.h>
#include <folly/portability/GTest.h>
#include "moxygen/MoQTrackProperties.h"
#include "moxygen/test/TestUtils.h"

using namespace moxygen;

namespace {

// Helper to write a QUIC varint to an IOBufQueue succinctly
inline void writeVarintTo(folly::IOBufQueue& q, uint64_t v) {
  folly::io::QueueAppender appender(&q, kMaxFrameHeaderSize);
  auto appenderOp = [appender = std::move(appender)](auto val) mutable {
    appender.writeBE(folly::tag<decltype(val)>, val);
  };
  (void)quic::encodeQuicInteger(v, appenderOp);
}

inline void writeMoQVarintTo(folly::IOBufQueue& q, uint64_t v) {
  folly::io::QueueAppender appender(&q, kMaxFrameHeaderSize);
  (void)encodeMoQVarint(v, appender);
}

uint64_t readVarintFrom(folly::io::Cursor& cursor) {
  auto value = quic::follyutils::decodeQuicInteger(cursor);
  EXPECT_TRUE(value.has_value());
  return value.has_value() ? value->first : 0;
}

void writeFetchObjectWithSerializationFlags(
    folly::IOBufQueue& q,
    uint64_t flags,
    std::optional<uint64_t> groupField,
    std::optional<uint64_t> subgroupField,
    std::optional<uint64_t> objectField,
    std::optional<uint8_t> priority,
    uint64_t payloadLength = 1) {
  writeMoQVarintTo(q, flags);
  if (groupField.has_value()) {
    writeMoQVarintTo(q, *groupField);
  }
  if (subgroupField.has_value()) {
    writeMoQVarintTo(q, *subgroupField);
  }
  if (objectField.has_value()) {
    writeMoQVarintTo(q, *objectField);
  }
  if (priority.has_value()) {
    q.append(&*priority, 1);
  }
  writeMoQVarintTo(q, payloadLength);
}

size_t writeSetupParams(
    folly::IOBufQueue& buf,
    std::vector<Parameter> params,
    const MoQFrameWriter& writer,
    uint64_t version,
    bool& error) {
  const auto majorVersion = getDraftMajorVersion(version);
  std::sort(params.begin(), params.end(), [](const auto& a, const auto& b) {
    return a.key < b.key;
  });
  size_t size = 0;
  // Drafts < 17 carry an explicit Number-of-Options field.
  if (majorVersion < 17) {
    writer.writeVarint(buf, params.size(), size, error);
  }
  uint64_t previousKey = 0;
  for (const auto& param : params) {
    // Each key is delta-encoded against the previous one.
    auto keyToWrite = param.key - previousKey;
    previousKey = param.key;
    writer.writeVarint(buf, keyToWrite, size, error);
    if ((param.key & 0x01) == 0) {
      writer.writeVarint(buf, param.asUint64, size, error);
    } else {
      writer.writeVarint(buf, param.asString.size(), size, error);
      buf.append(param.asString.data(), param.asString.size());
      size += param.asString.size();
    }
  }
  return size;
}

class TestUnderflow : public std::exception {};

// The parameter is the MoQ version
class MoQFramerTest : public ::testing::TestWithParam<uint64_t> {
 public:
  void SetUp() override {
    parser_.initializeVersion(GetParam());
    writer_.initializeVersion(GetParam());
    parser_.setTokenCache(&tokenCache_);
  }

  StreamType parseStreamType(folly::io::Cursor& cursor) {
    auto frameType = parser_.decodeVarint(cursor);
    if (!frameType) {
      throw TestUnderflow();
    }
    return StreamType(frameType->first);
  }

  DatagramType parseDatagramType(folly::io::Cursor& cursor) {
    auto frameType = parser_.decodeVarint(cursor);
    if (!frameType) {
      throw TestUnderflow();
    }
    return DatagramType(frameType->first);
  }

  void skip(folly::io::Cursor& cursor, size_t i) {
    if (!cursor.canAdvance(i)) {
      throw TestUnderflow();
    }
    cursor.skip(i);
  }

  // Consume a varint-encoded frame type using the version-aware parser so
  // tests work across QUIC-varint (drafts <17) and MoQ-varint (drafts >=17).
  FrameType skipFrameType(folly::io::Cursor& cursor) {
    auto frameType = parser_.decodeVarint(cursor);
    if (!frameType) {
      throw TestUnderflow();
    }
    return FrameType(frameType->first);
  }

  template <class T>
  void testUnderflowResult(folly::Expected<T, ErrorCode> result) {
    EXPECT_TRUE(result || result.error() == ErrorCode::PARSE_UNDERFLOW);
    if (!result) {
      throw TestUnderflow();
    }
  }

  size_t frameLength(folly::io::Cursor& cursor, bool checkAdvance = true) {
    if (!cursor.canAdvance(2)) {
      throw TestUnderflow();
    }
    size_t res = cursor.readBE<uint16_t>();
    if (checkAdvance && !cursor.canAdvance(res)) {
      throw TestUnderflow();
    }
    return res;
  }

  void parseAll(folly::io::Cursor& cursor, bool eom) {
    skipFrameType(cursor);
    auto r1 = parser_.parseClientSetup(cursor, frameLength(cursor));
    testUnderflowResult(r1);

    skipFrameType(cursor);
    auto r2 = parser_.parseServerSetup(cursor, frameLength(cursor));
    testUnderflowResult(r2);

    skipFrameType(cursor);
    auto r3 = parser_.parseSubscribeRequest(cursor, frameLength(cursor));
    testUnderflowResult(r3);

    skipFrameType(cursor);
    auto r3a = parser_.parseRequestUpdate(cursor, frameLength(cursor));
    testUnderflowResult(r3a);

    skipFrameType(cursor);
    auto r4 = parser_.parseSubscribeOk(cursor, frameLength(cursor));
    testUnderflowResult(r4);

    skipFrameType(cursor);
    auto r4a = parser_.parseMaxRequestID(cursor, frameLength(cursor));
    testUnderflowResult(r4a);

    skipFrameType(cursor);
    auto r4b = parser_.parseRequestsBlocked(cursor, frameLength(cursor));
    testUnderflowResult(r4b);

    skipFrameType(cursor);
    auto r5 = parser_.parseRequestError(
        cursor, frameLength(cursor), FrameType::SUBSCRIBE_ERROR);
    testUnderflowResult(r5);

    skipFrameType(cursor);
    auto r6 = parser_.parseUnsubscribe(cursor, frameLength(cursor));
    testUnderflowResult(r6);

    skipFrameType(cursor);
    auto r7 = parser_.parsePublishDone(cursor, frameLength(cursor));
    testUnderflowResult(r7);

    skipFrameType(cursor);
    auto r8a = parser_.parsePublish(cursor, frameLength(cursor));
    testUnderflowResult(r8a);
    EXPECT_TRUE(getPublisherPriority(*r8a).has_value());

    auto publishOkFrameType = skipFrameType(cursor);
    if (getDraftMajorVersion(GetParam()) >= 18) {
      EXPECT_EQ(publishOkFrameType, FrameType::REQUEST_OK);
      auto r8b = parser_.parseRequestOk(
          cursor, frameLength(cursor), FrameType::REQUEST_OK);
      testUnderflowResult(r8b);
    } else {
      auto r8b = parser_.parsePublishOk(cursor, frameLength(cursor));
      testUnderflowResult(r8b);
    }

    skipFrameType(cursor);
    auto r8c = parser_.parseRequestError(
        cursor, frameLength(cursor), FrameType::PUBLISH_ERROR);
    testUnderflowResult(r8c);

    skipFrameType(cursor);
    auto r9 = parser_.parsePublishNamespace(cursor, frameLength(cursor));
    testUnderflowResult(r9);

    skipFrameType(cursor);
    auto r10 = parser_.parsePublishNamespaceOk(cursor, frameLength(cursor));
    testUnderflowResult(r10);

    skipFrameType(cursor);
    auto r11 = parser_.parseRequestError(
        cursor, frameLength(cursor), FrameType::PUBLISH_NAMESPACE_ERROR);
    testUnderflowResult(r11);

    skipFrameType(cursor);
    auto r12 = parser_.parsePublishNamespaceCancel(cursor, frameLength(cursor));
    testUnderflowResult(r12);

    skipFrameType(cursor);
    auto r13 = parser_.parsePublishNamespaceDone(cursor, frameLength(cursor));
    testUnderflowResult(r13);

    skipFrameType(cursor);
    auto r14a = parser_.parseTrackStatus(cursor, frameLength(cursor));
    testUnderflowResult(r14a);

    skipFrameType(cursor);
    auto r14b = parser_.parseRequestOk(
        cursor, frameLength(cursor), FrameType::REQUEST_OK);
    testUnderflowResult(r14b);

    skipFrameType(cursor);
    auto r14 = parser_.parseGoaway(cursor, frameLength(cursor));
    testUnderflowResult(r14);

    skipFrameType(cursor);
    auto r16 = parser_.parseFetch(cursor, frameLength(cursor));
    testUnderflowResult(r16);

    skipFrameType(cursor);
    auto r17 = parser_.parseFetchCancel(cursor, frameLength(cursor));
    testUnderflowResult(r17);

    skipFrameType(cursor);
    auto r18 = parser_.parseFetchOk(cursor, frameLength(cursor));
    testUnderflowResult(r18);

    skipFrameType(cursor);
    auto r19 = parser_.parseRequestError(
        cursor, frameLength(cursor), FrameType::FETCH_ERROR);
    testUnderflowResult(r19);

    auto streamType = parseStreamType(cursor);
    SubgroupOptions options = getSubgroupOptions(GetParam(), streamType);
    auto res =
        parser_.parseSubgroupHeader(cursor, cursor.totalLength(), options);
    testUnderflowResult(res);
    EXPECT_EQ(res->value.objectHeader.group, 2);

    auto r15 = parser_.parseSubgroupObjectHeader(
        cursor, cursor.totalLength(), res->value.objectHeader, options);
    testUnderflowResult(r15);
    EXPECT_EQ(r15->value.id, 4);
    skip(cursor, *r15->value.length);

    auto r15a = parser_.parseSubgroupObjectHeader(
        cursor, cursor.totalLength(), res->value.objectHeader, options);
    testUnderflowResult(r15a);
    EXPECT_EQ(r15a->value.id, 5);
    EXPECT_EQ(
        r15a->value.extensions, Extensions(test::getTestExtensions(), {}));
    skip(cursor, *r15a->value.length);

    auto r20 = parser_.parseSubgroupObjectHeader(
        cursor, cursor.totalLength(), res->value.objectHeader, options);
    testUnderflowResult(r20);
    EXPECT_EQ(r20->value.status, ObjectStatus::END_OF_GROUP);
    // END_OF_GROUP terminates the subgroup - no more objects to parse

    skipFrameType(cursor);
    auto r21 = parser_.parseFetchHeader(cursor, cursor.totalLength());
    testUnderflowResult(r21);
    EXPECT_EQ(r21->value, RequestID(1));

    ObjectHeader obj;
    // Fetch context uses placeholder TrackAlias(0)
    auto r22 =
        parser_.parseFetchObjectHeader(cursor, cursor.totalLength(), obj);
    testUnderflowResult(r22);
    ASSERT_TRUE(std::holds_alternative<ObjectHeader>(r22->value));
    auto& r22obj = std::get<ObjectHeader>(r22->value);
    EXPECT_EQ(r22obj.id, 4);
    skip(cursor, *r22obj.length);

    auto r22a =
        parser_.parseFetchObjectHeader(cursor, cursor.totalLength(), obj);
    testUnderflowResult(r22a);
    ASSERT_TRUE(std::holds_alternative<ObjectHeader>(r22a->value));
    auto& r22aobj = std::get<ObjectHeader>(r22a->value);
    EXPECT_EQ(r22aobj.id, 5);
    EXPECT_EQ(r22aobj.extensions, Extensions(test::getTestExtensions(), {}));
    skip(cursor, *r22aobj.length);

    const auto emptyStatus = ObjectStatus::NORMAL;
    auto r23 =
        parser_.parseFetchObjectHeader(cursor, cursor.totalLength(), obj);
    testUnderflowResult(r23);
    ASSERT_TRUE(std::holds_alternative<ObjectHeader>(r23->value));
    auto& r23obj = std::get<ObjectHeader>(r23->value);
    EXPECT_EQ(r23obj.status, emptyStatus);
    EXPECT_EQ(r23obj.length, 0);

    auto r23a =
        parser_.parseFetchObjectHeader(cursor, cursor.totalLength(), obj);
    testUnderflowResult(r23a);
    ASSERT_TRUE(std::holds_alternative<ObjectHeader>(r23a->value));
    auto& r23aobj = std::get<ObjectHeader>(r23a->value);
    EXPECT_EQ(r23aobj.extensions, Extensions({}, {}));
    EXPECT_EQ(r23aobj.status, emptyStatus);
    EXPECT_EQ(r23aobj.length, 0);
  }

 protected:
  MoQFrameParser parser_;
  MoQFrameWriter writer_;
  MoQTokenCache tokenCache_;

  ObjectHeader testUnderflowDatagramHelper(
      folly::IOBufQueue& writeBuf,
      bool isStatus,
      bool hasExtensions,
      uint64_t expectedPayloadLen);
};

} // namespace

TEST_P(MoQFramerTest, ResetStreamErrorCodesUseNegotiatedVersion) {
  struct TestCase {
    ResetStreamErrorCode errorCode;
    uint32_t legacyWireCode;
    uint32_t draft18WireCode;
  };
  const TestCase testCases[] = {
      {ResetStreamErrorCode::INTERNAL_ERROR, 0x0, 0x0},
      {ResetStreamErrorCode::CANCELLED, 0x3, 0x1},
      {ResetStreamErrorCode::DELIVERY_TIMEOUT, 0x1, 0x2},
      {ResetStreamErrorCode::SESSION_CLOSED, 0x2, 0x3},
      {ResetStreamErrorCode::UNKNOWN_OBJECT_STATUS, 0x4, 0x6},
      {ResetStreamErrorCode::TOO_FAR_BEHIND, 0x5, 0x5},
      {ResetStreamErrorCode::EXCESSIVE_LOAD, 0x9, 0x9},
      {ResetStreamErrorCode::MALFORMED_TRACK, 12, 0x12},
  };

  const bool isDraft18 = getDraftMajorVersion(GetParam()) >= 18;
  for (const auto& testCase : testCases) {
    const auto expectedWireCode =
        isDraft18 ? testCase.draft18WireCode : testCase.legacyWireCode;
    EXPECT_EQ(
        toWireResetStreamErrorCode(testCase.errorCode, GetParam()),
        expectedWireCode);
    EXPECT_EQ(
        fromWireResetStreamErrorCode(expectedWireCode, GetParam()),
        testCase.errorCode);
  }

  if (isDraft18) {
    EXPECT_EQ(
        toWireResetStreamErrorCode(
            ResetStreamErrorCode::GOING_AWAY, GetParam()),
        0x4);
    EXPECT_EQ(
        fromWireResetStreamErrorCode(0x4, GetParam()),
        ResetStreamErrorCode::GOING_AWAY);
    EXPECT_EQ(
        toWireResetStreamErrorCode(
            ResetStreamErrorCode::EXPIRED_AUTH_TOKEN, GetParam()),
        0x7);
    EXPECT_EQ(
        fromWireResetStreamErrorCode(0x7, GetParam()),
        ResetStreamErrorCode::EXPIRED_AUTH_TOKEN);
  }
}

TEST(MoQTypesTest, AppResetStreamErrorCode) {
  for (auto code :
       {ResetStreamErrorCode::INTERNAL_ERROR,
        ResetStreamErrorCode::CANCELLED,
        ResetStreamErrorCode::EXPIRED_AUTH_TOKEN,
        ResetStreamErrorCode::EXCESSIVE_LOAD,
        ResetStreamErrorCode::MALFORMED_TRACK}) {
    EXPECT_EQ(appResetStreamErrorCode(code), code);
  }
  for (auto code :
       {ResetStreamErrorCode::DELIVERY_TIMEOUT,
        ResetStreamErrorCode::SESSION_CLOSED,
        ResetStreamErrorCode::GOING_AWAY,
        ResetStreamErrorCode::TOO_FAR_BEHIND,
        ResetStreamErrorCode::UNKNOWN_OBJECT_STATUS}) {
    EXPECT_EQ(
        appResetStreamErrorCode(code), ResetStreamErrorCode::INTERNAL_ERROR);
  }
}

TEST_P(MoQFramerTest, WebTransportResetCodes) {
  EXPECT_EQ(
      fromWireResetStreamErrorCode(
          proxygen::WebTransport::kSessionGone, GetParam()),
      ResetStreamErrorCode::SESSION_CLOSED);
  EXPECT_EQ(
      fromWireResetStreamErrorCode(
          proxygen::WebTransport::kInternalError, GetParam()),
      ResetStreamErrorCode::INTERNAL_ERROR);
}

TEST_P(MoQFramerTest, PublishDoneStatusCodesUseNegotiatedVersion) {
  struct TestCase {
    PublishDoneStatusCode statusCode;
    uint32_t legacyWireCode;
    uint32_t draft18WireCode;
  };
  const TestCase testCases[] = {
      {PublishDoneStatusCode::EXPIRED, 0x5, 0x6},
      {PublishDoneStatusCode::TOO_FAR_BEHIND, 0x6, 0x5},
  };

  const bool isDraft18 = getDraftMajorVersion(GetParam()) >= 18;
  for (const auto& testCase : testCases) {
    folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
    ASSERT_TRUE(
        writer_
            .writePublishDone(
                writeBuf,
                PublishDone{
                    RequestID(7), testCase.statusCode, /*streamCount=*/0, ""})
            .hasValue());
    auto encoded = writeBuf.move();

    folly::io::Cursor wireCursor(encoded.get());
    EXPECT_EQ(skipFrameType(wireCursor), FrameType::PUBLISH_DONE);
    auto length = frameLength(wireCursor);
    if (!isDraft18) {
      auto requestID = parser_.decodeVarint(wireCursor, length);
      ASSERT_TRUE(requestID.has_value());
      length -= requestID->second;
    }
    auto wireStatusCode = parser_.decodeVarint(wireCursor, length);
    ASSERT_TRUE(wireStatusCode.has_value());
    EXPECT_EQ(
        wireStatusCode->first,
        isDraft18 ? testCase.draft18WireCode : testCase.legacyWireCode);

    folly::IOBufQueue parseBuf{folly::IOBufQueue::cacheChainLength()};
    ASSERT_TRUE(
        writer_
            .writePublishDone(
                parseBuf,
                PublishDone{
                    RequestID(7), testCase.statusCode, /*streamCount=*/0, ""})
            .hasValue());
    auto parseBuffer = parseBuf.move();
    folly::io::Cursor parseCursor(parseBuffer.get());
    EXPECT_EQ(skipFrameType(parseCursor), FrameType::PUBLISH_DONE);
    auto parsed =
        parser_.parsePublishDone(parseCursor, frameLength(parseCursor));
    ASSERT_TRUE(parsed.hasValue());
    EXPECT_EQ(parsed->statusCode, testCase.statusCode);
  }
}

TEST(MoQTypesTest, Draft17UsesLegacyErrorCodes) {
  EXPECT_EQ(
      toWireResetStreamErrorCode(
          ResetStreamErrorCode::CANCELLED, kVersionDraft17),
      0x3);
  EXPECT_EQ(
      toWirePublishDoneStatusCode(
          PublishDoneStatusCode::TOO_FAR_BEHIND, kVersionDraft17),
      0x6);
  EXPECT_EQ(
      fromWireResetStreamErrorCode(0x4, kVersionDraft17),
      ResetStreamErrorCode::UNKNOWN_OBJECT_STATUS);
  EXPECT_EQ(
      fromWirePublishDoneStatusCode(0x5, kVersionDraft17),
      PublishDoneStatusCode::EXPIRED);
}

TEST_P(MoQFramerTest, SerializeAndParseAll) {
  auto allMsgs = moxygen::test::writeAllMessages(writer_, GetParam());
  folly::io::Cursor cursor(allMsgs.get());
  parseAll(cursor, true);
}

namespace {

// Writes `fetchOk` at `version` and returns the End Location as written on the
// wire, plus the parsed FetchOk.
std::pair<AbsoluteLocation, FetchOk> fetchOkWireAndParsed(
    uint64_t version,
    const FetchOk& fetchOk) {
  MoQFrameWriter writer;
  writer.initializeVersion(version);
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  EXPECT_TRUE(writer.writeFetchOk(writeBuf, fetchOk).hasValue());

  MoQFrameParser parser;
  parser.initializeVersion(version);
  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  auto frameType = parser.decodeVarint(cursor);
  EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::FETCH_OK));
  auto bodyLen = cursor.readBE<uint16_t>();

  folly::io::Cursor wire(cursor);
  if (getDraftMajorVersion(version) < 18) {
    parser.decodeVarint(wire); // requestID
  }
  wire.skip(1); // End Of Track
  AbsoluteLocation wireEnd;
  wireEnd.group = parser.decodeVarint(wire)->first;
  wireEnd.object = parser.decodeVarint(wire)->first;

  auto parsed = parser.parseFetchOk(cursor, bodyLen);
  EXPECT_TRUE(parsed.hasValue());
  return {wireEnd, parsed.value_or(FetchOk{})};
}

} // namespace

TEST(MoQFramerFetchOkTest, Draft22EndLocationIsInclusiveOnTheWire) {
  FetchOk fetchOk;
  fetchOk.endLocation = {2, 10};
  auto [wireEnd, parsed] = fetchOkWireAndParsed(kVersionDraft22, fetchOk);
  EXPECT_EQ(wireEnd, (AbsoluteLocation{2, 9}));
  EXPECT_EQ(parsed.endLocation, fetchOk.endLocation);
}

TEST(MoQFramerFetchOkTest, Draft22EndAtGroupBoundary) {
  // Exclusive {3,0} is "through the end of group 2".
  FetchOk fetchOk;
  fetchOk.endLocation = {3, 0};
  auto [wireEnd, parsed] = fetchOkWireAndParsed(kVersionDraft22, fetchOk);
  EXPECT_EQ(wireEnd, (AbsoluteLocation{2, kEightByteLimit}));
  EXPECT_EQ(parsed.endLocation, fetchOk.endLocation);
}

TEST(MoQFramerFetchOkTest, PreDraft22EndLocationUnchanged) {
  FetchOk fetchOk;
  fetchOk.endLocation = {2, 10};
  auto [wireEnd, parsed] = fetchOkWireAndParsed(kVersionDraft21, fetchOk);
  EXPECT_EQ(wireEnd, fetchOk.endLocation);
  EXPECT_EQ(parsed.endLocation, fetchOk.endLocation);
}

TEST(MoQFramerGoawayTest, Draft17RemainsUriOnly) {
  MoQFrameWriter writer;
  writer.initializeVersion(kVersionDraft17);
  Goaway goaway;
  goaway.newSessionUri = "/new-session";
  goaway.timeout = 1500;
  goaway.requestID = RequestID(6);

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  ASSERT_TRUE(writer.writeGoaway(writeBuf, goaway).hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  ASSERT_TRUE(frameType.has_value());
  EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::GOAWAY));
  auto bodyLen = cursor.readBE<uint16_t>();
  EXPECT_EQ(bodyLen, goaway.newSessionUri.size() + 1);

  MoQFrameParser parser;
  parser.initializeVersion(kVersionDraft17);
  auto parsed = parser.parseGoaway(cursor, bodyLen);
  ASSERT_TRUE(parsed.hasValue());
  EXPECT_EQ(parsed->newSessionUri, goaway.newSessionUri);
  EXPECT_EQ(parsed->timeout, 0);
  EXPECT_FALSE(parsed->requestID.has_value());
}

TEST(MoQFramerGoawayTest, Draft18RoundtripIncludesTimeoutAndRequestID) {
  MoQFrameWriter writer;
  writer.initializeVersion(kVersionDraft18);
  Goaway goaway;
  goaway.newSessionUri = "/new-session";
  goaway.timeout = 1500;
  goaway.requestID = RequestID(6);

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  ASSERT_TRUE(writer.writeGoaway(writeBuf, goaway).hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  ASSERT_TRUE(frameType.has_value());
  EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::GOAWAY));
  auto bodyLen = cursor.readBE<uint16_t>();

  MoQFrameParser parser;
  parser.initializeVersion(kVersionDraft18);
  auto parsed = parser.parseGoaway(cursor, bodyLen);
  ASSERT_TRUE(parsed.hasValue());
  EXPECT_EQ(parsed->newSessionUri, goaway.newSessionUri);
  EXPECT_EQ(parsed->timeout, goaway.timeout);
  ASSERT_TRUE(parsed->requestID.has_value());
  EXPECT_EQ(*parsed->requestID, *goaway.requestID);
}

TEST(MoQFramerGoawayTest, Draft18RequiresTimeoutAndRequestID) {
  MoQFrameParser parser;
  parser.initializeVersion(kVersionDraft18);

  folly::IOBufQueue uriOnly{folly::IOBufQueue::cacheChainLength()};
  const std::string uri = "/new-session";
  writeVarintTo(uriOnly, uri.size());
  uriOnly.append(uri);
  const auto uriOnlyLen = uriOnly.chainLength();
  auto uriOnlySerialized = uriOnly.move();
  folly::io::Cursor uriOnlyCursor(uriOnlySerialized.get());
  auto uriOnlyParsed = parser.parseGoaway(uriOnlyCursor, uriOnlyLen);
  ASSERT_TRUE(uriOnlyParsed.hasError());
  EXPECT_EQ(uriOnlyParsed.error(), ErrorCode::PARSE_UNDERFLOW);

  folly::IOBufQueue missingRequestID{folly::IOBufQueue::cacheChainLength()};
  writeVarintTo(missingRequestID, uri.size());
  missingRequestID.append(uri);
  writeVarintTo(missingRequestID, 1500);
  const auto missingRequestIDLen = missingRequestID.chainLength();
  auto missingRequestIDSerialized = missingRequestID.move();
  folly::io::Cursor missingRequestIDCursor(missingRequestIDSerialized.get());
  auto missingRequestIDParsed =
      parser.parseGoaway(missingRequestIDCursor, missingRequestIDLen);
  ASSERT_TRUE(missingRequestIDParsed.hasError());
  EXPECT_EQ(missingRequestIDParsed.error(), ErrorCode::PARSE_UNDERFLOW);
}

TEST(MoQFramerGoawayTest, Draft18RequestStreamRoundtripOmitsRequestID) {
  MoQFrameWriter writer;
  writer.initializeVersion(kVersionDraft18);
  Goaway goaway;
  goaway.newSessionUri = "moqt://relay-b.example/path";
  goaway.timeout = 5000;
  goaway.requestID = std::nullopt;

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  ASSERT_TRUE(writer.writeGoaway(writeBuf, goaway, /*onRequestStream=*/true)
                  .hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  ASSERT_TRUE(frameType.has_value());
  EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::GOAWAY));
  auto bodyLen = cursor.readBE<uint16_t>();

  MoQFrameParser parser;
  parser.initializeVersion(kVersionDraft18);
  auto parsed = parser.parseGoaway(cursor, bodyLen, /*onRequestStream=*/true);
  ASSERT_TRUE(parsed.hasValue());
  EXPECT_EQ(parsed->newSessionUri, goaway.newSessionUri);
  EXPECT_EQ(parsed->timeout, goaway.timeout);
  EXPECT_FALSE(parsed->requestID.has_value());
}

TEST(MoQFramerGoawayTest, Draft18ControlStreamStillDecodesRequestID) {
  MoQFrameWriter writer;
  writer.initializeVersion(kVersionDraft18);
  Goaway goaway;
  goaway.newSessionUri = "/new-session";
  goaway.timeout = 1500;
  goaway.requestID = RequestID(6);

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  ASSERT_TRUE(writer.writeGoaway(writeBuf, goaway, /*onRequestStream=*/false)
                  .hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  ASSERT_TRUE(frameType.has_value());
  EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::GOAWAY));
  auto bodyLen = cursor.readBE<uint16_t>();

  MoQFrameParser parser;
  parser.initializeVersion(kVersionDraft18);
  auto parsed = parser.parseGoaway(cursor, bodyLen, /*onRequestStream=*/false);
  ASSERT_TRUE(parsed.hasValue());
  EXPECT_EQ(parsed->newSessionUri, goaway.newSessionUri);
  EXPECT_EQ(parsed->timeout, goaway.timeout);
  ASSERT_TRUE(parsed->requestID.has_value());
  EXPECT_EQ(*parsed->requestID, *goaway.requestID);
}

TEST(MoQFramerGoawayTest, Draft18ControlStreamRequiresRequestID) {
  MoQFrameWriter writer;
  writer.initializeVersion(kVersionDraft18);
  Goaway goaway;
  goaway.newSessionUri = "/new-session";
  goaway.timeout = 1500;

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  EXPECT_DEATH(
      writer.writeGoaway(writeBuf, goaway, /*onRequestStream=*/false),
      "RequestID required for draft-18 through draft-21 control-stream "
      "GOAWAY");
}

TEST(MoQFramerGoawayTest, Draft22ControlStreamOmitsRequestID) {
  MoQFrameWriter writer;
  writer.initializeVersion(kVersionDraft22);
  Goaway goaway;
  goaway.newSessionUri = "/new-session";
  goaway.timeout = 1500;
  goaway.requestID = RequestID(6);

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  ASSERT_TRUE(writer.writeGoaway(writeBuf, goaway).hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  ASSERT_TRUE(frameType.has_value());
  EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::GOAWAY));
  auto bodyLen = cursor.readBE<uint16_t>();

  MoQFrameParser parser;
  parser.initializeVersion(kVersionDraft22);
  auto parsed = parser.parseGoaway(cursor, bodyLen);
  ASSERT_TRUE(parsed.hasValue());
  EXPECT_EQ(parsed->newSessionUri, goaway.newSessionUri);
  EXPECT_EQ(parsed->timeout, goaway.timeout);
  EXPECT_FALSE(parsed->requestID.has_value());
}

TEST(MoQFramerGoawayTest, Draft22ControlStreamRejectsRequestID) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  const std::string uri = "/new-session";
  writeVarintTo(writeBuf, uri.size());
  writeBuf.append(uri);
  writeVarintTo(writeBuf, 1500);
  writeVarintTo(writeBuf, 6);

  const auto length = writeBuf.chainLength();
  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  MoQFrameParser parser;
  parser.initializeVersion(kVersionDraft22);
  auto parsed = parser.parseGoaway(cursor, length);
  ASSERT_TRUE(parsed.hasError());
  EXPECT_EQ(parsed.error(), ErrorCode::PROTOCOL_VIOLATION);
}

TEST_P(MoQFramerTest, ParseObjectHeader) {
  // Test OBJECT_DATAGRAM with ObjectStatus::END_OF_GROUP
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  auto result = writer_.writeDatagramObject(
      writeBuf,
      TrackAlias(22), // trackAlias
      {33,            // group
       0,             // subgroup
       44,            // id
       55,            // priority
       ObjectStatus::END_OF_GROUP,
       noExtensions(),
       0},
      nullptr);
  EXPECT_TRUE(result.hasValue());
  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());

  auto dgType = parseDatagramType(cursor);
  EXPECT_EQ(dgType, getDatagramType(GetParam(), true, false, false, false));
  auto length = cursor.totalLength();
  auto parseResult = parser_.parseDatagramObjectHeader(cursor, dgType, length);
  EXPECT_TRUE(parseResult.hasValue());
  EXPECT_EQ(parseResult->trackAlias, TrackAlias(22));
  EXPECT_EQ(parseResult->objectHeader.group, 33);
  EXPECT_EQ(parseResult->objectHeader.id, 44);
  EXPECT_EQ(parseResult->objectHeader.priority, 55);
  EXPECT_EQ(parseResult->objectHeader.status, ObjectStatus::END_OF_GROUP);
}

TEST_P(MoQFramerTest, ParseDatagramNormal) {
  // Test OBJECT_DATAGRAM
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  auto result = writer_.writeDatagramObject(
      writeBuf,
      TrackAlias(22), // trackAlias
      {33,            // group
       0,             // subgroup
       44,            // id
       55,            // priority
       ObjectStatus::NORMAL,
       noExtensions(),
       8},
      folly::IOBuf::copyBuffer("datagram"));
  EXPECT_TRUE(result.hasValue());
  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());

  auto dgType = parseDatagramType(cursor);
  EXPECT_EQ(dgType, getDatagramType(GetParam(), false, false, false, false));
  auto length = cursor.totalLength();
  auto parseResult = parser_.parseDatagramObjectHeader(cursor, dgType, length);
  EXPECT_TRUE(parseResult.hasValue());
  EXPECT_EQ(parseResult->trackAlias, TrackAlias(22));
  EXPECT_EQ(parseResult->objectHeader.group, 33);
  EXPECT_EQ(parseResult->objectHeader.id, 44);
  EXPECT_EQ(parseResult->objectHeader.priority, 55);
  EXPECT_EQ(parseResult->objectHeader.status, ObjectStatus::NORMAL);
  EXPECT_EQ(parseResult->objectHeader.length, 8);
}

TEST_P(MoQFramerTest, DatagramObjectHeaderIsMarkedAsDatagram) {
  // A receiver must be able to tell from the parsed header that the object
  // arrived on a datagram, for both normal and status datagrams.
  for (auto status : {ObjectStatus::NORMAL, ObjectStatus::END_OF_GROUP}) {
    const bool isStatus = (status != ObjectStatus::NORMAL);
    folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
    auto result = writer_.writeDatagramObject(
        writeBuf,
        TrackAlias(22), // trackAlias
        {33,            // group
         0,             // subgroup
         44,            // id
         55,            // priority
         status,
         noExtensions(),
         isStatus ? 0u : 8u},
        isStatus ? nullptr : folly::IOBuf::copyBuffer("datagram"));
    ASSERT_TRUE(result.hasValue());
    auto serialized = writeBuf.move();
    folly::io::Cursor cursor(serialized.get());

    auto dgType = parseDatagramType(cursor);
    ASSERT_EQ(
        dgType, getDatagramType(GetParam(), isStatus, false, false, false));
    auto length = cursor.totalLength();
    auto parseResult =
        parser_.parseDatagramObjectHeader(cursor, dgType, length);
    ASSERT_TRUE(parseResult.hasValue());
    EXPECT_TRUE(parseResult->objectHeader.forwardingPreferenceIsDatagram)
        << "status=" << uint64_t(status);
  }
}

TEST_P(MoQFramerTest, SubgroupObjectHeaderIsNotMarkedAsDatagram) {
  ObjectHeader objectHeader = {
      33, // group
      0,  // subgroup
      44, // id
      55, // priority
      ObjectStatus::NORMAL,
      noExtensions(),
      4};
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  auto streamType =
      getSubgroupStreamType(GetParam(), SubgroupIDFormat::Zero, false, false);
  ASSERT_TRUE(
      writer_
          .writeSubgroupHeader(
              writeBuf,
              TrackAlias(22),
              objectHeader,
              SubgroupOptions{.subgroupIDFormat = SubgroupIDFormat::Zero})
          .hasValue());
  ASSERT_TRUE(writer_
                  .writeStreamObject(
                      writeBuf,
                      streamType,
                      objectHeader,
                      folly::IOBuf::copyBuffer("EFGH"))
                  .hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  ASSERT_EQ(parseStreamType(cursor), streamType);
  auto sgOptions = getSubgroupOptions(GetParam(), streamType);
  auto headerResult =
      parser_.parseSubgroupHeader(cursor, cursor.totalLength(), sgOptions);
  ASSERT_TRUE(headerResult.hasValue());
  auto parseResult = parser_.parseSubgroupObjectHeader(
      cursor,
      cursor.totalLength(),
      headerResult->value.objectHeader,
      sgOptions);
  ASSERT_TRUE(parseResult.hasValue());
  EXPECT_FALSE(parseResult->value.forwardingPreferenceIsDatagram);
}

TEST(MoQFramerTest, ParseServerSetupQuicIntegerLength) {
  // Malformed server setup, see that we don't crash
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  size_t size = 0;
  bool error = false;

  // Encode the selected version
  uint64_t version = kVersionDraftCurrent;
  writeVarint(writeBuf, version, size, error);

  // Encode the number of parameters
  uint64_t numParams = 4;
  writeVarint(writeBuf, numParams, size, error);

  uint64_t param1key = 4;
  writeVarint(writeBuf, param1key, size, error);

  uint64_t param1length = 10;
  writeVarint(writeBuf, param1length, size, error);

  size_t sizeToGive = size;

  uint64_t param1value = 100;
  writeVarint(writeBuf, param1value, size, error);

  uint64_t param2key = 20;
  writeVarint(writeBuf, param2key, size, error);

  uint64_t param2length = 10;
  writeVarint(writeBuf, param2length, size, error);

  auto buf = writeBuf.move();
  folly::io::Cursor cursor(buf.get());
  MoQFrameParser parser;
  parser.initializeVersion(kVersionDraftCurrent);
  parser.parseServerSetup(cursor, sizeToGive);
}

TEST(MoQFramerTest, ParseServerSetupLengthParseParam) {
  // Malformed server setup, see that we don't crash
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  size_t size = 0;
  bool error = false;

  // Encode the selected version
  uint64_t version = kVersionDraftCurrent;
  writeVarint(writeBuf, version, size, error);

  // Encode the number of parameters
  uint64_t numParams = 4;
  writeVarint(writeBuf, numParams, size, error);

  uint64_t param1key = 4;
  writeVarint(writeBuf, param1key, size, error);

  size_t sizeToGive = size;

  uint64_t param1length = 10;
  writeVarint(writeBuf, param1length, size, error);

  uint64_t param1value = 100;
  writeVarint(writeBuf, param1value, size, error);

  uint64_t param2key = 20;
  writeVarint(writeBuf, param2key, size, error);

  uint64_t param2length = 10;
  writeVarint(writeBuf, param2length, size, error);

  auto buf = writeBuf.move();
  folly::io::Cursor cursor(buf.get());
  MoQFrameParser parser;
  parser.initializeVersion(kVersionDraftCurrent);
  parser.parseServerSetup(cursor, sizeToGive);
}

TEST(MoQFramerTest, Draft16AllowsZeroMaxRequestIDSetupParam) {
  folly::IOBufQueue payloadBuf{folly::IOBufQueue::cacheChainLength()};
  size_t payloadSize = 0;
  bool error = false;

  for (auto value :
       {uint64_t{1},
        folly::to_underlying(SetupKey::MAX_REQUEST_ID),
        uint64_t{0}}) {
    writeVarint(payloadBuf, value, payloadSize, error);
  }
  ASSERT_FALSE(error);

  auto payload = payloadBuf.move();
  for (auto parseSetup :
       {&MoQFrameParser::parseClientSetup, &MoQFrameParser::parseServerSetup}) {
    MoQFrameParser parser;
    parser.initializeVersion(kVersionDraft16);
    folly::io::Cursor cursor(payload.get());
    auto result = (parser.*parseSetup)(cursor, payloadSize);
    ASSERT_TRUE(result.hasValue());
    ASSERT_EQ(result->params.size(), 1);
    EXPECT_EQ(
        result->params.at(0).key,
        folly::to_underlying(SetupKey::MAX_REQUEST_ID));
    EXPECT_EQ(result->params.at(0).asUint64, 0);
  }
}

TEST(MoQFramerTest, ParseClientSetupWithoutAlpnFails) {
  // Without ALPN there is no way to negotiate the version; parseClientSetup
  // must reject with VERSION_NEGOTIATION_FAILED.
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  size_t size = 0;
  bool error = false;
  writeVarint(writeBuf, 0, size, error); // num_params
  auto buf = writeBuf.move();
  folly::io::Cursor cursor(buf.get());
  MoQFrameParser parser; // no ALPN
  auto result = parser.parseClientSetup(cursor, size);
  EXPECT_TRUE(result.hasError());
  EXPECT_EQ(result.error(), ErrorCode::VERSION_NEGOTIATION_FAILED);
}

TEST(MoQFramerTest, ParseServerSetupWithoutAlpnFails) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  size_t size = 0;
  bool error = false;
  writeVarint(writeBuf, 0, size, error); // num_params
  auto buf = writeBuf.move();
  folly::io::Cursor cursor(buf.get());
  MoQFrameParser parser;
  auto result = parser.parseServerSetup(cursor, size);
  EXPECT_TRUE(result.hasError());
  EXPECT_EQ(result.error(), ErrorCode::VERSION_NEGOTIATION_FAILED);
}

TEST_P(MoQFramerTest, TestSetupAcceptUnknownParams) {
  // A SETUP option block keyed 1-10. Several unknown keys collide
  // with TrackRequestParamKey values so a SETUP must read them by key parity.
  const auto version = GetParam();
  const std::vector<Parameter> params{
      {folly::to_underlying(SetupKey::PATH), std::string("/live")},
      {folly::to_underlying(SetupKey::MAX_REQUEST_ID), uint64_t{64}},
      {folly::to_underlying(SetupKey::MAX_AUTH_TOKEN_CACHE_SIZE),
       kDefaultMaxAuthTokenCacheSize},
      {folly::to_underlying(SetupKey::AUTHORITY), std::string("moq.example")},
      {6, uint64_t{1048576}},
      {folly::to_underlying(SetupKey::MOQT_IMPLEMENTATION), std::string("MOQ")},
      {8, uint64_t{8}},
      {9, std::string("unknown-odd-key")},
      {10, uint64_t{16}},
  };

  folly::IOBufQueue paramBuf{folly::IOBufQueue::cacheChainLength()};
  bool error = false;
  const size_t paramSize =
      writeSetupParams(paramBuf, params, writer_, version, error);
  ASSERT_FALSE(error);
  auto paramBlock = paramBuf.move();

  // Every option survives, in key order.
  const std::vector<std::tuple<uint64_t, uint64_t, std::string>> expected{
      {folly::to_underlying(SetupKey::PATH), 0, "/live"},
      {folly::to_underlying(SetupKey::MAX_REQUEST_ID), 64, ""},
      {folly::to_underlying(SetupKey::MAX_AUTH_TOKEN_CACHE_SIZE),
       kDefaultMaxAuthTokenCacheSize,
       ""},
      {folly::to_underlying(SetupKey::AUTHORITY), 0, "moq.example"},
      {6, 1048576, ""},
      {folly::to_underlying(SetupKey::MOQT_IMPLEMENTATION), 0, "MOQ"},
      {8, 8, ""},
      {9, 0, "unknown-odd-key"},
      {10, 16, ""},
  };

  // The options must decode the same whichever side receives them.
  for (bool isClient : {true, false}) {
    MoQFrameParser parser;
    parser.initializeVersion(version);

    folly::IOBufQueue frameBuf{folly::IOBufQueue::cacheChainLength()};
    size_t payloadSize = 0;
    frameBuf.append(paramBlock->clone());
    payloadSize += paramSize;
    ASSERT_FALSE(error);

    auto payload = frameBuf.move();
    folly::io::Cursor cursor(payload.get());

    auto result = isClient ? parser.parseClientSetup(cursor, payloadSize)
                           : parser.parseServerSetup(cursor, payloadSize);
    ASSERT_TRUE(result.hasValue());

    std::vector<std::tuple<uint64_t, uint64_t, std::string>> parsed;
    for (const auto& param : result->params) {
      parsed.emplace_back(param.key, param.asUint64, param.asString);
    }
    EXPECT_EQ(parsed, expected);
  }
}

TEST_P(MoQFramerTest, WriteSetupRetainsUnknownParams) {
  constexpr uint64_t kCustomSetupOption = 0xBEEF;
  moxygen::Setup setup;
  ASSERT_TRUE(
      setup.params
          .insertParam(Parameter(kCustomSetupOption, std::string("enabled")))
          .hasValue());

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  ASSERT_TRUE(writeClientSetup(writeBuf, setup, GetParam()).hasValue());
  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  ASSERT_TRUE(parser_.decodeVarint(cursor).has_value());

  auto parsed = parser_.parseClientSetup(cursor, frameLength(cursor));
  ASSERT_TRUE(parsed.hasValue());
  ASSERT_EQ(parsed->params.size(), 1);
  EXPECT_EQ(parsed->params.at(0).key, kCustomSetupOption);
  EXPECT_EQ(parsed->params.at(0).asString, "enabled");
}

TEST(MoQFramerMessageParameterExtensionTest, NegotiatedParametersRoundTrip) {
  constexpr uint64_t kIntegerParameter = 0xBEEF;
  constexpr uint64_t kStringParameter = 0xBEF0;
  for (auto version : {kVersionDraft18, kVersionDraft22}) {
    SCOPED_TRACE(version);
    auto extensions = std::make_shared<MessageParameterExtensions>();
    MoQFrameWriter writer;
    MoQFrameParser parser;
    writer.initializeVersion(version);
    parser.initializeVersion(version);
    writer.setMessageParameterExtensions(extensions);
    parser.setMessageParameterExtensions(extensions);
    extensions->emplace(
        kIntegerParameter,
        MessageParameterExtension{
            .encoding = ParameterValueEncoding::Varint,
            .allowedFrames = {FrameType::SUBSCRIBE}});
    extensions->emplace(
        kStringParameter,
        MessageParameterExtension{
            .encoding = ParameterValueEncoding::LengthPrefixed,
            .allowedFrames = {FrameType::SUBSCRIBE}});

    auto request =
        SubscribeRequest::make(FullTrackName{TrackNamespace({"ns"}), "track"});
    ASSERT_TRUE(request.params.insertParam(Parameter(kIntegerParameter, 42))
                    .hasValue());
    ASSERT_TRUE(
        request.params
            .insertParam(Parameter(kStringParameter, std::string("route")))
            .hasValue());
    folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
    ASSERT_TRUE(writer.writeSubscribeRequest(writeBuf, request).hasValue());
    auto serialized = writeBuf.move();
    folly::io::Cursor cursor(serialized.get());
    ASSERT_TRUE(parser.decodeVarint(cursor).has_value());

    auto parsed =
        parser.parseSubscribeRequest(cursor, cursor.readBE<uint16_t>());
    ASSERT_TRUE(parsed.hasValue());
    std::vector<std::tuple<uint64_t, uint64_t, std::string>> parsedParams;
    for (const auto& param : parsed->params) {
      parsedParams.emplace_back(param.key, param.asUint64, param.asString);
    }
    const std::vector<std::tuple<uint64_t, uint64_t, std::string>> expected{
        {kIntegerParameter, 42, ""}, {kStringParameter, 0, "route"}};
    EXPECT_EQ(parsedParams, expected);
  }
}

TEST(
    MoQFramerMessageParameterExtensionTest,
    UnknownOrDisallowedParametersAreRejected) {
  constexpr uint64_t kCustomParameter = 0xBEEF;
  for (auto version : {kVersionDraft18, kVersionDraft22}) {
    SCOPED_TRACE(version);
    auto writerExtensions = std::make_shared<MessageParameterExtensions>();
    writerExtensions->emplace(
        kCustomParameter,
        MessageParameterExtension{
            .encoding = ParameterValueEncoding::LengthPrefixed,
            .allowedFrames = {FrameType::SUBSCRIBE}});
    MoQFrameWriter writer;
    writer.initializeVersion(version);
    writer.setMessageParameterExtensions(writerExtensions);
    auto request =
        SubscribeRequest::make(FullTrackName{TrackNamespace({"ns"}), "track"});
    ASSERT_TRUE(
        request.params
            .insertParam(Parameter(kCustomParameter, std::string("route")))
            .hasValue());
    folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
    ASSERT_TRUE(writer.writeSubscribeRequest(writeBuf, request).hasValue());
    auto serialized = writeBuf.move();

    auto emptyExtensions = std::make_shared<MessageParameterExtensions>();
    auto disallowedExtensions = std::make_shared<MessageParameterExtensions>();
    disallowedExtensions->emplace(
        kCustomParameter,
        MessageParameterExtension{
            .encoding = ParameterValueEncoding::LengthPrefixed,
            .allowedFrames = {FrameType::FETCH}});
    for (const auto& extensions : {emptyExtensions, disallowedExtensions}) {
      MoQFrameParser parser;
      parser.initializeVersion(version);
      parser.setMessageParameterExtensions(extensions);
      folly::io::Cursor cursor(serialized.get());
      ASSERT_TRUE(parser.decodeVarint(cursor).has_value());

      auto parsed =
          parser.parseSubscribeRequest(cursor, cursor.readBE<uint16_t>());
      ASSERT_TRUE(parsed.hasError());
      EXPECT_EQ(parsed.error(), ErrorCode::PROTOCOL_VIOLATION);
    }
  }
}

TEST(MoQFramerMessageParameterExtensionTest, FailedResponseWritesAreAtomic) {
  constexpr uint64_t kCustomParameter = 0xBEEF;
  for (auto version : {kVersionDraft16, kVersionDraft18, kVersionDraft22}) {
    SCOPED_TRACE(version);
    MoQFrameWriter writer;
    writer.initializeVersion(version);

    auto expectAtomicFailure = [&](auto message, auto writeFrame) {
      ASSERT_TRUE(
          message.params
              .insertParam(Parameter(kCustomParameter, std::string("route")))
              .hasValue());
      folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
      const uint8_t existingByte = 0xFF;
      writeBuf.append(&existingByte, 1);

      EXPECT_TRUE(writeFrame(writeBuf, message).hasError());
      EXPECT_EQ(writeBuf.chainLength(), 1);
    };

    expectAtomicFailure(
        SubscribeOk{.requestID = RequestID(0), .trackAlias = TrackAlias(0)},
        [&](auto& writeBuf, const auto& message) {
          return writer.writeSubscribeOk(writeBuf, message);
        });
    expectAtomicFailure(
        RequestOk{.requestID = RequestID(0)},
        [&](auto& writeBuf, const auto& message) {
          return writer.writeRequestOk(
              writeBuf, message, FrameType::REQUEST_OK);
        });
    expectAtomicFailure(
        PublishOk{.requestID = RequestID(0)},
        [&](auto& writeBuf, const auto& message) {
          return writer.writePublishOk(writeBuf, message);
        });
    expectAtomicFailure(
        FetchOk{.requestID = RequestID(0), .endLocation = {0, 0}},
        [&](auto& writeBuf, const auto& message) {
          return writer.writeFetchOk(writeBuf, message);
        });
  }
}

namespace {

// Odd, so it is length-prefixed on draft 16 as well.
constexpr uint64_t kFilterParameter = 0x3F;

std::unique_ptr<folly::IOBuf> writeSubscribeNamespaceWith(
    uint64_t version,
    std::shared_ptr<const MessageParameterExtensions> extensions,
    const std::vector<Parameter>& params) {
  MoQFrameWriter writer;
  writer.initializeVersion(version);
  writer.setMessageParameterExtensions(std::move(extensions));
  SubscribeNamespace subNs;
  subNs.trackNamespacePrefix = TrackNamespace({"ns"});
  for (const auto& param : params) {
    EXPECT_TRUE(subNs.params.insertParam(param).hasValue());
  }
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  if (writer.writeSubscribeNamespace(writeBuf, subNs).hasError()) {
    return nullptr;
  }
  return writeBuf.move();
}

folly::Expected<SubscribeNamespace, ErrorCode> parseSubscribeNamespaceWith(
    uint64_t version,
    std::shared_ptr<const MessageParameterExtensions> extensions,
    const folly::IOBuf& serialized) {
  MoQFrameParser parser;
  parser.initializeVersion(version);
  parser.setMessageParameterExtensions(std::move(extensions));
  folly::io::Cursor cursor(&serialized);
  EXPECT_TRUE(parser.decodeVarint(cursor).has_value());
  return parser.parseSubscribeNamespace(cursor, cursor.readBE<uint16_t>());
}

std::shared_ptr<MessageParameterExtensions> makeFilterExtensions(
    const MessageParameterExtension& rule) {
  auto extensions = std::make_shared<MessageParameterExtensions>();
  extensions->emplace(kFilterParameter, rule);
  return extensions;
}

std::unique_ptr<folly::IOBuf> writePublishNamespaceWith(
    uint64_t version,
    std::shared_ptr<const MessageParameterExtensions> extensions,
    const std::vector<Parameter>& params) {
  MoQFrameWriter writer;
  writer.initializeVersion(version);
  writer.setMessageParameterExtensions(std::move(extensions));
  PublishNamespace pubNs;
  pubNs.trackNamespace = TrackNamespace({"ns"});
  for (const auto& param : params) {
    EXPECT_TRUE(pubNs.params.insertParam(param).hasValue());
  }
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  if (writer.writePublishNamespace(writeBuf, pubNs).hasError()) {
    return nullptr;
  }
  return writeBuf.move();
}

folly::Expected<PublishNamespace, ErrorCode> parsePublishNamespaceWith(
    uint64_t version,
    std::shared_ptr<const MessageParameterExtensions> extensions,
    const folly::IOBuf& serialized) {
  MoQFrameParser parser;
  parser.initializeVersion(version);
  parser.setMessageParameterExtensions(std::move(extensions));
  folly::io::Cursor cursor(&serialized);
  EXPECT_TRUE(parser.decodeVarint(cursor).has_value());
  return parser.parsePublishNamespace(cursor, cursor.readBE<uint16_t>());
}

MessageParameterExtension filterRule() {
  return MessageParameterExtension{
      .encoding = ParameterValueEncoding::LengthPrefixed,
      .allowedFrames = {FrameType::SUBSCRIBE_NAMESPACE}};
}

} // namespace

TEST(MoQFramerMessageParameterExtensionTest, StructuredValueRoundTrips) {
  auto rule = filterRule();
  rule.repeatable = false;
  rule.validate = [](uint64_t, const Parameter& param, ParameterDirection) {
    return param.asString.size() == 2;
  };
  auto extensions = makeFilterExtensions(rule);
  const std::string value("\x01\x03", 2);
  for (auto version : {kVersionDraft16, kVersionDraft18, kVersionDraft22}) {
    SCOPED_TRACE(version);
    auto serialized = writeSubscribeNamespaceWith(
        version, extensions, {Parameter(kFilterParameter, value)});
    ASSERT_NE(serialized, nullptr);
    auto parsed = parseSubscribeNamespaceWith(version, extensions, *serialized);
    ASSERT_TRUE(parsed.hasValue());
    const auto* param = parsed->params.getFirstParam(kFilterParameter);
    ASSERT_NE(param, nullptr);
    EXPECT_EQ(param->asString, value);
  }
}

TEST(MoQFramerMessageParameterExtensionTest, ParityMismatchUnusableOnDraft16) {
  constexpr uint64_t kEvenParameter = 0x3E;
  auto lengthPrefixed = std::make_shared<MessageParameterExtensions>();
  lengthPrefixed->emplace(
      kEvenParameter,
      MessageParameterExtension{
          .encoding = ParameterValueEncoding::LengthPrefixed,
          .allowedFrames = {FrameType::SUBSCRIBE_NAMESPACE}});
  const std::vector<Parameter> stringParam{
      Parameter(kEvenParameter, std::string("route"))};
  EXPECT_EQ(
      writeSubscribeNamespaceWith(kVersionDraft16, lengthPrefixed, stringParam),
      nullptr);
  EXPECT_NE(
      writeSubscribeNamespaceWith(kVersionDraft18, lengthPrefixed, stringParam),
      nullptr);

  auto varint = std::make_shared<MessageParameterExtensions>();
  varint->emplace(
      kEvenParameter,
      MessageParameterExtension{
          .encoding = ParameterValueEncoding::Varint,
          .allowedFrames = {FrameType::SUBSCRIBE_NAMESPACE}});
  auto serialized = writeSubscribeNamespaceWith(
      kVersionDraft16, varint, {Parameter(kEvenParameter, 7)});
  ASSERT_NE(serialized, nullptr);
  EXPECT_TRUE(parseSubscribeNamespaceWith(kVersionDraft16, varint, *serialized)
                  .hasValue());
  auto parsed =
      parseSubscribeNamespaceWith(kVersionDraft16, lengthPrefixed, *serialized);
  ASSERT_TRUE(parsed.hasError());
  EXPECT_EQ(parsed.error(), ErrorCode::PROTOCOL_VIOLATION);
}

TEST(MoQFramerMessageParameterExtensionTest, RulesAreEnforcedBothWays) {
  auto permissive = makeFilterExtensions(filterRule());

  auto validated = filterRule();
  validated.validate =
      [](uint64_t, const Parameter& param, ParameterDirection) {
        return param.asString.size() == 2;
      };
  auto throwing = filterRule();
  throwing.validate = [](uint64_t, const Parameter& param, ParameterDirection) {
    if (param.asString.size() < 2) {
      throw std::out_of_range("short value");
    }
    return true;
  };
  auto single = filterRule();
  single.repeatable = false;
  auto required = filterRule();
  required.requiredFrames = {FrameType::SUBSCRIBE_NAMESPACE};

  struct Case {
    std::string name;
    std::shared_ptr<MessageParameterExtensions> strict;
    std::vector<Parameter> params;
  };
  const std::vector<Case> cases{
      {"validate",
       makeFilterExtensions(validated),
       {Parameter(kFilterParameter, std::string("x"))}},
      {"throwing validate",
       makeFilterExtensions(throwing),
       {Parameter(kFilterParameter, std::string("x"))}},
      {"repeatable",
       makeFilterExtensions(single),
       {Parameter(kFilterParameter, std::string("ab")),
        Parameter(kFilterParameter, std::string("cd"))}},
      {"requiredFrames", makeFilterExtensions(required), {}},
  };
  for (auto version : {kVersionDraft16, kVersionDraft18, kVersionDraft22}) {
    for (const auto& testCase : cases) {
      SCOPED_TRACE(testCase.name + " " + std::to_string(version));
      EXPECT_EQ(
          writeSubscribeNamespaceWith(
              version, testCase.strict, testCase.params),
          nullptr);
      auto serialized =
          writeSubscribeNamespaceWith(version, permissive, testCase.params);
      ASSERT_NE(serialized, nullptr);
      auto parsed =
          parseSubscribeNamespaceWith(version, testCase.strict, *serialized);
      ASSERT_TRUE(parsed.hasError());
      EXPECT_EQ(parsed.error(), ErrorCode::PROTOCOL_VIOLATION);
    }
  }
}

TEST(MoQFramerMessageParameterExtensionTest, ValidateSeesDirection) {
  // Each side caps the value at the limit it was given for that direction.
  auto capped = [](uint64_t sentLimit, uint64_t receivedLimit) {
    auto rule = filterRule();
    rule.validate =
        [sentLimit, receivedLimit](
            uint64_t, const Parameter& param, ParameterDirection direction) {
          auto limit =
              direction == ParameterDirection::Sent ? sentLimit : receivedLimit;
          return param.asString.size() <= limit;
        };
    return makeFilterExtensions(rule);
  };
  const std::vector<Parameter> params{
      Parameter(kFilterParameter, std::string("abc"))};
  for (auto version : {kVersionDraft16, kVersionDraft18, kVersionDraft22}) {
    SCOPED_TRACE(version);
    auto sendOnly = capped(3, 0);
    auto receiveOnly = capped(0, 3);
    EXPECT_EQ(
        writeSubscribeNamespaceWith(version, receiveOnly, params), nullptr);
    auto serialized = writeSubscribeNamespaceWith(version, sendOnly, params);
    ASSERT_NE(serialized, nullptr);
    EXPECT_TRUE(parseSubscribeNamespaceWith(version, receiveOnly, *serialized)
                    .hasValue());
    auto parsed = parseSubscribeNamespaceWith(version, sendOnly, *serialized);
    ASSERT_TRUE(parsed.hasError());
    EXPECT_EQ(parsed.error(), ErrorCode::PROTOCOL_VIOLATION);
  }
}

TEST(MoQFramerMessageParameterExtensionTest, RequiredOnResponseWithoutParams) {
  auto required = std::make_shared<MessageParameterExtensions>();
  required->emplace(
      kFilterParameter,
      MessageParameterExtension{
          .encoding = ParameterValueEncoding::LengthPrefixed,
          .allowedFrames = {FrameType::REQUEST_OK},
          .requiredFrames = {FrameType::REQUEST_OK}});
  for (auto version : {kVersionDraft16, kVersionDraft18, kVersionDraft22}) {
    SCOPED_TRACE(version);
    RequestOk requestOk;
    requestOk.requestID = 1;
    auto write = [&](std::shared_ptr<const MessageParameterExtensions> rules) {
      MoQFrameWriter writer;
      writer.initializeVersion(version);
      writer.setMessageParameterExtensions(std::move(rules));
      folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
      auto res =
          writer.writeRequestOk(writeBuf, requestOk, FrameType::REQUEST_OK);
      return res.hasValue() ? writeBuf.move() : nullptr;
    };
    EXPECT_EQ(write(required), nullptr);
    auto serialized = write(nullptr);
    ASSERT_NE(serialized, nullptr);

    MoQFrameParser parser;
    parser.initializeVersion(version);
    parser.setMessageParameterExtensions(required);
    folly::io::Cursor cursor(serialized.get());
    EXPECT_TRUE(parser.decodeVarint(cursor).has_value());
    auto parsed = parser.parseRequestOk(
        cursor, cursor.readBE<uint16_t>(), FrameType::REQUEST_OK);
    ASSERT_TRUE(parsed.hasError());
    EXPECT_EQ(parsed.error(), ErrorCode::PROTOCOL_VIOLATION);
  }
}

// One extension enabling two parameters with different rules, shaped like
// MoQ Cluster's HOP_PATH and ROUTE_COST.
TEST(MoQFramerMessageParameterExtensionTest, OneExtensionManyParameters) {
  constexpr uint64_t kPathParameter = 0x3F;
  constexpr uint64_t kCostParameter = 0x3C;
  const std::vector<FrameType> advertisements{
      FrameType::PUBLISH_NAMESPACE, FrameType::SUBSCRIBE_NAMESPACE};
  auto extensions = std::make_shared<MessageParameterExtensions>();
  extensions->emplace(
      kPathParameter,
      MessageParameterExtension{
          .encoding = ParameterValueEncoding::LengthPrefixed,
          .allowedFrames = advertisements,
          .requiredFrames = {FrameType::PUBLISH_NAMESPACE},
          .repeatable = false});
  extensions->emplace(
      kCostParameter,
      MessageParameterExtension{
          .encoding = ParameterValueEncoding::Varint,
          .allowedFrames = advertisements,
          .repeatable = false});
  auto permissive = std::make_shared<MessageParameterExtensions>();
  permissive->emplace(
      kPathParameter,
      MessageParameterExtension{
          .encoding = ParameterValueEncoding::LengthPrefixed,
          .allowedFrames = advertisements});
  permissive->emplace(
      kCostParameter,
      MessageParameterExtension{
          .encoding = ParameterValueEncoding::Varint,
          .allowedFrames = advertisements});

  const Parameter path(kPathParameter, std::string("\x01", 1));
  const Parameter cost(kCostParameter, 5);
  for (auto version : {kVersionDraft16, kVersionDraft18, kVersionDraft22}) {
    SCOPED_TRACE(version);
    auto ok = writePublishNamespaceWith(version, extensions, {path, cost});
    ASSERT_NE(ok, nullptr);
    EXPECT_TRUE(parsePublishNamespaceWith(version, extensions, *ok).hasValue());
    // Neither parameter is required on SUBSCRIBE_NAMESPACE.
    auto optional = writeSubscribeNamespaceWith(version, extensions, {});
    ASSERT_NE(optional, nullptr);
    EXPECT_TRUE(
        parseSubscribeNamespaceWith(version, extensions, *optional).hasValue());

    for (const auto& params :
         {std::vector<Parameter>{cost},
          std::vector<Parameter>{path, cost, cost}}) {
      EXPECT_EQ(
          writePublishNamespaceWith(version, extensions, params), nullptr);
      auto serialized = writePublishNamespaceWith(version, permissive, params);
      ASSERT_NE(serialized, nullptr);
      auto parsed = parsePublishNamespaceWith(version, extensions, *serialized);
      ASSERT_TRUE(parsed.hasError());
      EXPECT_EQ(parsed.error(), ErrorCode::PROTOCOL_VIOLATION);
    }
  }
}

TEST(MoQFramerMessageParameterExtensionTest, NamespaceParametersGated) {
  auto namespaceRules = std::make_shared<MessageParameterExtensions>();
  namespaceRules->emplace(
      kFilterParameter,
      MessageParameterExtension{
          .encoding = ParameterValueEncoding::LengthPrefixed,
          .allowedFrames = {FrameType::NAMESPACE},
          .requiredFrames = {FrameType::NAMESPACE}});
  // Allows every frame and requires NAMESPACE.
  auto requiredOnly = std::make_shared<MessageParameterExtensions>();
  requiredOnly->emplace(
      kFilterParameter,
      MessageParameterExtension{
          .encoding = ParameterValueEncoding::LengthPrefixed,
          .requiredFrames = {FrameType::NAMESPACE}});
  // Allows every frame, but doesn't name NAMESPACE.
  auto anyFrame = std::make_shared<MessageParameterExtensions>();
  anyFrame->emplace(
      kFilterParameter,
      MessageParameterExtension{
          .encoding = ParameterValueEncoding::LengthPrefixed});

  auto write = [](uint64_t version,
                  std::shared_ptr<const MessageParameterExtensions> rules,
                  const Namespace& ns) -> std::unique_ptr<folly::IOBuf> {
    MoQFrameWriter writer;
    writer.initializeVersion(version);
    writer.setMessageParameterExtensions(std::move(rules));
    folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
    if (writer.writeNamespace(writeBuf, ns).hasError()) {
      return nullptr;
    }
    return writeBuf.move();
  };
  auto parse = [](uint64_t version,
                  std::shared_ptr<const MessageParameterExtensions> rules,
                  const folly::IOBuf& serialized) {
    MoQFrameParser parser;
    parser.initializeVersion(version);
    parser.setMessageParameterExtensions(std::move(rules));
    folly::io::Cursor cursor(&serialized);
    EXPECT_TRUE(parser.decodeVarint(cursor).has_value());
    return parser.parseNamespace(cursor, cursor.readBE<uint16_t>());
  };

  Namespace bare;
  bare.trackNamespaceSuffix = TrackNamespace({"bar"});
  Namespace withParam = bare;
  ASSERT_TRUE(withParam.params
                  .insertParam(Parameter(kFilterParameter, std::string("hop")))
                  .hasValue());
  for (auto version : {kVersionDraft16, kVersionDraft18, kVersionDraft22}) {
    SCOPED_TRACE(version);
    auto serialized = write(version, namespaceRules, withParam);
    ASSERT_NE(serialized, nullptr);
    auto parsed = parse(version, namespaceRules, *serialized);
    ASSERT_TRUE(parsed.hasValue());
    EXPECT_EQ(parsed->trackNamespaceSuffix, bare.trackNamespaceSuffix);
    const auto* param = parsed->params.getFirstParam(kFilterParameter);
    ASSERT_NE(param, nullptr);
    EXPECT_EQ(param->asString, "hop");

    // Without a rule naming NAMESPACE there is no param block: params can't be
    // written, and the bytes of one are left over.
    EXPECT_EQ(write(version, anyFrame, withParam), nullptr);
    EXPECT_EQ(write(version, nullptr, withParam), nullptr);
    auto leftover = parse(version, anyFrame, *serialized);
    ASSERT_TRUE(leftover.hasError());
    EXPECT_EQ(leftover.error(), ErrorCode::PROTOCOL_VIOLATION);
    auto plain = write(version, anyFrame, bare);
    ASSERT_NE(plain, nullptr);
    EXPECT_TRUE(parse(version, nullptr, *plain).hasValue());
    // With the block expected, a NAMESPACE without one is rejected.
    EXPECT_TRUE(parse(version, namespaceRules, *plain).hasError());

    // Listing NAMESPACE only in requiredFrames also turns the block on.
    auto required = write(version, requiredOnly, withParam);
    ASSERT_NE(required, nullptr);
    EXPECT_TRUE(parse(version, requiredOnly, *required).hasValue());
    EXPECT_EQ(write(version, requiredOnly, bare), nullptr);

    // A required NAMESPACE parameter is enforced, and the failed write leaves
    // nothing behind.
    EXPECT_EQ(write(version, namespaceRules, bare), nullptr);
    MoQFrameWriter writer;
    writer.initializeVersion(version);
    writer.setMessageParameterExtensions(namespaceRules);
    folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
    EXPECT_TRUE(writer.writeNamespace(writeBuf, bare).hasError());
    EXPECT_EQ(writeBuf.chainLength(), 0);
  }
}

ObjectHeader MoQFramerTest::testUnderflowDatagramHelper(
    folly::IOBufQueue& writeBuf,
    bool isStatus,
    bool hasExtensions,
    uint64_t expectedPayloadLen) {
  for (size_t i = 1; i <= writeBuf.chainLength(); ++i) {
    folly::io::Cursor cursor(writeBuf.front());
    auto datagramType =
        getDatagramType(GetParam(), isStatus, hasExtensions, false, false);
    auto decodedType = quic::follyutils::decodeQuicInteger(cursor, i);
    EXPECT_TRUE(decodedType.has_value());
    EXPECT_EQ(decodedType->first, folly::to_underlying(datagramType));

    auto len = i - decodedType->second;
    auto result = parser_.parseDatagramObjectHeader(cursor, datagramType, len);
    if (i < writeBuf.chainLength()) {
      if (result.hasValue()) {
        EXPECT_TRUE(result.value().objectHeader.status == ObjectStatus::NORMAL);
        EXPECT_LT(*result.value().objectHeader.length, expectedPayloadLen);
      } else {
        EXPECT_TRUE(result.error() == ErrorCode::PARSE_UNDERFLOW);
      }
      continue;
    }
    if (hasExtensions) {
      EXPECT_EQ(
          result.value().objectHeader.extensions,
          Extensions(test::getTestExtensions(), {}));
    }
    return result.value().objectHeader;
  }
  return ObjectHeader();
}

TEST_P(MoQFramerTest, testParseDatagramObjectHeader1) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  ObjectHeader obj(2, 3, 4, 5, ObjectStatus::END_OF_GROUP);
  writer_.writeDatagramObject(writeBuf, TrackAlias(1), obj, nullptr);

  auto pobj = testUnderflowDatagramHelper(writeBuf, true, false, 0);
  EXPECT_EQ(pobj.id, 4);
  EXPECT_EQ(pobj.status, ObjectStatus::END_OF_GROUP);
}

TEST_P(MoQFramerTest, parseFixedString) {
  // Create a buffer
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  // General String
  std::string s("Hello, World");

  // Encode a QuicInteger onto the buffer
  auto quicIntegerSize = quic::getQuicIntegerSize(s.length());
  folly::io::QueueAppender appender(&writeBuf, *quicIntegerSize);
  CHECK(
      quic::encodeQuicInteger(
          s.length(), [appender = std::move(appender)](auto val) mutable {
            appender.writeBE(folly::tag<decltype(val)>, val);
          }));

  // Write a blob of bytes to buffer
  writeBuf.append(s.data(), s.length());

  // Parse and decode to check
  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  size_t length = 13;
  auto decoded = parseFixedString(cursor, length);
  EXPECT_TRUE(decoded.hasValue());
  EXPECT_EQ(decoded.value(), s);
}

TEST_P(MoQFramerTest, testParseDatagramObjectHeader2) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  ObjectHeader obj(
      2,
      3,
      4,
      5,
      ObjectStatus::NORMAL,
      Extensions(test::getTestExtensions(), {}),
      11);
  writer_.writeDatagramObject(
      writeBuf, TrackAlias(1), obj, folly::IOBuf::copyBuffer("hello world"));

  auto pobj = testUnderflowDatagramHelper(writeBuf, false, true, 11);
  EXPECT_EQ(pobj.id, 4);
  EXPECT_EQ(pobj.status, ObjectStatus::NORMAL);
  EXPECT_EQ(pobj.length, 11);
}

TEST_P(MoQFramerTest, testParseDatagramObjectHeader3) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  ObjectHeader obj(2, 3, 4, 5, ObjectStatus::NORMAL, noExtensions(), 11);
  writer_.writeDatagramObject(
      writeBuf, TrackAlias(1), obj, folly::IOBuf::copyBuffer("hello world"));
  auto pobj = testUnderflowDatagramHelper(writeBuf, false, false, 11);
  EXPECT_EQ(pobj.id, 4);
  EXPECT_EQ(pobj.status, ObjectStatus::NORMAL);
  EXPECT_EQ(pobj.length, 11);
}

TEST_P(MoQFramerTest, testParseDatagramObjectHeader4) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  ObjectHeader obj(
      2,
      3,
      4,
      5,
      ObjectStatus::NORMAL,
      Extensions(test::getTestExtensions(), {}),
      11);
  writer_.writeDatagramObject(
      writeBuf, TrackAlias(1), obj, folly::IOBuf::copyBuffer("hello world"));

  auto pobj = testUnderflowDatagramHelper(writeBuf, false, true, 11);
  EXPECT_EQ(pobj.id, 4);
  EXPECT_EQ(pobj.status, ObjectStatus::NORMAL);
  EXPECT_EQ(pobj.length, 11);
}

TEST_P(MoQFramerTest, ZeroLengthNormal) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  auto result = writer_.writeDatagramObject(
      writeBuf,
      TrackAlias(22), // trackAlias
      {33,            // group
       0,             // subgroup
       44,            // id
       55,            // priority
       ObjectStatus::NORMAL,
       noExtensions(),
       0},
      nullptr);
  EXPECT_TRUE(result.hasValue());
  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());

  auto dgType = parseDatagramType(cursor);
  EXPECT_EQ(dgType, getDatagramType(GetParam(), true, false, false, false));
  auto length = cursor.totalLength();
  auto parseResult = parser_.parseDatagramObjectHeader(cursor, dgType, length);
  EXPECT_TRUE(parseResult.hasValue());
  EXPECT_EQ(parseResult->trackAlias, TrackAlias(22));
  EXPECT_EQ(parseResult->objectHeader.group, 33);
  EXPECT_EQ(parseResult->objectHeader.id, 44);
  EXPECT_EQ(parseResult->objectHeader.priority, 55);
  EXPECT_EQ(parseResult->objectHeader.status, ObjectStatus::NORMAL);
  EXPECT_EQ(*parseResult->objectHeader.length, 0);
}

TEST_P(MoQFramerTest, ParseStreamHeader) {
  ObjectHeader expectedObjectHeader = {
      33, // group
      0,  // subgroup
      44, // id
      55, // priority
      ObjectStatus::NORMAL,
      noExtensions(),
      4};
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  auto streamType =
      getSubgroupStreamType(GetParam(), SubgroupIDFormat::Zero, false, false);
  auto result = writer_.writeSubgroupHeader(
      writeBuf,
      TrackAlias(22),
      expectedObjectHeader,
      SubgroupOptions{.subgroupIDFormat = SubgroupIDFormat::Zero});
  EXPECT_TRUE(result.hasValue());
  result = writer_.writeStreamObject(
      writeBuf,
      streamType,
      expectedObjectHeader,
      folly::IOBuf::copyBuffer("EFGH"));
  EXPECT_TRUE(result.hasValue());
  // Update objectID to play nice with delta encoding.
  expectedObjectHeader.id = 45;
  // Test ObjectStatus::END_OF_GROUP
  expectedObjectHeader.status = ObjectStatus::END_OF_GROUP;
  expectedObjectHeader.length = 0;
  result = writer_.writeStreamObject(
      writeBuf, streamType, expectedObjectHeader, nullptr);
  EXPECT_TRUE(result.hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  EXPECT_EQ(parseStreamType(cursor), streamType);
  auto sgOptions = getSubgroupOptions(GetParam(), streamType);
  auto parseStreamHeaderResult =
      parser_.parseSubgroupHeader(cursor, cursor.totalLength(), sgOptions);
  EXPECT_TRUE(parseStreamHeaderResult.hasValue());
  auto parseResult = parser_.parseSubgroupObjectHeader(
      cursor,
      cursor.totalLength(),
      parseStreamHeaderResult->value.objectHeader,
      sgOptions);
  EXPECT_TRUE(parseResult.hasValue());
  // trackAlias is no longer part of ObjectHeader, validated by function call
  // context
  EXPECT_EQ(parseResult->value.group, 33);
  EXPECT_EQ(parseResult->value.id, 44);
  EXPECT_EQ(parseResult->value.priority, 55);
  EXPECT_EQ(parseResult->value.status, ObjectStatus::NORMAL);
  EXPECT_EQ(*parseResult->value.length, 4);
  cursor.skip(*parseResult->value.length);

  parseResult = parser_.parseSubgroupObjectHeader(
      cursor,
      cursor.totalLength(),
      parseStreamHeaderResult->value.objectHeader,
      sgOptions);
  EXPECT_TRUE(parseResult.hasValue());
  // trackAlias is no longer part of ObjectHeader, validated by function call
  // context
  EXPECT_EQ(parseResult->value.group, 33);
  EXPECT_EQ(parseResult->value.id, 45);
  EXPECT_EQ(parseResult->value.priority, 55);
  EXPECT_EQ(parseResult->value.status, ObjectStatus::END_OF_GROUP);
}

TEST_P(MoQFramerTest, ParseFetchHeader) {
  ObjectHeader expectedObjectHeader = {
      33, // group
      0,  // subgroup
      44, // id
      55, // priority
      ObjectStatus::NORMAL,
      noExtensions(),
      4};
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  auto result = writer_.writeFetchHeader(
      writeBuf, RequestID(22)); // Original test expected RequestID(22)
  EXPECT_TRUE(result.hasValue());
  result = writer_.writeStreamObject(
      writeBuf,
      StreamType::FETCH_HEADER,
      expectedObjectHeader,
      folly::IOBuf::copyBuffer("EFGH"));
  EXPECT_TRUE(result.hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());

  EXPECT_EQ(parseStreamType(cursor), StreamType::FETCH_HEADER);
  auto parseStreamHeaderResult =
      parser_.parseFetchHeader(cursor, cursor.totalLength());
  EXPECT_TRUE(parseStreamHeaderResult.hasValue());
  ObjectHeader headerTemplate;
  auto parseResult = parser_.parseFetchObjectHeader(
      cursor, cursor.totalLength(), headerTemplate);
  EXPECT_TRUE(parseResult.hasValue());
  ASSERT_TRUE(std::holds_alternative<ObjectHeader>(parseResult->value));
  auto& obj1 = std::get<ObjectHeader>(parseResult->value);
  EXPECT_EQ(obj1.group, 33);
  EXPECT_EQ(obj1.id, 44);
  EXPECT_EQ(obj1.priority, 55);
  EXPECT_EQ(obj1.status, ObjectStatus::NORMAL);
  EXPECT_EQ(*obj1.length, 4);
  cursor.skip(*obj1.length);

  // FETCH objects have no Object Status field.
  EXPECT_EQ(cursor.totalLength(), 0);
}

TEST_P(MoQFramerTest, ParseClientSetupForMaxRequestID) {
  // Test different values for MAX_REQUEST_ID
  const std::vector<uint64_t> kTestMaxRequestIDs = {
      0,
      quic::kOneByteLimit,
      quic::kOneByteLimit + 1,
      quic::kTwoByteLimit,
      quic::kTwoByteLimit + 1,
      quic::kFourByteLimit,
      quic::kFourByteLimit + 1,
      quic::kEightByteLimit};
  for (auto maxRequestID : kTestMaxRequestIDs) {
    moxygen::Setup clientSetup;
    clientSetup.params.insertParam(Parameter(
        folly::to_underlying(SetupKey::MAX_REQUEST_ID), maxRequestID));

    folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
    auto result = writeClientSetup(writeBuf, clientSetup, GetParam());
    EXPECT_TRUE(result.hasValue())
        << "Failed to write client setup for maxRequestID:" << maxRequestID;
    auto buffer = writeBuf.move();
    auto cursor = folly::io::Cursor(buffer.get());
    auto frameType = parser_.decodeVarint(cursor);
    uint64_t expectedFrameType = getDraftMajorVersion(GetParam()) >= 17
        ? folly::to_underlying(FrameType::SETUP)
        : folly::to_underlying(FrameType::CLIENT_SETUP);
    EXPECT_EQ(frameType->first, expectedFrameType);
    auto parseClientSetupResult =
        parser_.parseClientSetup(cursor, frameLength(cursor));
    EXPECT_TRUE(parseClientSetupResult.hasValue())
        << "Failed to parse client setup for maxRequestID:" << maxRequestID;
    if (getDraftMajorVersion(GetParam()) >= 18) {
      // Draft 18 removed the option; the writer strips it.
      EXPECT_TRUE(parseClientSetupResult->params.empty())
          << "MAX_REQUEST_ID not stripped for maxRequestID:" << maxRequestID;
      continue;
    }
    EXPECT_EQ(parseClientSetupResult->params.size(), 1);
    EXPECT_EQ(
        parseClientSetupResult->params.at(0).key,
        folly::to_underlying(SetupKey::MAX_REQUEST_ID));
    EXPECT_EQ(parseClientSetupResult->params.at(0).asUint64, maxRequestID);
  }
}

TEST(MoQFramerTest, ParseClientSetupParamUnderflow) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  size_t size = 0;
  bool error = false;
  writeVarint(writeBuf, 2, size, error);
  writeBuf.append("\xC0\x00", 2);

  auto buffer = writeBuf.move();
  folly::io::Cursor cursor(buffer.get());

  MoQFrameParser parser;
  parser.initializeVersion(kVersionDraftCurrent);
  auto result =
      parser.parseClientSetup(cursor, buffer->computeChainDataLength());
  EXPECT_TRUE(result.hasError());
  EXPECT_EQ(result.error(), ErrorCode::PARSE_UNDERFLOW);
}

TEST(MoQFramerTest, ParseClientSetupNoOfParamsUnderflow) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  writeBuf.append("\xC0\x00", 2);

  auto buffer = writeBuf.move();
  folly::io::Cursor cursor(buffer.get());

  MoQFrameParser parser;
  parser.initializeVersion(kVersionDraftCurrent);
  auto result =
      parser.parseClientSetup(cursor, buffer->computeChainDataLength());
  EXPECT_TRUE(result.hasError());
  EXPECT_EQ(result.error(), ErrorCode::PARSE_UNDERFLOW);
}

TEST(MoQFramerTest, ParseClientSetupParamsIncorrectLength) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  size_t size = 0;
  bool error = false;
  writeVarint(writeBuf, 1, size, error);
  writeVarint(writeBuf, folly::to_underlying(SetupKey::PATH), size, error);

  writeVarint(writeBuf, 1, size, error);
  writeBuf.append("s", 1);

  auto buffer = writeBuf.move();
  folly::io::Cursor cursor(buffer.get());

  MoQFrameParser parser;
  parser.initializeVersion(kVersionDraftCurrent);
  auto result =
      parser.parseClientSetup(cursor, buffer->computeChainDataLength() + 1);
  EXPECT_TRUE(result.hasError());
  EXPECT_EQ(result.error(), ErrorCode::PROTOCOL_VIOLATION);
}

TEST(MoQFramerTest, ParseServerSetupNoOfParamsUnderflow) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  writeBuf.append("\xC0\x00", 2);

  auto buffer = writeBuf.move();
  folly::io::Cursor cursor(buffer.get());

  MoQFrameParser parser;
  parser.initializeVersion(kVersionDraftCurrent);
  auto result =
      parser.parseServerSetup(cursor, buffer->computeChainDataLength());
  EXPECT_TRUE(result.hasError());
  EXPECT_EQ(result.error(), ErrorCode::PARSE_UNDERFLOW);
}

TEST(MoQFramerTest, ParsePublishOkOrderUnderflow) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  size_t size = 0;
  bool error = false;

  writeVarint(writeBuf, 1, size, error); // requestID = 1
  writeBuf.append("\x01", 1);            // forwardFlag = 1 (true)
  writeBuf.append("\x80", 1);            // subscriberPriority = 128
                                         // omit order byte to trigger underflow

  auto buffer = writeBuf.move();
  folly::io::Cursor cursor(buffer.get());

  MoQFrameParser parser;
  parser.initializeVersion(kVersionDraft16);
  auto result = parser.parsePublishOk(cursor, buffer->computeChainDataLength());
  EXPECT_TRUE(result.hasError());
  EXPECT_EQ(result.error(), ErrorCode::PARSE_UNDERFLOW);
}

TEST_P(MoQFramerTest, All) {
  auto allMsgs = moxygen::test::writeAllMessages(writer_, GetParam());
  allMsgs->coalesce();
  auto len = allMsgs->computeChainDataLength();
  for (size_t i = 0; i < len; i++) {
    auto toParse = allMsgs->clone();
    toParse->trimEnd(len - 1 - i);
    folly::io::Cursor cursor(toParse.get());
    try {
      parser_.reset();
      parseAll(cursor, i == len - 1);
    } catch (const TestUnderflow&) {
      // expected
    }
  }
}

TEST_P(MoQFramerTest, SingleObjectStream) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  auto result = moxygen::test::writeSingleObjectStream(
      writer_,
      writeBuf,
      TrackAlias(22), // trackAlias
      ObjectHeader(
          33, // group
          44, // subgroup
          44, // id
          55, // priority
          4),
      folly::IOBuf::copyBuffer("abcd"));
  EXPECT_TRUE(result.hasValue());
  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());

  auto streamType = getSubgroupStreamType(
      GetParam(),
      SubgroupIDFormat::FirstObject,
      /*includeExtensions=*/false,
      /*endOfGroup=*/false,
      /*priorityPresent=*/true,
      /*beginsWithFirstObject=*/true);
  auto parsedST = parseStreamType(cursor);
  EXPECT_EQ(parsedST, streamType)
      << GetParam() << " " << folly::to_underlying(parsedST) << " "
      << folly::to_underlying(streamType);
  auto sgOptions = getSubgroupOptions(GetParam(), streamType);
  auto parseStreamHeaderResult =
      parser_.parseSubgroupHeader(cursor, cursor.totalLength(), sgOptions);
  EXPECT_TRUE(parseStreamHeaderResult.hasValue());
  auto parseResult = parser_.parseSubgroupObjectHeader(
      cursor,
      cursor.totalLength(),
      parseStreamHeaderResult->value.objectHeader,
      sgOptions);
  EXPECT_TRUE(parseResult.hasValue());
  // trackAlias is no longer part of ObjectHeader, validated by function call
  // context
  EXPECT_EQ(parseResult->value.group, 33);
  EXPECT_EQ(parseResult->value.id, 44);
  EXPECT_EQ(parseResult->value.priority, 55);
  EXPECT_EQ(parseResult->value.status, ObjectStatus::NORMAL);
  EXPECT_EQ(*parseResult->value.length, 4);
  cursor.skip(*parseResult->value.length);

  // The same stream ending its group differs only in the type byte.
  MoQFrameWriter eogWriter;
  eogWriter.initializeVersion(GetParam());
  folly::IOBufQueue eogBuf{folly::IOBufQueue::cacheChainLength()};
  EXPECT_TRUE(
      moxygen::test::writeSingleObjectStream(
          eogWriter,
          eogBuf,
          TrackAlias(22),
          ObjectHeader(33, 44, 44, 55, 4),
          folly::IOBuf::copyBuffer("abcd"),
          /*endOfGroup=*/true)
          .hasValue());
  auto eogSerialized = eogBuf.move();
  folly::io::Cursor eogCursor(eogSerialized.get());
  EXPECT_EQ(
      parseStreamType(eogCursor),
      getSubgroupStreamType(
          GetParam(),
          SubgroupIDFormat::FirstObject,
          /*includeExtensions=*/false,
          /*endOfGroup=*/true,
          /*priorityPresent=*/true,
          /*beginsWithFirstObject=*/true));
}

TEST_P(MoQFramerTest, ParseTrackStatus) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  TrackStatus ts =
      TrackStatus::make(FullTrackName({TrackNamespace({"hello"}), "world"}));
  ts.filter = LocationFilter::nextObject();
  ts.params.insertParam(Parameter(
      folly::to_underlying(TrackRequestParamKey::AUTHORIZATION_TOKEN),
      writer_.encodeTokenValue(0, "stampolli")));
  auto writeResult = writer_.writeTrackStatus(writeBuf, ts);
  ASSERT_TRUE(writeResult.hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::TRACK_STATUS));
  auto parseResult = parser_.parseTrackStatus(cursor, frameLength(cursor));
  ASSERT_TRUE(parseResult.hasValue());
  EXPECT_EQ(parseResult->fullTrackName.trackNamespace.size(), 1);
  EXPECT_EQ(parseResult->fullTrackName.trackNamespace[0], "hello");
  EXPECT_EQ(parseResult->fullTrackName.trackName, "world");
  ASSERT_EQ(parseResult->params.size(), 1);
  EXPECT_EQ(
      parseResult->params.at(0).key,
      folly::to_underlying(TrackRequestParamKey::AUTHORIZATION_TOKEN));
  EXPECT_EQ(parseResult->params.at(0).asAuthToken.tokenType, 0);
  EXPECT_EQ(parseResult->params.at(0).asAuthToken.tokenValue, "stampolli");
}

TEST(MoQFramerDraft22Test, TrackStatusOnlyCarriesStatusParameters) {
  MoQFrameWriter writer;
  MoQFrameParser parser;
  writer.initializeVersion(kVersionDraft22);
  parser.initializeVersion(kVersionDraft22);

  const FullTrackName fullTrackName{TrackNamespace({"hello"}), "world"};
  TrackStatus trackStatus = SubscribeRequest::make(fullTrackName);
  trackStatus.requestID = RequestID(3);
  trackStatus.priority = 7;
  trackStatus.groupOrder = GroupOrder::NewestFirst;
  trackStatus.forward = false;
  trackStatus.includeProperties = false;

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  ASSERT_TRUE(writer.writeTrackStatus(writeBuf, trackStatus).hasValue());
  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  auto frameType = decodeMoQVarint(cursor);
  ASSERT_TRUE(frameType.has_value());
  EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::TRACK_STATUS));
  auto parsed = parser.parseTrackStatus(cursor, cursor.readBE<uint16_t>());
  ASSERT_TRUE(parsed.hasValue());
  EXPECT_FALSE(parsed->includeProperties);
  ASSERT_EQ(parsed->params.size(), 1);
  EXPECT_EQ(
      parsed->params.at(0).key,
      folly::to_underlying(TrackRequestParamKey::INCLUDE_PROPERTIES));
}

TEST(MoQFramerDraft16Test, TrackStatusIgnoresDeliveryParametersOnParse) {
  MoQFrameWriter writer;
  MoQFrameParser parser;
  writer.initializeVersion(kVersionDraft16);
  parser.initializeVersion(kVersionDraft16);

  auto subscribe =
      SubscribeRequest::make(FullTrackName{TrackNamespace({"hello"}), "world"});
  ASSERT_TRUE(
      subscribe.params
          .insertParam(Parameter(
              folly::to_underlying(TrackRequestParamKey::DELIVERY_TIMEOUT),
              999))
          .hasValue());
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  ASSERT_TRUE(writer.writeSubscribeRequest(writeBuf, subscribe).hasValue());
  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  ASSERT_TRUE(decodeMoQVarint(cursor).has_value());
  auto parsed = parser.parseTrackStatus(cursor, cursor.readBE<uint16_t>());
  ASSERT_TRUE(parsed.hasValue());
  EXPECT_TRUE(parsed->params.empty());
}

TEST(MoQFramerDraft16Test, TrackStatusOmitsDeliveryFieldsOnWrite) {
  for (auto version : {kVersionDraft16, kVersionDraft17}) {
    SCOPED_TRACE(version);
    MoQFrameWriter writer;
    writer.initializeVersion(version);
    TrackStatus trackStatus =
        TrackStatus::make(FullTrackName{TrackNamespace({"hello"}), "world"});
    trackStatus.requestID = RequestID(3);
    auto trackStatusWithDelivery = trackStatus;
    trackStatusWithDelivery.priority = 7;
    trackStatusWithDelivery.groupOrder = GroupOrder::NewestFirst;
    trackStatusWithDelivery.forward = false;
    trackStatusWithDelivery.filter =
        LocationFilter::range(AbsoluteLocation{1, 0}, uint64_t(2));

    folly::IOBufQueue expected{folly::IOBufQueue::cacheChainLength()};
    folly::IOBufQueue actual{folly::IOBufQueue::cacheChainLength()};
    ASSERT_TRUE(writer.writeTrackStatus(expected, trackStatus).hasValue());
    ASSERT_TRUE(
        writer.writeTrackStatus(actual, trackStatusWithDelivery).hasValue());
    EXPECT_EQ(
        expected.move()->moveToFbString(), actual.move()->moveToFbString());
  }
}

TEST(MoQFramerTrackStatusTest, RejectsSubscriptionDeliveryFilter) {
  for (auto version : {kVersionDraft18, kVersionDraft22}) {
    SCOPED_TRACE(version);
    MoQFrameWriter writer;
    MoQFrameParser parser;
    writer.initializeVersion(version);
    parser.initializeVersion(version);

    auto subscribe = SubscribeRequest::make(
        FullTrackName{TrackNamespace({"hello"}), "world"});
    subscribe.requestID = RequestID(3);
    folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
    ASSERT_TRUE(writer.writeSubscribeRequest(writeBuf, subscribe).hasValue());
    auto serialized = writeBuf.move();
    folly::io::Cursor cursor(serialized.get());
    ASSERT_TRUE(decodeMoQVarint(cursor).has_value());
    auto parsed = parser.parseTrackStatus(cursor, cursor.readBE<uint16_t>());
    ASSERT_TRUE(parsed.hasError());
    EXPECT_EQ(parsed.error(), ErrorCode::PROTOCOL_VIOLATION);
  }
}

TEST(MoQFramerTrackStatusTest, RejectsDeliveryParametersOnWrite) {
  for (auto version :
       {kVersionDraft16, kVersionDraft17, kVersionDraft18, kVersionDraft22}) {
    SCOPED_TRACE(version);
    MoQFrameWriter writer;
    writer.initializeVersion(version);
    TrackStatus trackStatus = SubscribeRequest::make(
        FullTrackName{TrackNamespace({"hello"}), "world"});
    trackStatus.params.insertParam(Parameter(
        folly::to_underlying(TrackRequestParamKey::DELIVERY_TIMEOUT), 999));

    folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
    EXPECT_TRUE(writer.writeTrackStatus(writeBuf, trackStatus).hasError());
  }
}

TEST(MoQFramerDeliveryTimeoutTest, Draft16RejectsZeroExtensionOnParse) {
  MoQFrameWriter writer;
  writer.initializeVersion(kVersionDraft17);
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  SubscribeOk subscribeOk;
  subscribeOk.requestID = RequestID(1);
  subscribeOk.trackAlias = TrackAlias(1);
  subscribeOk.expires = std::chrono::milliseconds(0);
  subscribeOk.groupOrder = GroupOrder::OldestFirst;
  subscribeOk.largest = AbsoluteLocation{0, 0};
  setPublisherDeliveryTimeout(subscribeOk, std::chrono::milliseconds(0));
  ASSERT_TRUE(writer.writeSubscribeOk(writeBuf, subscribeOk).hasValue());
  auto bytes = writeBuf.move();

  MoQFrameParser parser;
  parser.initializeVersion(kVersionDraft16);
  MoQTokenCache tokenCache;
  parser.setTokenCache(&tokenCache);

  folly::io::Cursor cursor(bytes.get());
  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  ASSERT_TRUE(frameType.has_value());
  ASSERT_EQ(frameType->first, folly::to_underlying(FrameType::SUBSCRIBE_OK));
  auto frameLen = cursor.readBE<uint16_t>();
  auto parseResult = parser.parseSubscribeOk(cursor, frameLen);
  ASSERT_TRUE(parseResult.hasError());
  EXPECT_EQ(parseResult.error(), ErrorCode::PROTOCOL_VIOLATION);
}

TEST_P(MoQFramerTest, ParseTrackStatusOk) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  TrackStatusOk trackStatusOk;
  trackStatusOk.requestID = 7;
  trackStatusOk.largest = AbsoluteLocation({19, 77});
  trackStatusOk.groupOrder = GroupOrder::OldestFirst;
  trackStatusOk.expires = std::chrono::milliseconds(1000);
  auto writeResult = writer_.writeTrackStatusOk(writeBuf, trackStatusOk);
  EXPECT_TRUE(writeResult.hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::REQUEST_OK));
  auto result = parser_.parseRequestOk(
      cursor, frameLength(cursor), FrameType::REQUEST_OK);
  EXPECT_TRUE(result.hasValue());
  folly::Expected<TrackStatusOk, ErrorCode> parseResult =
      result->toTrackStatusOk();
  // Draft 18+ removed requestID from the REQUEST_OK wire format; it is
  // populated from the bidi stream context by the codec, not the parser.
  if (getDraftMajorVersion(GetParam()) < 18) {
    EXPECT_EQ(parseResult->requestID, 7);
  }
  EXPECT_EQ(parseResult->largest->group, 19);
  EXPECT_EQ(parseResult->largest->object, 77);
  EXPECT_EQ(parseResult->expires, std::chrono::milliseconds(1000));
  EXPECT_TRUE(
      std::none_of(
          result->requestSpecificParams.begin(),
          result->requestSpecificParams.end(),
          [](const Parameter& param) {
            return param.key ==
                folly::to_underlying(TrackRequestParamKey::GROUP_ORDER);
          }));
}

static std::string encodeToken(
    MoQFrameWriter& writer,
    AliasType aliasType,
    uint64_t alias,
    uint64_t tokenType,
    const std::string& tokenValue) {
  switch (aliasType) {
    case AliasType::USE_VALUE:
      return writer.encodeTokenValue(tokenType, tokenValue);
    case AliasType::REGISTER:
      return writer.encodeRegisterToken(alias, tokenType, tokenValue);
    case AliasType::USE_ALIAS:
      return writer.encodeUseAlias(alias);
    case AliasType::DELETE_ALIAS:
      return writer.encodeDeleteTokenAlias(alias);
    default:
      throw std::invalid_argument("Invalid alias type");
  }
}

static size_t writeSubscribeRequestWithAuthToken(
    folly::IOBufQueue& writeBuf,
    MoQFrameWriter& writer,
    AliasType aliasType,
    uint64_t alias,
    uint64_t tokenType,
    const std::string& tokenValue) {
  SubscribeRequest req{
      RequestID(0),
      FullTrackName({TrackNamespace({"test"}), "track"}),
      kDefaultPriority,
      GroupOrder::OldestFirst,
      true,
      LocationFilter::nextObject(),
      std::nullopt};

  auto encodedToken =
      encodeToken(writer, aliasType, alias, tokenType, tokenValue);
  req.params.insertParam(Parameter(
      folly::to_underlying(TrackRequestParamKey::AUTHORIZATION_TOKEN),
      encodedToken));
  auto writeResult = writer.writeSubscribeRequest(writeBuf, req);
  EXPECT_TRUE(writeResult.hasValue());
  return encodedToken.size();
}

using MoQFramerAuthTest = MoQFramerTest;

TEST_P(MoQFramerAuthTest, AuthTokenTest) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  parser_.setTokenCacheMaxSize(100);

  // Register token with type=0, value="abc"
  writeSubscribeRequestWithAuthToken(
      writeBuf, writer_, AliasType::REGISTER, 0, 0, "abc");

  // Register token with type=1, value="def"
  writeSubscribeRequestWithAuthToken(
      writeBuf, writer_, AliasType::REGISTER, 1, 1, "def");

  // Delete alias=0
  writeSubscribeRequestWithAuthToken(
      writeBuf, writer_, AliasType::DELETE_ALIAS, 0, 0, "");

  // Use alias=1
  writeSubscribeRequestWithAuthToken(
      writeBuf, writer_, AliasType::USE_ALIAS, 1, 0, "");

  // Use value with type=2, value="xyz"
  writeSubscribeRequestWithAuthToken(
      writeBuf, writer_, AliasType::USE_VALUE, 0, 2, "xyz");

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());

  // Parse and verify each token
  std::vector<uint64_t> expectedTokenType = {0, 1, 19, 1, 2};
  std::vector<std::string> expectedTokenValue = {
      "abc", "def", "", "def", "xyz"};
  for (int i = 0; i < 5; ++i) {
    auto frameType = quic::follyutils::decodeQuicInteger(cursor);
    EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::SUBSCRIBE));
    auto parseResult =
        parser_.parseSubscribeRequest(cursor, frameLength(cursor));
    EXPECT_TRUE(parseResult.hasValue());
    EXPECT_EQ(parseResult->fullTrackName.trackNamespace.size(), 1);
    EXPECT_EQ(parseResult->fullTrackName.trackNamespace[0], "test");
    EXPECT_EQ(parseResult->fullTrackName.trackName, "track");
    if (i == 2) {
      EXPECT_EQ(parseResult->params.size(), 0);
    } else {
      EXPECT_EQ(parseResult->params.size(), 1);
      EXPECT_EQ(
          parseResult->params.at(0).asAuthToken.tokenType, expectedTokenType[i])
          << i;
      EXPECT_EQ(
          parseResult->params.at(0).asAuthToken.tokenValue,
          expectedTokenValue[i])
          << i;
    }
  }
}

TEST_P(MoQFramerAuthTest, AuthTokenErrorCases) {
  folly::IOBufQueue writeBufs[5];
  parser_.setTokenCacheMaxSize(22); // Set a small cache size for testing

  // Register token with alias=0, type=0, value="abc"
  writeSubscribeRequestWithAuthToken(
      writeBufs[0], writer_, AliasType::REGISTER, 0, 0, "abc");

  // Attempt to register another token with the same alias=0
  writeSubscribeRequestWithAuthToken(
      writeBufs[1], writer_, AliasType::REGISTER, 0, 1, "def");

  // Attempt to use an alias that doesn't exist (alias=2)
  writeSubscribeRequestWithAuthToken(
      writeBufs[2], writer_, AliasType::USE_ALIAS, 2, 0, "");

  // Attempt to delete an alias that doesn't exist (alias=3)
  writeSubscribeRequestWithAuthToken(
      writeBufs[3], writer_, AliasType::DELETE_ALIAS, 3, 0, "");

  // Register a token that exceeds the max token cache size
  writeSubscribeRequestWithAuthToken(
      writeBufs[4], writer_, AliasType::REGISTER, 1, 3, "jklmnop");

  std::vector expectedErrors = {
      ErrorCode::NO_ERROR,
      ErrorCode::DUPLICATE_AUTH_TOKEN_ALIAS,
      ErrorCode::UNKNOWN_AUTH_TOKEN_ALIAS,
      ErrorCode::UNKNOWN_AUTH_TOKEN_ALIAS,
      ErrorCode::AUTH_TOKEN_CACHE_OVERFLOW};
  // Parse and verify each token
  for (int i = 0; i < 5; ++i) {
    auto serialized = writeBufs[i].move();
    folly::io::Cursor cursor(serialized.get());

    auto frameType = quic::follyutils::decodeQuicInteger(cursor);
    EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::SUBSCRIBE));
    auto parseResult =
        parser_.parseSubscribeRequest(cursor, frameLength(cursor));
    if (i > 0) {
      // Expect errors for these cases
      EXPECT_FALSE(parseResult.hasValue()) << i;
      EXPECT_EQ(parseResult.error(), expectedErrors[i]) << i;
    } else {
      EXPECT_TRUE(parseResult.hasValue());
    }
  }
}

TEST_P(MoQFramerAuthTest, AuthTokenUnderflowTest) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  parser_.setTokenCacheMaxSize(100);

  std::vector<size_t> tokenLengths;
  folly::IOBufQueue writeBufs[4] = {
      folly::IOBufQueue{folly::IOBufQueue::cacheChainLength()},
      folly::IOBufQueue{folly::IOBufQueue::cacheChainLength()},
      folly::IOBufQueue{folly::IOBufQueue::cacheChainLength()},
      folly::IOBufQueue{folly::IOBufQueue::cacheChainLength()}};

  auto len = writeSubscribeRequestWithAuthToken(
      writeBufs[0],
      writer_,
      AliasType::REGISTER,
      0xff,
      0xff,
      std::string(65, 'a'));
  tokenLengths.push_back(len);

  len = writeSubscribeRequestWithAuthToken(
      writeBufs[1], writer_, AliasType::USE_ALIAS, 0xff, 0, "");
  tokenLengths.push_back(len);

  len = writeSubscribeRequestWithAuthToken(
      writeBufs[2],
      writer_,
      AliasType::USE_VALUE,
      0xff,
      0xff,
      std::string(65, 'b'));
  tokenLengths.push_back(len);

  len = writeSubscribeRequestWithAuthToken(
      writeBufs[3], writer_, AliasType::DELETE_ALIAS, 0xff, 0, "");
  tokenLengths.push_back(len);

  // Encode `v` as a version-aware varint into a fresh IOBuf so the test can
  // splice it back into the serialized frame. Works on both QUIC-varint
  // (drafts <17) and MoQ-varint (drafts >=17) without the test knowing which.
  auto encodeVarintBuf = [&](uint64_t v) -> std::unique_ptr<folly::IOBuf> {
    folly::IOBufQueue q{folly::IOBufQueue::cacheChainLength()};
    size_t s = 0;
    bool err = false;
    writer_.writeVarint(q, v, s, err);
    CHECK(!err);
    return q.move();
  };

  for (int j = 0; j < 4; ++j) {
    /*
     * Carve the serialized SUBSCRIBE frame into pieces so the test can fiddle
     * with the token-length field while keeping the rest of the frame intact.
     * The frame layout is [3-byte header][preamble][tokenLengthVarint][token].
     * The token bytes are always the tail because AUTH_TOKEN is the only param
     * and there is nothing after the parameter section.
     */
    auto frameHeader = writeBufs[j].split(3);
    // Delta-encoded param keys put AUTH_TOKEN (key=3) first, and v17+ MoQ
    // varints encode the preamble values (all <128) like QUIC varints, so the
    // 15-byte preamble is the same for every supported draft. There is also a
    // trailing param-section tail after the AUTH_TOKEN value, so frontLength
    // can't be derived purely from tokenLength and totalSize.
    uint32_t frontLength = 15;
    bool sizeErr = false;
    const size_t origTokenLengthBytes =
        writer_.getVarintSize(tokenLengths[j], sizeErr);
    CHECK(!sizeErr);
    auto front = writeBufs[j].split(frontLength);
    auto tokenLengthBuf = writeBufs[j].split(origTokenLengthBytes);
    auto tail = writeBufs[j].move();
    folly::io::Cursor cursor(frameHeader.get());

    auto frameType = parser_.decodeVarint(cursor);
    EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::SUBSCRIBE));

    len = frameLength(cursor, false);
    for (size_t i = 0; i < tokenLengths[j] - 1; ++i) {
      auto toParse = front->clone();
      auto shortTokenLengthBuf = encodeVarintBuf(i);
      size_t tokenLengthBytes = shortTokenLengthBuf->computeChainDataLength();
      toParse->appendToChain(std::move(shortTokenLengthBuf));
      toParse->appendToChain(tail->clone());
      cursor.reset(toParse.get());
      auto parseResult = parser_.parseSubscribeRequest(
          cursor, len - (origTokenLengthBytes - tokenLengthBytes));
      if (j == 0) {
        // clear token cache when registering
        parser_.setTokenCacheMaxSize(0);
        parser_.setTokenCacheMaxSize(100);
      }
      EXPECT_FALSE(parseResult.hasValue()) << "j=" << j << " i=" << i;
    }
    if (j == 1 || j == 2) { // register / delete mutate cache state
      auto toParse = front->clone();
      auto newLength = j == 1 ? tokenLengths[j] + 1 : 5;
      auto shortTokenLengthBuf = encodeVarintBuf(newLength);
      size_t tokenLengthBytes = shortTokenLengthBuf->computeChainDataLength();
      toParse->appendToChain(std::move(shortTokenLengthBuf));
      toParse->appendToChain(tail->clone());
      toParse->appendToChain(folly::IOBuf::copyBuffer("a"));
      cursor.reset(toParse.get());
      auto parseResult = parser_.parseSubscribeRequest(
          cursor, len - (origTokenLengthBytes - tokenLengthBytes) + 1);
      EXPECT_FALSE(parseResult.hasValue())
          << j
          << " len=" << len - (origTokenLengthBytes - tokenLengthBytes) + 1;
    }
    auto toParse = front->clone();
    toParse->appendToChain(std::move(tokenLengthBuf));
    toParse->appendToChain(std::move(tail));
    cursor.reset(toParse.get());
    auto parseResult = parser_.parseSubscribeRequest(cursor, len);
    EXPECT_TRUE(parseResult.hasValue()) << j;
    if (parseResult.hasError()) {
      EXPECT_EQ(parseResult.error(), ErrorCode::NO_ERROR) << j;
    }
  }
}

TEST_P(MoQFramerTest, SubscribeUpdateWithSubscribeReqIDSerialization) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  SubscribeUpdate subscribeUpdate;
  subscribeUpdate.requestID = RequestID(123);
  subscribeUpdate.existingRequestID = RequestID(456);
  subscribeUpdate.filter = LocationFilter::range({10, 20}, {30, 0});
  subscribeUpdate.priority = 5;
  subscribeUpdate.forward = true;

  auto writeResult = writer_.writeSubscribeUpdate(writeBuf, subscribeUpdate);
  EXPECT_TRUE(writeResult.hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());

  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  EXPECT_EQ(
      frameType->first, folly::to_underlying(FrameType::SUBSCRIBE_UPDATE));

  auto parseResult = parser_.parseRequestUpdate(cursor, frameLength(cursor));
  EXPECT_TRUE(parseResult.hasValue());

  EXPECT_EQ(parseResult->requestID.value, 123);
  if (getDraftMajorVersion(GetParam()) >= 18) {
    // Draft 18+: existingRequestID is implicit from the bidi request stream the
    // update travels on; it is not on the wire, so the parser leaves it
    // default-initialized (the codec substitutes the stream's id on ingress).
    EXPECT_EQ(parseResult->existingRequestID.value, 0);
  } else {
    // Drafts 16-17: both requestID and existingRequestID are on the wire.
    EXPECT_EQ(parseResult->existingRequestID.value, 456);
  }

  ASSERT_TRUE(parseResult->filter.has_value());
  EXPECT_EQ(
      parseResult->filter->absoluteStartLocation(), (AbsoluteLocation{10, 20}));
  EXPECT_EQ(parseResult->filter->legacyEndGroup(), 30);
  EXPECT_EQ(parseResult->priority, 5);
  EXPECT_TRUE(parseResult->forward.has_value());
  EXPECT_EQ(*parseResult->forward, true);
}

TEST(MoQFramerTest, SubscribeUpdateForwardUnset) {
  // Test that a SUBSCRIBE_UPDATE without forward parameter
  // is correctly serialized and parsed with forward field unset
  MoQFrameWriter writer;
  writer.initializeVersion(kVersionDraft16);
  MoQFrameParser parser;
  parser.initializeVersion(kVersionDraft16);

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  SubscribeUpdate subscribeUpdate;
  subscribeUpdate.requestID = RequestID(123);
  subscribeUpdate.existingRequestID = RequestID(456);
  // Open-ended subscription
  subscribeUpdate.filter = LocationFilter::absoluteStart({0, 0});
  subscribeUpdate.priority = kDefaultPriority;
  // forward field intentionally left unset (std::nullopt)

  auto writeResult = writer.writeSubscribeUpdate(writeBuf, subscribeUpdate);
  EXPECT_TRUE(writeResult.hasValue()) << "Failed to write SUBSCRIBE_UPDATE";

  auto buffer = writeBuf.move();
  folly::io::Cursor cursor(buffer.get());

  // Skip frame type
  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  EXPECT_EQ(
      frameType->first, folly::to_underlying(FrameType::SUBSCRIBE_UPDATE));

  // Skip frame length
  size_t frameLength = cursor.readBE<uint16_t>();

  // Parse the SUBSCRIBE_UPDATE
  auto parseResult = parser.parseRequestUpdate(cursor, frameLength);
  EXPECT_TRUE(parseResult.hasValue()) << "Failed to parse SUBSCRIBE_UPDATE";

  EXPECT_EQ(parseResult->requestID.value, 123);
  EXPECT_EQ(parseResult->existingRequestID.value, 456);
  ASSERT_TRUE(parseResult->filter.has_value());
  EXPECT_EQ(parseResult->filter->absoluteStartLocation(), kLocationMin);
  EXPECT_TRUE(parseResult->filter->isOpenEnded());
  // An explicit priority (even the default) is serialized and round-trips.
  EXPECT_EQ(parseResult->priority, kDefaultPriority);
  // Verify forward field is NOT set (preserves existing state)
  EXPECT_FALSE(parseResult->forward.has_value());
}

// NEW_GROUP_REQUEST is read from the parsed message's params, so it has to
// appear there exactly once after a round trip.
TEST(MoQFramerTest, NewGroupRequestSurvivesParsing) {
  const auto kNewGroupRequest =
      folly::to_underlying(TrackRequestParamKey::NEW_GROUP_REQUEST);
  auto countNewGroupRequests = [&](const TrackRequestParameters& params) {
    return std::count_if(params.begin(), params.end(), [&](const auto& p) {
      return p.key == kNewGroupRequest;
    });
  };
  for (auto version : {kVersionDraft18, kVersionDraft22}) {
    SCOPED_TRACE(version);
    MoQFrameWriter writer;
    writer.initializeVersion(version);
    MoQFrameParser parser;
    parser.initializeVersion(version);
    folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

    auto subscribe =
        SubscribeRequest::make(FullTrackName{TrackNamespace({"ns"}), "track"});
    ASSERT_TRUE(
        subscribe.params.insertParam(Parameter(kNewGroupRequest, uint64_t(3)))
            .hasValue());
    ASSERT_TRUE(writer.writeSubscribeRequest(writeBuf, subscribe).hasValue());
    auto buf = writeBuf.move();
    folly::io::Cursor subscribeCursor(buf.get());
    ASSERT_TRUE(parser.decodeVarint(subscribeCursor).has_value());
    auto parsedSubscribe = parser.parseSubscribeRequest(
        subscribeCursor, subscribeCursor.readBE<uint16_t>());
    ASSERT_TRUE(parsedSubscribe.hasValue());
    EXPECT_EQ(
        getFirstIntParam(
            parsedSubscribe->params, TrackRequestParamKey::NEW_GROUP_REQUEST),
        3);
    EXPECT_EQ(countNewGroupRequests(parsedSubscribe->params), 1);

    RequestUpdate update;
    update.requestID = RequestID(2);
    update.forward = true;
    update.params.setMajorVersion(getDraftMajorVersion(version));
    ASSERT_TRUE(
        update.params.insertParam(Parameter(kNewGroupRequest, uint64_t(4)))
            .hasValue());
    ASSERT_TRUE(writer.writeSubscribeUpdate(writeBuf, update).hasValue());
    buf = writeBuf.move();
    folly::io::Cursor updateCursor(buf.get());
    ASSERT_TRUE(parser.decodeVarint(updateCursor).has_value());
    auto parsedUpdate = parser.parseRequestUpdate(
        updateCursor, updateCursor.readBE<uint16_t>());
    ASSERT_TRUE(parsedUpdate.hasValue());
    EXPECT_EQ(parsedUpdate->forward, true);
    EXPECT_EQ(
        getFirstIntParam(
            parsedUpdate->params, TrackRequestParamKey::NEW_GROUP_REQUEST),
        4);
    EXPECT_EQ(countNewGroupRequests(parsedUpdate->params), 1);
  }

  // Before draft 22, PUBLISH_OK carries it too. From draft 18, PUBLISH_OK is
  // sent as a REQUEST_OK.
  for (auto version : {kVersionDraft16, kVersionDraft18}) {
    SCOPED_TRACE(version);
    const auto majorVersion = getDraftMajorVersion(version);
    MoQFrameWriter writer;
    writer.initializeVersion(version);
    MoQFrameParser parser;
    parser.initializeVersion(version);
    PublishOk publishOk;
    publishOk.requestID = RequestID(1);
    publishOk.filter = LocationFilter::nextObject();
    publishOk.params.setMajorVersion(majorVersion);
    ASSERT_TRUE(
        publishOk.params.insertParam(Parameter(kNewGroupRequest, uint64_t(5)))
            .hasValue());
    folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
    ASSERT_TRUE(writer.writePublishOk(writeBuf, publishOk).hasValue());
    auto buf = writeBuf.move();
    folly::io::Cursor cursor(buf.get());
    ASSERT_TRUE(parser.decodeVarint(cursor).has_value());
    auto length = cursor.readBE<uint16_t>();
    folly::Expected<PublishOk, ErrorCode> parsedPublishOk =
        folly::makeUnexpected(ErrorCode::PARSE_UNDERFLOW);
    if (majorVersion >= 18) {
      auto requestOk =
          parser.parseRequestOk(cursor, length, FrameType::REQUEST_OK);
      ASSERT_TRUE(requestOk.hasValue());
      parsedPublishOk = requestOk->toPublishOk(majorVersion);
    } else {
      parsedPublishOk = parser.parsePublishOk(cursor, length);
    }
    ASSERT_TRUE(parsedPublishOk.hasValue());
    EXPECT_EQ(
        getFirstIntParam(
            parsedPublishOk->params, TrackRequestParamKey::NEW_GROUP_REQUEST),
        5);
    EXPECT_EQ(countNewGroupRequests(parsedPublishOk->params), 1);
  }
}

// From draft 18, NEW_GROUP_REQUEST on a frame that does not allow it is a
// protocol violation. The writer serializes SUBSCRIBE_OK params without
// checking them against the frame type, so params built for SUBSCRIBE carry it
// onto the wire.
TEST(MoQFramerTest, NewGroupRequestOnDisallowedFrameIsProtocolViolation) {
  for (auto version : {kVersionDraft18, kVersionDraft22}) {
    SCOPED_TRACE(version);
    MoQFrameWriter writer;
    writer.initializeVersion(version);
    MoQFrameParser parser;
    parser.initializeVersion(version);
    SubscribeOk subscribeOk;
    subscribeOk.requestID = RequestID(1);
    subscribeOk.trackAlias = TrackAlias(1);
    subscribeOk.params = TrackRequestParameters(FrameType::SUBSCRIBE);
    subscribeOk.params.setMajorVersion(getDraftMajorVersion(version));
    ASSERT_TRUE(
        subscribeOk.params
            .insertParam(Parameter(
                folly::to_underlying(TrackRequestParamKey::NEW_GROUP_REQUEST),
                uint64_t(3)))
            .hasValue());
    folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
    ASSERT_TRUE(writer.writeSubscribeOk(writeBuf, subscribeOk).hasValue());
    auto buf = writeBuf.move();
    folly::io::Cursor cursor(buf.get());
    ASSERT_TRUE(parser.decodeVarint(cursor).has_value());
    auto parsed = parser.parseSubscribeOk(cursor, cursor.readBE<uint16_t>());
    ASSERT_TRUE(parsed.hasError());
    EXPECT_EQ(parsed.error(), ErrorCode::PROTOCOL_VIOLATION);
  }
}

// The TRACK_NAMESPACE_PREFIX parameter carries a Track Namespace tuple (§2.4.1)
// in its value; encode and decode must round-trip (draft 18+).
TEST(MoQFramerTest, TrackNamespacePrefixParamRoundTrip) {
  const TrackNamespace prefix(std::vector<std::string>{"foo", "bar"});
  auto param =
      MoQFrameWriter::encodeTrackNamespacePrefixParam(prefix, kVersionDraft18);
  EXPECT_EQ(
      param.key,
      folly::to_underlying(TrackRequestParamKey::TRACK_NAMESPACE_PREFIX));

  auto decoded = MoQFrameParser::parseTrackNamespacePrefixParam(
      param.asString, kVersionDraft18);
  ASSERT_TRUE(decoded.hasValue());
  EXPECT_EQ(*decoded, prefix);
}

// Draft 22 makes Track Namespace its own value encoding, so the prefix goes on
// the wire as the bare tuple. Drafts 18-21 keep a length in front of it, which
// peers on those drafts expect.
TEST(MoQFramerTest, TrackNamespacePrefixParamWireFormat) {
  const TrackNamespace prefix(std::vector<std::string>{"foo", "bar"});
  const std::vector<uint8_t> tuple{
      0x02, 0x03, 'f', 'o', 'o', 0x03, 'b', 'a', 'r'};
  for (auto version : {kVersionDraft18, kVersionDraft22}) {
    SCOPED_TRACE(version);
    MoQFrameWriter writer;
    writer.initializeVersion(version);
    MoQFrameParser parser;
    parser.initializeVersion(version);

    RequestUpdate update;
    update.requestID = RequestID(4);
    update.params.setMajorVersion(getDraftMajorVersion(version));
    ASSERT_TRUE(update.params
                    .insertParam(
                        MoQFrameWriter::encodeTrackNamespacePrefixParam(
                            prefix, version))
                    .hasValue());
    folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
    ASSERT_TRUE(writer.writeSubscribeUpdate(writeBuf, update).hasValue());
    auto buf = writeBuf.move();
    buf->coalesce();

    // The prefix is the only parameter, so it ends the message.
    std::vector<uint8_t> expectedParam{0x34};
    if (getDraftMajorVersion(version) < 22) {
      expectedParam.push_back(tuple.size());
    }
    expectedParam.insert(expectedParam.end(), tuple.begin(), tuple.end());
    std::vector<uint8_t> wire(buf->data(), buf->data() + buf->length());
    ASSERT_GE(wire.size(), expectedParam.size());
    EXPECT_EQ(
        std::vector<uint8_t>(wire.end() - expectedParam.size(), wire.end()),
        expectedParam);

    folly::io::Cursor cursor(buf.get());
    ASSERT_TRUE(parser.decodeVarint(cursor).has_value());
    auto parsed = parser.parseRequestUpdate(cursor, cursor.readBE<uint16_t>());
    ASSERT_TRUE(parsed.hasValue());
    auto decoded =
        MoQFrameParser::findTrackNamespacePrefixParam(parsed->params, version);
    ASSERT_TRUE(decoded.hasValue());
    ASSERT_TRUE(decoded->has_value());
    EXPECT_EQ(**decoded, prefix);
  }
}

// A value that is not a valid Track Namespace tuple must fail to decode (here
// the tuple claims 5 elements but carries no element data).
TEST(MoQFramerTest, TrackNamespacePrefixParamMalformed) {
  auto decoded = MoQFrameParser::parseTrackNamespacePrefixParam(
      std::string("\x05", 1), kVersionDraft18);
  EXPECT_TRUE(decoded.hasError());
}

namespace {
// Writes a draft-18 REQUEST_UPDATE carrying `prefixParam` and parses it back.
folly::Expected<RequestUpdate, ErrorCode> roundTripRequestUpdateWithPrefixParam(
    Parameter prefixParam) {
  MoQFrameWriter writer;
  writer.initializeVersion(kVersionDraft18);
  MoQFrameParser parser;
  parser.initializeVersion(kVersionDraft18);

  RequestUpdate update;
  update.requestID = RequestID(4);
  update.params.setMajorVersion(getDraftMajorVersion(kVersionDraft18));
  update.params.insertParam(std::move(prefixParam));

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  auto writeResult = writer.writeSubscribeUpdate(writeBuf, update);
  EXPECT_TRUE(writeResult.hasValue()) << "Failed to write REQUEST_UPDATE";

  auto buffer = writeBuf.move();
  folly::io::Cursor cursor(buffer.get());
  quic::follyutils::decodeQuicInteger(cursor); // frame type
  size_t frameLength = cursor.readBE<uint16_t>();
  return parser.parseRequestUpdate(cursor, frameLength);
}
} // namespace

// The prefix tuple is validated while parsing REQUEST_UPDATE, so a malformed
// one is a protocol violation the session acts on, not something each consumer
// of the parameter has to detect for itself.
TEST(MoQFramerTest, RequestUpdateMalformedPrefixParamIsProtocolViolation) {
  Parameter bad;
  bad.key = folly::to_underlying(TrackRequestParamKey::TRACK_NAMESPACE_PREFIX);
  bad.asString = std::string("\x05", 1); // claims 5 elements, carries none

  auto parsed = roundTripRequestUpdateWithPrefixParam(std::move(bad));
  ASSERT_TRUE(parsed.hasError());
  EXPECT_EQ(parsed.error(), ErrorCode::PROTOCOL_VIOLATION);
}

TEST(MoQFramerTest, RequestUpdateWellFormedPrefixParamParses) {
  const TrackNamespace prefix(std::vector<std::string>{"foo", "bar"});
  auto parsed = roundTripRequestUpdateWithPrefixParam(
      MoQFrameWriter::encodeTrackNamespacePrefixParam(prefix, kVersionDraft18));
  ASSERT_TRUE(parsed.hasValue());
  EXPECT_EQ(parsed->requestID.value, 4);

  // Validating must not consume the parameter: the relay still decodes it.
  auto decoded = MoQFrameParser::findTrackNamespacePrefixParam(
      parsed->params, kVersionDraft18);
  ASSERT_TRUE(decoded.hasValue());
  ASSERT_TRUE(decoded.value().has_value());
  EXPECT_EQ(*decoded.value(), prefix);
}

TEST_P(MoQFramerTest, OddExtensionLengthVarintBoundary) {
  // This verifies that for odd-type extensions (length-prefixed), the length
  // varint size is computed from the extension payload length, not from
  // ext.intValue. Using ext.intValue (typically 0) leads to an incorrect
  // extension block length when the payload length crosses the QUIC varint
  // boundary (e.g., 64 -> 2-byte varint).
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  // Build an object with a single odd-type extension whose payload is 64 bytes
  // so its varint length takes 2 bytes.
  ObjectHeader obj(2, 3, 4, 5);
  std::string payload(64, 'x');
  std::vector<Extension> exts;
  exts.emplace_back(13, folly::IOBuf::copyBuffer(payload)); // odd type (13)
  obj.extensions.insertMutableExtensions(exts);

  // Write subgroup header (includeExtensions=true) and the stream object
  auto res = writer_.writeSubgroupHeader(
      writeBuf, TrackAlias(1), obj, SubgroupOptions{.hasExtensions = true});
  EXPECT_TRUE(res.hasValue());
  res = writer_.writeStreamObject(
      writeBuf, StreamType::SUBGROUP_HEADER_SG_EXT, obj, nullptr);
  EXPECT_TRUE(res.hasValue());

  // Parse and validate
  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  auto streamType = getSubgroupStreamType(
      GetParam(), SubgroupIDFormat::Present, true, /*endOfGroup=*/false);
  EXPECT_EQ(parseStreamType(cursor), streamType);
  auto sgOptions = getSubgroupOptions(GetParam(), streamType);
  auto hdrRes =
      parser_.parseSubgroupHeader(cursor, cursor.totalLength(), sgOptions);
  EXPECT_TRUE(hdrRes.hasValue());
  auto objRes = parser_.parseSubgroupObjectHeader(
      cursor, cursor.totalLength(), hdrRes->value.objectHeader, sgOptions);
  EXPECT_TRUE(objRes.hasValue());
  ASSERT_EQ(objRes->value.extensions.size(), 1);
  EXPECT_TRUE(objRes->value.extensions.getMutableExtensions()[0].isOddType());
  EXPECT_EQ(objRes->value.extensions.getMutableExtensions()[0].type, 13);
  EXPECT_EQ(
      objRes->value.extensions.getMutableExtensions()[0]
          .arrayValue->computeChainDataLength(),
      64);
}

TEST_P(MoQFramerTest, SubscribeRequestEncodeDecode) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  // Build a SubscribeRequest with non-default locType/start/endGroup
  FullTrackName ftn{TrackNamespace({"ns"}), "track"};
  AbsoluteLocation startLoc{10, 20};
  auto req = SubscribeRequest::make(
      ftn,
      /*priority*/ 7,
      /*groupOrder*/ GroupOrder::NewestFirst,
      /*forward*/ false,
      /*locType*/ LocationType::AbsoluteRange,
      /*start*/ std::make_optional(startLoc),
      /*endGroup*/ 30,
      /*params*/ {});

  auto writeRes = writer_.writeSubscribeRequest(writeBuf, req);
  EXPECT_TRUE(writeRes.hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());

  // Verify frame type
  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::SUBSCRIBE));
  auto parseRes = parser_.parseSubscribeRequest(cursor, frameLength(cursor));
  EXPECT_TRUE(parseRes.hasValue());

  // Check that parsed SubscribeRequest matches the original
  EXPECT_EQ(
      parseRes->fullTrackName.trackNamespace.size(),
      req.fullTrackName.trackNamespace.size());
  if (!req.fullTrackName.trackNamespace.empty()) {
    EXPECT_EQ(
        parseRes->fullTrackName.trackNamespace[0],
        req.fullTrackName.trackNamespace[0]);
  }
  EXPECT_EQ(parseRes->fullTrackName.trackName, req.fullTrackName.trackName);
  EXPECT_EQ(parseRes->priority, req.priority);
  EXPECT_EQ(parseRes->groupOrder, req.groupOrder);
  EXPECT_EQ(parseRes->forward, req.forward);
  EXPECT_EQ(parseRes->filter, req.filter);
  EXPECT_EQ(parseRes->params.size(), req.params.size());
}

TEST_P(MoQFramerTest, ParseSubscriptionFilterLargestGroup) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  // Build a SubscribeRequest with LargestGroup location type
  FullTrackName ftn{TrackNamespace({"ns"}), "track"};
  auto req = SubscribeRequest::make(
      ftn,
      /*priority*/ kDefaultPriority,
      /*groupOrder*/ std::nullopt,
      /*forward*/ true,
      /*locType*/ LocationType::LargestGroup,
      /*start*/ std::nullopt,
      /*endGroup*/ 0,
      /*params*/ {});

  auto writeRes = writer_.writeSubscribeRequest(writeBuf, req);
  EXPECT_TRUE(writeRes.hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());

  // Verify frame type and parse
  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::SUBSCRIBE));
  auto parseRes = parser_.parseSubscribeRequest(cursor, frameLength(cursor));
  EXPECT_TRUE(parseRes.hasValue());

  // Check that parsed SubscribeRequest matches the original
  EXPECT_EQ(parseRes->filter, LocationFilter::relativeStart(1));
}

namespace {

// Encode a SubscribeRequest with AbsoluteRange and return the serialized bytes
// produced by writeSubscribeRequest at the given draft version.
std::unique_ptr<folly::IOBuf> writeAbsoluteRangeSubscribe(
    uint64_t version,
    AbsoluteLocation start,
    uint64_t endGroup) {
  MoQFrameWriter writer;
  writer.initializeVersion(version);
  folly::IOBufQueue buf{folly::IOBufQueue::cacheChainLength()};
  auto req = SubscribeRequest::make(
      FullTrackName{TrackNamespace({"ns"}), "track"},
      /*priority*/ kDefaultPriority,
      /*groupOrder*/ std::nullopt,
      /*forward*/ true,
      /*locType*/ LocationType::AbsoluteRange,
      /*start*/ std::make_optional(start),
      /*endGroup*/ endGroup,
      /*params*/ {});
  CHECK(writer.writeSubscribeRequest(buf, req).hasValue());
  return buf.move();
}

} // namespace

// Draft-18 encodes EndGroup as a delta from StartLocation.group. Verify the
// wire encoding differs from earlier drafts by exactly that delta and that
// round-tripping recovers the absolute endGroup.
TEST(MoQFramerSubscriptionFilter, EndGroupDeltaV18) {
  constexpr AbsoluteLocation kStart{10, 20};
  constexpr uint64_t kEndGroup = 30;
  constexpr uint64_t kDelta = kEndGroup - kStart.group;

  auto v17Bytes =
      writeAbsoluteRangeSubscribe(kVersionDraft17, kStart, kEndGroup);
  auto v18Bytes =
      writeAbsoluteRangeSubscribe(kVersionDraft18, kStart, kEndGroup);

  // Both versions encode EndGroup with a 1-byte varint here (values < 64), so
  // the encoded frames must differ in length by zero but in the EndGroup byte
  // by exactly (kEndGroup - kDelta). Confirm by parsing the v18 frame with the
  // matching parser and seeing the absolute value emerge.
  MoQFrameParser parser;
  parser.initializeVersion(kVersionDraft18);
  MoQTokenCache tokenCache;
  parser.setTokenCache(&tokenCache);

  folly::io::Cursor cursor(v18Bytes.get());
  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  ASSERT_TRUE(frameType.has_value());
  ASSERT_EQ(frameType->first, folly::to_underlying(FrameType::SUBSCRIBE));
  auto frameLen = cursor.readBE<uint16_t>();
  auto parseRes = parser.parseSubscribeRequest(cursor, frameLen);
  ASSERT_TRUE(parseRes.hasValue());
  EXPECT_EQ(parseRes->filter, LocationFilter::range(kStart, kEndGroup));

  // The v17 and v18 frames must differ only by the EndGroup byte: v17 carries
  // the absolute value while v18 carries the delta.
  ASSERT_EQ(
      v17Bytes->computeChainDataLength(), v18Bytes->computeChainDataLength());
  std::string v17Str = v17Bytes->moveToFbString().toStdString();
  std::string v18Str = v18Bytes->moveToFbString().toStdString();
  size_t diffCount = 0;
  size_t diffIdx = 0;
  for (size_t i = 0; i < v17Str.size(); ++i) {
    if (v17Str[i] != v18Str[i]) {
      ++diffCount;
      diffIdx = i;
    }
  }
  ASSERT_EQ(diffCount, 1u);
  EXPECT_EQ(static_cast<uint8_t>(v17Str[diffIdx]), kEndGroup);
  EXPECT_EQ(static_cast<uint8_t>(v18Str[diffIdx]), kDelta);
}

// The draft 18 End Group is inclusive, so a range through group 0 goes on the
// wire as End Group 0 and does not reach into group 1.
TEST(MoQFramerSubscriptionFilter, EndGroupZeroV18) {
  const auto filter = LocationFilter::range(AbsoluteLocation{0, 0}, 0);
  EXPECT_EQ(toSubscriptionFilter(filter).endGroup, 0);

  auto bytes = writeAbsoluteRangeSubscribe(kVersionDraft18, {0, 0}, 0);
  MoQFrameParser parser;
  parser.initializeVersion(kVersionDraft18);
  MoQTokenCache tokenCache;
  parser.setTokenCache(&tokenCache);
  folly::io::Cursor cursor(bytes.get());
  ASSERT_TRUE(quic::follyutils::decodeQuicInteger(cursor).has_value());
  auto parsed = parser.parseSubscribeRequest(cursor, cursor.readBE<uint16_t>());
  ASSERT_TRUE(parsed.hasValue());
  EXPECT_EQ(parsed->filter, filter);
  EXPECT_EQ(parsed->filter.resolve(std::nullopt, false).end.group, 0);
}

// A REQUEST_UPDATE range keeps its end group across every legacy encoding.
TEST(MoQFramerSubscriptionFilter, RequestUpdateEndGroupRoundTripLegacy) {
  const auto filter = LocationFilter::range(AbsoluteLocation{5, 0}, 7);
  for (auto version : {kVersionDraft16, kVersionDraft18}) {
    SCOPED_TRACE(version);
    MoQFrameWriter writer;
    writer.initializeVersion(version);
    MoQFrameParser parser;
    parser.initializeVersion(version);
    MoQTokenCache tokenCache;
    parser.setTokenCache(&tokenCache);

    SubscribeUpdate update;
    update.requestID = RequestID(2);
    update.existingRequestID = RequestID(1);
    update.filter = filter;
    update.priority = kDefaultPriority;
    update.forward = true;
    folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
    ASSERT_TRUE(writer.writeSubscribeUpdate(writeBuf, update).hasValue());

    auto buffer = writeBuf.move();
    folly::io::Cursor cursor(buffer.get());
    ASSERT_TRUE(quic::follyutils::decodeQuicInteger(cursor).has_value());
    auto parsed = parser.parseRequestUpdate(cursor, cursor.readBE<uint16_t>());
    ASSERT_TRUE(parsed.hasValue());
    EXPECT_EQ(parsed->filter, filter);
  }
}

// Every Location Filter form must survive a draft-22 SUBSCRIBE round trip.
TEST(MoQFramerLocationFilter, SubscribeRoundTripV22) {
  const std::vector<LocationFilter> filters{
      LocationFilter::none(),
      LocationFilter::relativeStart(0),
      LocationFilter::relativeStart(1),
      LocationFilter::relativeStart(7),
      LocationFilter::nextObject(),
      LocationFilter::absoluteStart({10, 20}),
      LocationFilter::range({10, 20}, 30),
      LocationFilter::range({10, 20}, {30, 4})};

  MoQFrameWriter writer;
  writer.initializeVersion(kVersionDraft22);
  MoQFrameParser parser;
  parser.initializeVersion(kVersionDraft22);
  MoQTokenCache tokenCache;
  parser.setTokenCache(&tokenCache);

  for (const auto& filter : filters) {
    SCOPED_TRACE(filter.describe());
    auto req = SubscribeRequest::make(
        FullTrackName{TrackNamespace({"ns"}), "track"},
        kDefaultPriority,
        std::nullopt,
        /*forward=*/true,
        filter);

    folly::IOBufQueue buf{folly::IOBufQueue::cacheChainLength()};
    ASSERT_TRUE(writer.writeSubscribeRequest(buf, req).hasValue());
    auto bytes = buf.move();

    folly::io::Cursor cursor(bytes.get());
    auto frameType = quic::follyutils::decodeQuicInteger(cursor);
    ASSERT_TRUE(frameType.has_value());
    ASSERT_EQ(frameType->first, folly::to_underlying(FrameType::SUBSCRIBE));
    auto frameLen = cursor.readBE<uint16_t>();
    auto parseRes = parser.parseSubscribeRequest(cursor, frameLen);
    ASSERT_TRUE(parseRes.hasValue());
    EXPECT_EQ(parseRes->filter, filter);
  }
}

namespace {
// A draft 22 SUBSCRIBE with one request-specific parameter, whose raw value
// is supplied verbatim.
std::unique_ptr<folly::IOBuf> subscribeWithRawParam(
    TrackRequestParamKey key,
    const std::string& value) {
  folly::IOBufQueue body{folly::IOBufQueue::cacheChainLength()};
  writeVarintTo(body, 7); // Request ID
  writeVarintTo(body, 1); // Track Namespace, one element
  writeVarintTo(body, 2);
  body.append(folly::IOBuf::copyBuffer("ns"));
  writeVarintTo(body, 5); // Track Name
  body.append(folly::IOBuf::copyBuffer("track"));
  writeVarintTo(body, 1); // one parameter
  // The first key is a delta from zero, so it goes out as its own value.
  writeVarintTo(body, folly::to_underlying(key));
  // A Location Filter has no length; its type decides how many fields follow.
  if (key != TrackRequestParamKey::LOCATION_FILTER) {
    writeVarintTo(body, value.size());
  }
  body.append(folly::IOBuf::copyBuffer(value));
  return body.move();
}

folly::Expected<SubscribeRequest, ErrorCode> parseSubscribeBody(
    const std::unique_ptr<folly::IOBuf>& bytes,
    uint64_t version = kVersionDraft22) {
  MoQFrameParser parser;
  parser.initializeVersion(version);
  MoQTokenCache tokenCache;
  parser.setTokenCache(&tokenCache);
  folly::io::Cursor cursor(bytes.get());
  return parser.parseSubscribeRequest(cursor, bytes->computeChainDataLength());
}

ErrorCode parseSubscribeBodyError(const std::unique_ptr<folly::IOBuf>& bytes) {
  auto res = parseSubscribeBody(bytes);
  EXPECT_TRUE(res.hasError());
  return res.hasError() ? res.error() : ErrorCode::NO_ERROR;
}
} // namespace

// The nested block has its own allowlist, narrower than the message's.
TEST(MoQFramerFillParameters, DisallowedNestedTypeIsAViolation) {
  // FORWARD is a legal SUBSCRIBE parameter but has no meaning inside a fill.
  const std::string nested{
      '\x01', // one parameter
      static_cast<char>(folly::to_underlying(TrackRequestParamKey::FORWARD))};
  EXPECT_EQ(
      parseSubscribeBodyError(
          subscribeWithRawParam(TrackRequestParamKey::FILL_PARAMETERS, nested)),
      ErrorCode::PROTOCOL_VIOLATION);
}

// Range Filters are rejected inside FILL_PARAMETERS, as at the top level,
// until moxygen implements them.
TEST(MoQFramerFillParameters, RangeFilterIsAViolation) {
  // One parameter: type 0x25 (a Range Filter) with an empty value.
  const std::string nested("\x01\x25\x00", 3);
  EXPECT_EQ(
      parseSubscribeBodyError(
          subscribeWithRawParam(TrackRequestParamKey::FILL_PARAMETERS, nested)),
      ErrorCode::PROTOCOL_VIOLATION);
}

TEST(MoQFramerLocationFilter, UndefinedTypeIsAViolation) {
  EXPECT_EQ(
      parseSubscribeBodyError(subscribeWithRawParam(
          TrackRequestParamKey::LOCATION_FILTER, std::string("\x06", 1))),
      ErrorCode::PROTOCOL_VIOLATION);
}

TEST(MoQFramerLocationFilter, MissingFieldIsAnError) {
  EXPECT_EQ(
      parseSubscribeBodyError(subscribeWithRawParam(
          TrackRequestParamKey::LOCATION_FILTER, std::string("\x02\x01", 2))),
      ErrorCode::PARSE_UNDERFLOW);
}

TEST(MoQFramerLocationFilter, ParsesTypedForm) {
  const std::vector<std::pair<std::string, LocationFilter>> cases{
      {std::string("\x00", 1), LocationFilter::none()},
      {std::string("\x01\x03", 2), LocationFilter::relativeStart(3)},
      {std::string("\x02\x0a\x14", 3), LocationFilter::absoluteStart({10, 20})},
      {std::string("\x03\x0a\x14\x05", 4), LocationFilter::range({10, 20}, 15)},
      {std::string("\x04\x0a\x14\x05\x02", 5),
       LocationFilter::range({10, 20}, {15, 2})},
      {std::string("\x05", 1), LocationFilter::nextObject()}};
  for (const auto& [wire, expected] : cases) {
    SCOPED_TRACE(expected.describe());
    auto res = parseSubscribeBody(
        subscribeWithRawParam(TrackRequestParamKey::LOCATION_FILTER, wire));
    ASSERT_TRUE(res.hasValue());
    EXPECT_EQ(res->filter, expected);
  }
}

// Type 0x02 with two zero fields starts at {0,0}; only type 0x05 means Next
// Object.
TEST(MoQFramerLocationFilter, TwoZeroFieldsAreNotNextObject) {
  auto res = parseSubscribeBody(subscribeWithRawParam(
      TrackRequestParamKey::LOCATION_FILTER, std::string("\x02\x00\x00", 3)));
  ASSERT_TRUE(res.hasValue());
  EXPECT_NE(res->filter, LocationFilter::nextObject());
  EXPECT_EQ(res->filter.absoluteStartLocation(), kLocationMin);
}

namespace {
std::unique_ptr<folly::IOBuf> writeFillSubscribe(
    MoQFrameWriter& writer,
    const FillParameters& fill,
    LocationFilter filter = LocationFilter::nextObject()) {
  auto req = SubscribeRequest::make(
      FullTrackName{TrackNamespace({"ns"}), "track"},
      kDefaultPriority,
      std::nullopt,
      /*forward=*/true,
      filter);
  req.fill = fill;
  folly::IOBufQueue buf{folly::IOBufQueue::cacheChainLength()};
  EXPECT_TRUE(writer.writeSubscribeRequest(buf, req).hasValue());
  return buf.move();
}

folly::Expected<SubscribeRequest, ErrorCode> parseSubscribeFrame(
    MoQFrameParser& parser,
    const std::unique_ptr<folly::IOBuf>& bytes) {
  folly::io::Cursor cursor(bytes.get());
  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  EXPECT_TRUE(frameType.has_value());
  auto frameLen = cursor.readBE<uint16_t>();
  return parser.parseSubscribeRequest(cursor, frameLen);
}
} // namespace

TEST(MoQFramerFillParameters, SubscribeRoundTripV22) {
  MoQFrameWriter writer;
  writer.initializeVersion(kVersionDraft22);
  MoQFrameParser parser;
  parser.initializeVersion(kVersionDraft22);
  MoQTokenCache tokenCache;
  parser.setTokenCache(&tokenCache);

  const std::vector<FillParameters> fills{
      // Presence alone requests a fill; every member may be absent.
      FillParameters{},
      FillParameters{LocationFilter::relativeStart(3), {}, {}, {}},
      FillParameters{LocationFilter::none(), {}, {}, {}},
      FillParameters{
          LocationFilter::range({1, 2}, {3, 4}),
          uint8_t{7},
          GroupOrder::NewestFirst,
          std::chrono::milliseconds(250)},
      FillParameters{{}, uint8_t{200}, {}, {}},
      FillParameters{{}, {}, GroupOrder::OldestFirst, {}},
      FillParameters{{}, {}, {}, std::chrono::milliseconds(0)}};

  for (const auto& fill : fills) {
    auto bytes = writeFillSubscribe(writer, fill);
    auto parseRes = parseSubscribeFrame(parser, bytes);
    ASSERT_TRUE(parseRes.hasValue());
    ASSERT_TRUE(parseRes->fill.has_value());
    EXPECT_EQ(*parseRes->fill, fill);
  }
}

TEST(MoQFramerFillParameters, InvalidGroupOrderIsAViolation) {
  MoQFrameWriter writer;
  writer.initializeVersion(kVersionDraft22);
  MoQFrameParser parser;
  parser.initializeVersion(kVersionDraft22);
  MoQTokenCache tokenCache;
  parser.setTokenCache(&tokenCache);

  auto bytes = writeFillSubscribe(
      writer, FillParameters{{}, {}, static_cast<GroupOrder>(3), {}});
  auto parseRes = parseSubscribeFrame(parser, bytes);

  ASSERT_TRUE(parseRes.hasError());
  EXPECT_EQ(parseRes.error(), ErrorCode::PROTOCOL_VIOLATION);
}

// A type may appear both in the message and inside FILL_PARAMETERS.
TEST(MoQFramerFillParameters, NestedAndOuterFilterAreIndependent) {
  MoQFrameWriter writer;
  writer.initializeVersion(kVersionDraft22);
  MoQFrameParser parser;
  parser.initializeVersion(kVersionDraft22);
  MoQTokenCache tokenCache;
  parser.setTokenCache(&tokenCache);

  FillParameters fill;
  fill.locationFilter = LocationFilter::relativeStart(4);
  auto bytes =
      writeFillSubscribe(writer, fill, LocationFilter::absoluteStart({9, 9}));

  auto parseRes = parseSubscribeFrame(parser, bytes);
  ASSERT_TRUE(parseRes.hasValue());
  EXPECT_EQ(parseRes->filter, LocationFilter::absoluteStart({9, 9}));
  ASSERT_TRUE(parseRes->fill.has_value());
  EXPECT_EQ(parseRes->fill->locationFilter, LocationFilter::relativeStart(4));
}

// A subscription without FILL_PARAMETERS does not request a fill.
TEST(MoQFramerFillParameters, AbsentWhenNotRequested) {
  MoQFrameWriter writer;
  writer.initializeVersion(kVersionDraft22);
  MoQFrameParser parser;
  parser.initializeVersion(kVersionDraft22);
  MoQTokenCache tokenCache;
  parser.setTokenCache(&tokenCache);

  auto req =
      SubscribeRequest::make(FullTrackName{TrackNamespace({"ns"}), "track"});
  folly::IOBufQueue buf{folly::IOBufQueue::cacheChainLength()};
  ASSERT_TRUE(writer.writeSubscribeRequest(buf, req).hasValue());
  auto bytes = buf.move();

  auto parseRes = parseSubscribeFrame(parser, bytes);
  ASSERT_TRUE(parseRes.hasValue());
  EXPECT_FALSE(parseRes->fill.has_value());
}

// Length 4, one parameter: a LOCATION_FILTER of one group back.
TEST(MoQFramerFillParameters, ParsesLengthAndCount) {
  const std::string nested("\x01\x21\x01\x01", 4);
  auto parseRes = parseSubscribeBody(
      subscribeWithRawParam(TrackRequestParamKey::FILL_PARAMETERS, nested));
  ASSERT_TRUE(parseRes.hasValue());
  ASSERT_TRUE(parseRes->fill.has_value());
  EXPECT_EQ(parseRes->fill->locationFilter, LocationFilter::relativeStart(1));
}

// The count and the length must agree.
TEST(MoQFramerFillParameters, CountLengthMismatchIsAnError) {
  // Count 1, then two parameters' worth of bytes.
  const std::string extra("\x01\x20\xff\x02\x01", 5);
  EXPECT_EQ(
      parseSubscribeBodyError(
          subscribeWithRawParam(TrackRequestParamKey::FILL_PARAMETERS, extra)),
      ErrorCode::PROTOCOL_VIOLATION);
  // Count 2, but only one parameter's bytes.
  const std::string missing("\x02\x20\xff", 3);
  EXPECT_NE(
      parseSubscribeBodyError(subscribeWithRawParam(
          TrackRequestParamKey::FILL_PARAMETERS, missing)),
      ErrorCode::NO_ERROR);
}

// FILL_PARAMETERS below draft 22 is a protocol violation.
TEST(MoQFramerFillParameters, RejectedBelowV22) {
  // A nested LOCATION_FILTER of one group back.
  const std::string nested("\x01\x21\x01\x01", 4);
  auto parseRes = parseSubscribeBody(
      subscribeWithRawParam(TrackRequestParamKey::FILL_PARAMETERS, nested),
      kVersionDraft18);
  ASSERT_TRUE(parseRes.hasError());
  EXPECT_EQ(parseRes.error(), ErrorCode::PROTOCOL_VIOLATION);
}

// FILL_PARAMETERS on any message but SUBSCRIBE or REQUEST_UPDATE is a
// protocol violation.
TEST(MoQFramerLocationFilter, FillParametersOnFetchIsAViolation) {
  folly::IOBufQueue body{folly::IOBufQueue::cacheChainLength()};
  writeVarintTo(body, 7); // Request ID
  writeVarintTo(body, 1); // Track Namespace, one element
  writeVarintTo(body, 2);
  body.append(folly::IOBuf::copyBuffer("ns"));
  writeVarintTo(body, 5); // Track Name
  body.append(folly::IOBuf::copyBuffer("track"));
  writeVarintTo(body, 1); // one parameter
  writeVarintTo(
      body, folly::to_underlying(TrackRequestParamKey::FILL_PARAMETERS));
  writeVarintTo(body, 1); // FILL_PARAMETERS value: length 1,
  writeVarintTo(body, 0); // holding a count of zero

  auto bytes = body.move();
  MoQFrameParser parser;
  parser.initializeVersion(kVersionDraft22);
  MoQTokenCache tokenCache;
  parser.setTokenCache(&tokenCache);

  folly::io::Cursor cursor(bytes.get());
  auto res = parser.parseFetch(cursor, bytes->computeChainDataLength());
  ASSERT_TRUE(res.hasError());
  EXPECT_EQ(res.error(), ErrorCode::PROTOCOL_VIOLATION);
}

// Draft 22 carries the FETCH range in LOCATION_FILTER.
TEST(MoQFramerLocationFilter, StandaloneFetchRangeRoundTripV22) {
  MoQFrameWriter writer;
  writer.initializeVersion(kVersionDraft22);
  MoQFrameParser parser;
  parser.initializeVersion(kVersionDraft22);
  MoQTokenCache tokenCache;
  parser.setTokenCache(&tokenCache);

  Fetch fetch(
      RequestID(1),
      FullTrackName{TrackNamespace({"ns"}), "track"},
      AbsoluteLocation{7, 1},
      AbsoluteLocation{10, 5});

  folly::IOBufQueue buf{folly::IOBufQueue::cacheChainLength()};
  ASSERT_TRUE(writer.writeFetch(buf, fetch).hasValue());
  auto bytes = buf.move();

  folly::io::Cursor cursor(bytes.get());
  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  ASSERT_TRUE(frameType.has_value());
  ASSERT_EQ(frameType->first, folly::to_underlying(FrameType::FETCH));
  auto frameLen = cursor.readBE<uint16_t>();
  auto parseRes = parser.parseFetch(cursor, frameLen);
  ASSERT_TRUE(parseRes.hasValue());

  auto [standalone, joining] = fetchType(*parseRes);
  ASSERT_NE(standalone, nullptr);
  EXPECT_EQ(standalone->start, (AbsoluteLocation{7, 1}));
  EXPECT_EQ(standalone->end, (AbsoluteLocation{10, 5}));
}

// Regression: pre-v18 drafts must continue to treat EndGroup as absolute.
TEST(MoQFramerSubscriptionFilter, EndGroupAbsoluteV17Roundtrip) {
  constexpr AbsoluteLocation kStart{10, 20};
  constexpr uint64_t kEndGroup = 30;

  auto bytes = writeAbsoluteRangeSubscribe(kVersionDraft17, kStart, kEndGroup);

  MoQFrameParser parser;
  parser.initializeVersion(kVersionDraft17);
  MoQTokenCache tokenCache;
  parser.setTokenCache(&tokenCache);

  folly::io::Cursor cursor(bytes.get());
  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  ASSERT_TRUE(frameType.has_value());
  ASSERT_EQ(frameType->first, folly::to_underlying(FrameType::SUBSCRIBE));
  auto frameLen = cursor.readBE<uint16_t>();
  auto parseRes = parser.parseSubscribeRequest(cursor, frameLen);
  ASSERT_TRUE(parseRes.hasValue());
  EXPECT_EQ(parseRes->filter.legacyEndGroup(), kEndGroup);
}

// A v18 peer that sends an EndGroup delta whose absolute value would exceed
// kEightByteLimit (the MoQ varint range) must trigger a protocol violation,
// matching the spec text "Close session when delta encoding wraps".
TEST(MoQFramerSubscriptionFilter, EndGroupDeltaOverflowRejectedV18) {
  // Use the v17 writer (absolute encoding) to plant the wire endGroup = max
  // alongside start.group = 1, so the v18 parser will compute
  // 1 + kEightByteLimit and overflow.
  auto bytes = writeAbsoluteRangeSubscribe(
      kVersionDraft17, AbsoluteLocation{1, 0}, kEightByteLimit);

  MoQFrameParser parser;
  parser.initializeVersion(kVersionDraft18);
  MoQTokenCache tokenCache;
  parser.setTokenCache(&tokenCache);

  folly::io::Cursor cursor(bytes.get());
  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  ASSERT_TRUE(frameType.has_value());
  ASSERT_EQ(frameType->first, folly::to_underlying(FrameType::SUBSCRIBE));
  auto frameLen = cursor.readBE<uint16_t>();
  auto parseRes = parser.parseSubscribeRequest(cursor, frameLen);
  ASSERT_TRUE(parseRes.hasError());
  EXPECT_EQ(parseRes.error(), ErrorCode::PROTOCOL_VIOLATION);
}

INSTANTIATE_TEST_SUITE_P(
    MoQFramerTest,
    MoQFramerTest,
    ::testing::Values(kVersionDraft16, kVersionDraft18, kVersionDraft22),
    moxygen::test::versionName);

INSTANTIATE_TEST_SUITE_P(
    MoQFramerAuthTest,
    MoQFramerAuthTest,
    ::testing::Values(kVersionDraft16, kVersionDraft18, kVersionDraft22),
    moxygen::test::versionName);

TEST(MoQFramerTestUtils, DraftMajorVersion) {
  EXPECT_EQ(getDraftMajorVersion(0xff080001), 0x8);
  EXPECT_EQ(getDraftMajorVersion(0xffff0001), 0xff);
  EXPECT_EQ(getDraftMajorVersion(0xff000008), 0x8);
  EXPECT_EQ(getDraftMajorVersion(0xff00ffff), 0xffff);
}

TEST(MoQFramerTestUtils, GetVersionFromAlpn) {
  auto draft16Meta = getVersionFromAlpn("moqt-16-meta-00");
  ASSERT_TRUE(draft16Meta.has_value());
  EXPECT_EQ(*draft16Meta, 0xff000010);

  EXPECT_EQ(getVersionFromAlpn("moqt-16"), kVersionDraft16);
  EXPECT_EQ(getVersionFromAlpn("moqt-18"), kVersionDraft18);
  EXPECT_EQ(getVersionFromAlpn("moqt-18-meta-00"), kVersionDraft18);
  EXPECT_EQ(getVersionFromAlpn("moqt-22"), kVersionDraft22);
  EXPECT_FALSE(getVersionFromAlpn("moqt-17").has_value());

  auto invalidAlpn1 = getVersionFromAlpn("h3");
  EXPECT_FALSE(invalidAlpn1.has_value());

  auto invalidAlpn2 = getVersionFromAlpn("moqt-");
  EXPECT_FALSE(invalidAlpn2.has_value());

  auto invalidAlpn3 = getVersionFromAlpn("moqt-abc");
  EXPECT_FALSE(invalidAlpn3.has_value());

  auto emptyAlpn = getVersionFromAlpn("");
  EXPECT_FALSE(emptyAlpn.has_value());
}

TEST(MoQFramerTestUtils, GetAlpnFromVersion) {
  auto alpnDraft16 = getAlpnFromVersion(kVersionDraft16);
  ASSERT_TRUE(alpnDraft16.has_value());
  EXPECT_EQ(*alpnDraft16, kAlpnMoqtDraft16Latest);

  auto alpnDraft18 = getAlpnFromVersion(kVersionDraft18);
  ASSERT_TRUE(alpnDraft18.has_value());
  EXPECT_EQ(*alpnDraft18, kAlpnMoqtDraft18Latest);

  // Standard ALPNs (moqt-NN format)
  auto stdAlpnDraft16 = getAlpnFromVersion(kVersionDraft16, true);
  ASSERT_TRUE(stdAlpnDraft16.has_value());
  EXPECT_EQ(*stdAlpnDraft16, "moqt-16");
  EXPECT_EQ(getAlpnFromVersion(kVersionDraft18, true), "moqt-18");
  EXPECT_EQ(getAlpnFromVersion(kVersionDraft22, true), "moqt-22");
  EXPECT_EQ(getAlpnFromVersion(kVersionDraft22), kAlpnMoqtDraft22Latest);

  // An unsupported draft has no ALPN under either name.
  EXPECT_FALSE(getAlpnFromVersion(kVersionDraft17).has_value());
  EXPECT_FALSE(getAlpnFromVersion(kVersionDraft17, true).has_value());
}

TEST(MoQFramerTestUtils, GetMoqtProtocols) {
  // Empty = all supported versions. Draft 22 trails the others because it is
  // still partial.
  auto all = getMoqtProtocols("", true);
  EXPECT_EQ(all.size(), 3);
  EXPECT_EQ(all[0], "moqt-18");
  EXPECT_EQ(all[1], "moqt-16");
  EXPECT_EQ(all[2], "moqt-22");

  auto meta22 = getMoqtProtocols("22");
  EXPECT_EQ(meta22.size(), 1);
  EXPECT_EQ(meta22[0], kAlpnMoqtDraft22Latest);
  EXPECT_EQ(getMoqtProtocols("22", true), std::vector<std::string>{"moqt-22"});
  EXPECT_THROW(getMoqtProtocols("20"), std::invalid_argument);

  // Single version
  auto just16 = getMoqtProtocols("16", true);
  EXPECT_EQ(just16.size(), 1);
  EXPECT_EQ(just16[0], "moqt-16");

  // Meta-specific ALPNs
  auto meta16 = getMoqtProtocols("16");
  EXPECT_EQ(meta16.size(), 1);
  EXPECT_EQ(meta16[0], kAlpnMoqtDraft16Latest);

  // Unsupported versions are skipped; a list with none supported throws.
  EXPECT_EQ(getMoqtProtocols("13,16,17"), meta16);
  EXPECT_THROW(getMoqtProtocols("14"), std::invalid_argument);
  EXPECT_THROW(getMoqtProtocols("17", true), std::invalid_argument);
}

TEST(MoQFramerTestUtils, GetDefaultMoqtProtocols) {
  EXPECT_EQ(
      getDefaultMoqtProtocols(false),
      std::vector<std::string>{std::string(kAlpnMoqtDraft16Latest)});
  EXPECT_EQ(
      getDefaultMoqtProtocols(true),
      (std::vector<std::string>{
          std::string(kAlpnMoqtDraft18Latest),
          std::string(kAlpnMoqtDraft16Latest),
          std::string(kAlpnMoqtDraft22Latest)}));
  EXPECT_EQ(
      getDefaultMoqtProtocols(true, /*useStandard=*/true),
      (std::vector<std::string>{"moqt-18", "moqt-16", "moqt-22"}));
}

// Test class for immutable extensions feature
class MoQImmutableExtensionsTest : public ::testing::TestWithParam<uint64_t> {
 public:
  void SetUp() override {
    parser_.initializeVersion(GetParam());
    writer_.initializeVersion(GetParam());
  }

 protected:
  MoQFrameParser parser_;
  MoQFrameWriter writer_;

  void writeVarintTo(folly::IOBufQueue& q, uint64_t v) {
    size_t size = 0;
    bool error = false;
    writer_.writeVarint(q, v, size, error);
    EXPECT_FALSE(error);
  }

  // Creates the following extensions (encoded back-to-back):
  // {type = 20, value = 100, immutable}
  // {type = 21, value = binary(0xAB,0xCD,0xEF), immutable}
  // Returns a binary blob suitable as the value for kImmutableExtensionType
  std::unique_ptr<folly::IOBuf> createImmutableExtensionsBuf() {
    folly::IOBufQueue immutableBuf{folly::IOBufQueue::cacheChainLength()};

    // Extension type 20 (even => integer value follows), integer value 100
    writeVarintTo(immutableBuf, 20);  // type
    writeVarintTo(immutableBuf, 100); // value

    // Extension type 21 (odd => length + bytes), binary value
    static uint8_t testData[] = {0xAB, 0xCD, 0xEF};
    writeVarintTo(immutableBuf, 21 - 20);            // type
    writeVarintTo(immutableBuf, sizeof(testData));   // length
    immutableBuf.append(testData, sizeof(testData)); // data

    return immutableBuf.move();
  }

  // Creates a malformed immutable-extensions blob: {type = 2, value = 1}
  // followed by an extension with type = kImmutableExtensionType (odd) and an
  // arbitrary byte value. This is invalid when parsed as nested immutable
  // extensions (parseImmutable=false).
  std::unique_ptr<folly::IOBuf> createImmutableExtensionsBufMalformed() {
    // Append an additional immutable-extensions container entry with arbitrary
    // 1-byte payload. This makes the nested immutable blob malformed for our
    // parser (immutable container found while already parsing immutable).
    folly::IOBufQueue q{folly::IOBufQueue::cacheChainLength()};

    writeVarintTo(q, 2);                           // type
    writeVarintTo(q, 1);                           // value
    writeVarintTo(q, kImmutableExtensionType - 2); // nested
    writeVarintTo(q, 1);                           // length
    static const uint8_t kArbitrary = 0xAA;
    q.append(&kArbitrary, 1);

    return q.move();
  }

  // Creates the following extensions sequence and returns the
  // raw encoded bytes (without the outer "extensions block length" prefix):
  // {type = 10, value = 42, mutable}
  // {type = kImmutableExtensionType (0xB), value = <binary from above>}
  // {type = 30, value = 999, mutable}
  std::unique_ptr<folly::IOBuf> createExtensionsBuf() {
    folly::IOBufQueue buf{folly::IOBufQueue::cacheChainLength()};

    // 1) type = 10 (even => integer value follows), value = 42
    writeVarintTo(buf, 10); // type
    writeVarintTo(buf, 42); // value

    // 2) type = kImmutableExtensionType (odd => length + bytes), value =
    //    output of createImmutableExtensionsBuf()
    auto imm = createImmutableExtensionsBuf();
    writeVarintTo(buf, kImmutableExtensionType - 10);            // type
    writeVarintTo(buf, imm ? imm->computeChainDataLength() : 0); // length
    if (imm) {
      buf.append(std::move(imm)); // payload
    }

    // 3) type = 30 (even => integer value follows), value = 999
    writeVarintTo(buf, 30 - kImmutableExtensionType); // type
    writeVarintTo(buf, 999);                          // value

    return buf.move();
  }

  // Identical to createExtensionsBuf, but uses
  // createImmutableExtensionsBufMalformed() to produce a malformed nested
  // immutable extensions payload under the kImmutableExtensionType container.
  std::unique_ptr<folly::IOBuf> createExtensionsBufMalformed() {
    folly::IOBufQueue buf{folly::IOBufQueue::cacheChainLength()};

    // 1) type = 10 (even => integer value follows), value = 42
    writeVarintTo(buf, 10); // type
    writeVarintTo(buf, 42); // value

    // 2) type = kImmutableExtensionType (odd => length + bytes), value =
    //    output of createImmutableExtensionsBufMalformed()
    auto imm = createImmutableExtensionsBufMalformed();
    writeVarintTo(buf, kImmutableExtensionType - 10);            // type
    writeVarintTo(buf, imm ? imm->computeChainDataLength() : 0); // length
    if (imm) {
      buf.append(std::move(imm)); // payload
    }

    // 3) type = 30 (even => integer value follows), value = 999
    writeVarintTo(buf, 30 - kImmutableExtensionType); // type
    writeVarintTo(buf, 999);                          // value

    return buf.move();
  }
};

TEST_P(MoQImmutableExtensionsTest, ParseEncodedExtensionsBlob) {
  // Build only the extensions block (length + encoded items), then
  // parseExtensions
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  size_t size = 0;
  bool error = false;

  // Extensions block: length prefix + encoded blob from createExtensionsBuf()
  auto blob = createExtensionsBuf();
  auto blobLen = blob ? blob->computeChainDataLength() : 0;
  writer_.writeVarint(writeBuf, blobLen, size, error);
  if (blob) {
    writeBuf.append(std::move(blob));
  }
  EXPECT_FALSE(error);

  auto buffer = writeBuf.move();
  folly::io::Cursor cursor(buffer.get());
  size_t length = buffer->computeChainDataLength();

  ObjectHeader obj;
  auto parseExts = parser_.parseExtensions(cursor, length, obj);
  EXPECT_TRUE(parseExts.hasValue());

  auto& exts = obj.extensions;
  EXPECT_EQ(exts.size(), 4) << "Expected 4 flattened extensions";

  // Expected mutable extensions: type 10 value 42, type 30 value 999
  std::vector<Extension> expectedMutable = {
      Extension{10, 42}, Extension{30, 999}};

  // Expected immutable extensions: type 20 value 100, type 21 value bytes
  static const uint8_t kExpectedBin[] = {0xAB, 0xCD, 0xEF};
  std::vector<Extension> expectedImmutable = {
      Extension{20, 100},
      Extension{
          21, folly::IOBuf::copyBuffer(kExpectedBin, sizeof(kExpectedBin))}};

  // Check that mutable and immutable extensions match expected
  EXPECT_THAT(
      exts.getMutableExtensions(), testing::ContainerEq(expectedMutable));
  EXPECT_THAT(
      exts.getImmutableExtensions(), testing::ContainerEq(expectedImmutable));
}

TEST_P(MoQImmutableExtensionsTest, ParseMalformedNestedImmutableExtensions) {
  // Build only the extensions block (length + encoded items) using the
  // malformed helper that nests an immutable container within immutable.
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  size_t size = 0;
  bool error = false;

  auto blob = createExtensionsBufMalformed();
  auto blobLen = blob ? blob->computeChainDataLength() : 0;
  writer_.writeVarint(writeBuf, blobLen, size, error);
  if (blob) {
    writeBuf.append(std::move(blob));
  }
  EXPECT_FALSE(error);

  auto buffer = writeBuf.move();
  folly::io::Cursor cursor(buffer.get());
  size_t length = buffer->computeChainDataLength();

  ObjectHeader obj;
  auto parseExts = parser_.parseExtensions(cursor, length, obj);
  EXPECT_TRUE(parseExts.hasError());
  EXPECT_EQ(parseExts.error(), ErrorCode::PROTOCOL_VIOLATION);
}

// Test that immutable extensions are written correctly
TEST_P(MoQImmutableExtensionsTest, WriteImmutableExtensionsDraft) {
  // Create extensions with both mutable and immutable extensions
  std::vector<Extension> mutableExts = {Extension{10, 42}, Extension{30, 999}};

  static const uint8_t kTestBinary[] = {0xAB, 0xCD, 0xEF};
  std::vector<Extension> immutableExts = {
      Extension{2, 2},
      Extension{20, 100},
      Extension{21, folly::IOBuf::copyBuffer(kTestBinary, sizeof(kTestBinary))},
      Extension{32, 32}};

  Extensions extensions(mutableExts, immutableExts);

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  size_t size = 0;
  bool error = false;

  // Write extensions using the writer
  writer_.writeExtensions(writeBuf, extensions, size, error);

  EXPECT_FALSE(error);
  EXPECT_GT(size, 0)
      << "Size should be greater than 0 when extensions are written";

  auto buffer = writeBuf.move();
  EXPECT_TRUE(buffer) << "Buffer should not be null";
  EXPECT_GT(buffer->computeChainDataLength(), 0)
      << "Buffer should contain data";

  // Parse the written extensions back to verify they were written correctly
  folly::io::Cursor cursor(buffer.get());
  ObjectHeader obj;
  size_t bufferLength = buffer->computeChainDataLength();
  auto parseResult = parser_.parseExtensions(cursor, bufferLength, obj);

  EXPECT_TRUE(parseResult.hasValue()) << "Parsing should succeed";

  // Verify both mutable and immutable extensions are present
  EXPECT_EQ(obj.extensions.size(), 6)
      << "Should have 6 total extensions (2 mutable + 4 immutable)";
  EXPECT_THAT(
      obj.extensions.getMutableExtensions(), testing::ContainerEq(mutableExts));
  EXPECT_THAT(
      obj.extensions.getImmutableExtensions(),
      testing::ContainerEq(immutableExts));
}

// Test edge case: Extensions with only immutable extensions
TEST_P(MoQImmutableExtensionsTest, WriteOnlyImmutableExtensionsDraft) {
  // Create extensions with only immutable extensions (no mutable)
  std::vector<Extension> mutableExts; // empty

  static const uint8_t kTestBinary[] = {0xDE, 0xAD, 0xBE, 0xEF};
  std::vector<Extension> immutableExts = {
      Extension{24, 555},
      Extension{
          27, folly::IOBuf::copyBuffer(kTestBinary, sizeof(kTestBinary))}};

  Extensions extensions(mutableExts, immutableExts);

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  size_t size = 0;
  bool error = false;

  // Write extensions using the writer
  writer_.writeExtensions(writeBuf, extensions, size, error);

  EXPECT_FALSE(error);
  EXPECT_GT(size, 0)
      << "Size should be greater than 0 even with only immutable extensions";

  auto buffer = writeBuf.move();
  EXPECT_TRUE(buffer) << "Buffer should not be null";
  EXPECT_GT(buffer->computeChainDataLength(), 0)
      << "Buffer should contain data";

  // Parse the written extensions back
  folly::io::Cursor cursor(buffer.get());
  ObjectHeader obj;
  size_t bufferLength = buffer->computeChainDataLength();
  auto parseResult = parser_.parseExtensions(cursor, bufferLength, obj);

  EXPECT_TRUE(parseResult.hasValue()) << "Parsing should succeed";

  // Verify immutable extensions are present and mutable are empty
  EXPECT_EQ(obj.extensions.size(), 2) << "Should have 2 immutable extensions";
  EXPECT_TRUE(obj.extensions.getMutableExtensions().empty())
      << "Mutable extensions should be empty";
  EXPECT_THAT(
      obj.extensions.getImmutableExtensions(),
      testing::ContainerEq(immutableExts));
}

INSTANTIATE_TEST_SUITE_P(
    MoQImmutableExtensionsTest,
    MoQImmutableExtensionsTest,
    ::testing::Values(kVersionDraft16, kVersionDraft18, kVersionDraft22),
    moxygen::test::versionName);

TEST_P(MoQFramerTest, DatagramWithExtensionsAndNonNormalStatus) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  ObjectHeader obj(
      2, // group
      3, // subgroup
      4, // id
      5, // priority
      ObjectStatus::END_OF_GROUP,
      Extensions(test::getTestExtensions(), {}));

  auto writeResult =
      writer_.writeDatagramObject(writeBuf, TrackAlias(1), obj, nullptr);
  EXPECT_TRUE(writeResult.hasValue());

  auto buffer = writeBuf.move();
  folly::io::Cursor cursor(buffer.get());

  auto datagramType = quic::follyutils::decodeQuicInteger(cursor);
  ASSERT_TRUE(datagramType.has_value());

  auto length = cursor.totalLength();
  auto parseResult = parser_.parseDatagramObjectHeader(
      cursor, DatagramType(datagramType->first), length);

  EXPECT_TRUE(parseResult.hasError());
  EXPECT_EQ(parseResult.error(), ErrorCode::PROTOCOL_VIOLATION)
      << "Datagram with extensions and non-NORMAL status should return "
         "PROTOCOL_VIOLATION";
}

TEST_P(MoQFramerTest, SubgroupObjectWithExtensionsAndNonNormalStatus) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  ObjectHeader obj(
      2, // group
      3, // subgroup
      4, // id
      5, // priority
      ObjectStatus::END_OF_TRACK,
      Extensions(test::getTestExtensions(), {}));

  auto streamType =
      getSubgroupStreamType(GetParam(), SubgroupIDFormat::Present, true, false);
  auto headerResult = writer_.writeSubgroupHeader(
      writeBuf, TrackAlias(1), obj, SubgroupOptions{.hasExtensions = true});
  EXPECT_TRUE(headerResult.hasValue());

  auto objResult =
      writer_.writeStreamObject(writeBuf, streamType, obj, nullptr);
  EXPECT_TRUE(objResult.hasValue());

  auto buffer = writeBuf.move();
  folly::io::Cursor cursor(buffer.get());

  auto parsedStreamType = quic::follyutils::decodeQuicInteger(cursor);
  ASSERT_TRUE(parsedStreamType.has_value());

  auto sgOptions =
      getSubgroupOptions(GetParam(), StreamType(parsedStreamType->first));
  auto headerParseResult =
      parser_.parseSubgroupHeader(cursor, cursor.totalLength(), sgOptions);
  EXPECT_TRUE(headerParseResult.hasValue());

  auto objParseResult = parser_.parseSubgroupObjectHeader(
      cursor,
      cursor.totalLength(),
      headerParseResult->value.objectHeader,
      sgOptions);

  EXPECT_TRUE(objParseResult.hasError());
  EXPECT_EQ(objParseResult.error(), ErrorCode::PROTOCOL_VIOLATION)
      << "Subgroup object with extensions and non-NORMAL status should "
         "return PROTOCOL_VIOLATION";
}

TEST_P(MoQFramerTest, FetchObjectWithExtensionsAndNonNormalStatus) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  auto headerResult = writer_.writeFetchHeader(writeBuf, RequestID(1));
  EXPECT_TRUE(headerResult.hasValue());

  ObjectHeader obj(
      2, // group
      3, // subgroup
      4, // id
      5, // priority
      ObjectStatus::END_OF_GROUP,
      Extensions(test::getTestExtensions(), {}));

  auto objResult = writer_.writeStreamObject(
      writeBuf, StreamType::FETCH_HEADER, obj, nullptr);
  EXPECT_TRUE(objResult.hasError())
      << "FETCH objects have no Object Status field to write";
}

TEST_P(MoQFramerTest, DatagramWithExtensionsAndNormalStatusSucceeds) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  ObjectHeader obj(
      2, // group
      3, // subgroup
      4, // id
      5, // priority
      ObjectStatus::NORMAL,
      Extensions(test::getTestExtensions(), {}),
      7); // length

  // Write the datagram with payload
  auto writeResult = writer_.writeDatagramObject(
      writeBuf, TrackAlias(1), obj, folly::IOBuf::copyBuffer("payload"));
  EXPECT_TRUE(writeResult.hasValue());

  auto buffer = writeBuf.move();
  folly::io::Cursor cursor(buffer.get());

  auto datagramType = quic::follyutils::decodeQuicInteger(cursor);
  ASSERT_TRUE(datagramType.has_value());

  auto length = cursor.totalLength();
  auto parseResult = parser_.parseDatagramObjectHeader(
      cursor, DatagramType(datagramType->first), length);

  EXPECT_TRUE(parseResult.hasValue())
      << "Datagram with extensions and NORMAL status should parse successfully";
  EXPECT_EQ(parseResult->objectHeader.status, ObjectStatus::NORMAL);
  EXPECT_FALSE(parseResult->objectHeader.extensions.empty());
}

TEST_P(MoQFramerTest, DatagramWithNonNormalStatusNoExtensionsSucceeds) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  ObjectHeader obj(
      2, // group
      3, // subgroup
      4, // id
      5, // priority
      ObjectStatus::END_OF_GROUP,
      Extensions({}, {}));

  auto writeResult =
      writer_.writeDatagramObject(writeBuf, TrackAlias(1), obj, nullptr);
  EXPECT_TRUE(writeResult.hasValue());

  auto buffer = writeBuf.move();
  folly::io::Cursor cursor(buffer.get());

  auto datagramType = quic::follyutils::decodeQuicInteger(cursor);
  ASSERT_TRUE(datagramType.has_value());

  auto length = cursor.totalLength();
  auto parseResult = parser_.parseDatagramObjectHeader(
      cursor, DatagramType(datagramType->first), length);

  EXPECT_TRUE(parseResult.hasValue())
      << "Datagram with non-NORMAL status but no extensions should parse "
         "successfully";
  EXPECT_EQ(parseResult->objectHeader.status, ObjectStatus::END_OF_GROUP);
  EXPECT_TRUE(parseResult->objectHeader.extensions.empty());
}

// SETUP carries no version: it comes from the ALPN
TEST(MoQFramerTest, ParseClientSetupNoVersionArray) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  size_t size = 0;
  bool error = false;

  // Write CLIENT_SETUP without version array
  // Just write number of params (0 in this case)
  writeVarint(writeBuf, 0, size, error);

  auto buffer = writeBuf.move();
  folly::io::Cursor cursor(buffer.get());

  MoQFrameParser parser;

  // CLIENT_SETUP should not have version array in wire format
  parser.initializeVersion(kVersionDraft16);
  auto result =
      parser.parseClientSetup(cursor, buffer->computeChainDataLength());

  EXPECT_TRUE(result.hasValue()) << "CLIENT_SETUP should parse successfully";
}

TEST(MoQFramerTest, WriteClientSetupNoVersionArray) {
  // CLIENT_SETUP should not write version array

  auto clientSetup = moxygen::Setup{};

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  auto result = writeClientSetup(writeBuf, clientSetup, kVersionDraft16);
  EXPECT_TRUE(result.hasValue()) << "Failed to write CLIENT_SETUP";

  auto buffer = writeBuf.move();
  folly::io::Cursor cursor(buffer.get());

  // Skip frame type
  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::CLIENT_SETUP));

  // Skip frame length
  cursor.skip(2);

  // Next field should be number of params (not version array)
  auto numParams = quic::follyutils::decodeQuicInteger(cursor);
  EXPECT_TRUE(numParams.has_value());
  EXPECT_EQ(numParams->first, 0) << "Should have 0 params";

  // Verify we're at end of message (no version array was written)
  EXPECT_FALSE(cursor.canAdvance(1))
      << "No additional data should be present (version array not written)";
}

TEST(MoQFramerTest, ParseServerSetupNoVersionField) {
  // SERVER_SETUP should not have version field in wire format

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  size_t size = 0;
  bool error = false;

  // Write SERVER_SETUP without version field
  // Just write number of params (0 in this case)
  writeVarint(writeBuf, 0, size, error);

  auto buffer = writeBuf.move();
  folly::io::Cursor cursor(buffer.get());

  MoQFrameParser parser;
  parser.initializeVersion(kVersionDraft16);
  auto result =
      parser.parseServerSetup(cursor, buffer->computeChainDataLength());

  EXPECT_TRUE(result.hasValue()) << "SERVER_SETUP should parse successfully";
}

TEST(MoQFramerTest, WriteServerSetupNoVersionField) {
  // SERVER_SETUP should not write version field

  auto serverSetup = moxygen::Setup{};

  MoQFrameWriter writer;
  writer.initializeVersion(kVersionDraft16);

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  auto result = writeServerSetup(writeBuf, serverSetup, kVersionDraft16);
  EXPECT_TRUE(result.hasValue()) << "Failed to write SERVER_SETUP";

  auto buffer = writeBuf.move();
  folly::io::Cursor cursor(buffer.get());

  // Skip frame type
  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::SERVER_SETUP));

  // Skip frame length
  cursor.skip(2);

  // Next field should be number of params (not version field)
  auto numParams = quic::follyutils::decodeQuicInteger(cursor);
  EXPECT_TRUE(numParams.has_value());
  EXPECT_EQ(numParams->first, 0) << "Should have 0 params";

  // Verify we're at end of message (no version field was written)
  EXPECT_FALSE(cursor.canAdvance(1))
      << "No additional data should be present (version field not written)";
}

TEST(MoQFramerTest, WriteClientSetupUsesSetupFrameTypeForDraft18) {
  auto clientSetup = moxygen::Setup{};

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  auto result = writeClientSetup(writeBuf, clientSetup, kVersionDraft18);
  EXPECT_TRUE(result.hasValue()) << "Failed to write CLIENT_SETUP";

  auto buffer = writeBuf.move();
  folly::io::Cursor cursor(buffer.get());

  auto frameType = decodeMoQVarint(cursor);
  EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::SETUP));
}

TEST(MoQFramerTest, WriteServerSetupUsesSetupFrameTypeForDraft18) {
  auto serverSetup = moxygen::Setup{};

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  auto result = writeServerSetup(writeBuf, serverSetup, kVersionDraft18);
  EXPECT_TRUE(result.hasValue()) << "Failed to write SERVER_SETUP";

  auto buffer = writeBuf.move();
  folly::io::Cursor cursor(buffer.get());

  auto frameType = decodeMoQVarint(cursor);
  EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::SETUP));
}

TEST(MoQFramerTest, WriteClientSetupUsesClientSetupFrameTypeForDraft16) {
  auto clientSetup = moxygen::Setup{};

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  auto result = writeClientSetup(writeBuf, clientSetup, kVersionDraft16);
  EXPECT_TRUE(result.hasValue()) << "Failed to write CLIENT_SETUP";

  auto buffer = writeBuf.move();
  folly::io::Cursor cursor(buffer.get());

  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::CLIENT_SETUP));
}

/* Test cases to add
 *
 * parseStreamHeader (group)
 * parseSubgroupObjectHeader (group)
 * parseFetchObjectHeader
 * Location relativeNext -- removed in draft-04
 * content-exists = true
 * retry track alias
 * write errors
 * write datagram
 * string ify and operator <<
 */

TEST(MoQFramerTest, ClientSetupRejectsDelete) {
  MoQFrameParser parser;
  parser.initializeVersion(kVersionDraftCurrent);
  MoQTokenCache tokenCache;
  parser.setTokenCache(&tokenCache);
  parser.setTokenCacheMaxSize(100);

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  size_t size = 0;
  bool error = false;

  // Write CLIENT_SETUP header
  writeVarint(writeBuf, 1, size, error); // 1 parameter

  // Write AUTHORIZATION_TOKEN parameter with DELETE alias type
  writeVarint(
      writeBuf,
      folly::to_underlying(SetupKey::AUTHORIZATION_TOKEN),
      size,
      error);

  // Token content
  folly::IOBufQueue tokenBuf{folly::IOBufQueue::cacheChainLength()};
  size_t tokenSize = 0;
  writeVarint(
      tokenBuf,
      folly::to_underlying(AliasType::DELETE_ALIAS),
      tokenSize,
      error);
  writeVarint(tokenBuf, 42, tokenSize, error); // alias=42

  // Write token length
  writeVarint(writeBuf, tokenSize, size, error);
  // Write token content
  auto tokenChain = tokenBuf.move();
  writeBuf.append(std::move(tokenChain));
  size += tokenSize;

  auto buffer = writeBuf.move();
  folly::io::Cursor cursor(buffer.get());

  auto result =
      parser.parseClientSetup(cursor, buffer->computeChainDataLength());
  EXPECT_TRUE(result.hasError());
  EXPECT_EQ(result.error(), ErrorCode::PROTOCOL_VIOLATION)
      << "CLIENT_SETUP must reject DELETE (0x0) alias type";
}

TEST(MoQFramerTest, ClientSetupRejectsUseAlias) {
  MoQFrameParser parser;
  parser.initializeVersion(kVersionDraftCurrent);
  MoQTokenCache tokenCache;
  parser.setTokenCache(&tokenCache);
  parser.setTokenCacheMaxSize(100);

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  size_t size = 0;
  bool error = false;

  // Write CLIENT_SETUP header
  writeVarint(writeBuf, 1, size, error); // 1 parameter

  // Write AUTHORIZATION_TOKEN parameter with USE_ALIAS alias type
  writeVarint(
      writeBuf,
      folly::to_underlying(SetupKey::AUTHORIZATION_TOKEN),
      size,
      error);

  // Token content
  folly::IOBufQueue tokenBuf{folly::IOBufQueue::cacheChainLength()};
  size_t tokenSize = 0;
  writeVarint(
      tokenBuf, folly::to_underlying(AliasType::USE_ALIAS), tokenSize, error);
  writeVarint(tokenBuf, 99, tokenSize, error); // alias=99

  // Write token length
  writeVarint(writeBuf, tokenSize, size, error);
  // Write token content
  auto tokenChain = tokenBuf.move();
  writeBuf.append(std::move(tokenChain));
  size += tokenSize;

  auto buffer = writeBuf.move();
  folly::io::Cursor cursor(buffer.get());

  auto result =
      parser.parseClientSetup(cursor, buffer->computeChainDataLength());
  EXPECT_TRUE(result.hasError());
  EXPECT_EQ(result.error(), ErrorCode::PROTOCOL_VIOLATION)
      << "CLIENT_SETUP must reject USE_ALIAS (0x2) alias type";
}

TEST_P(MoQFramerTest, SetupRoundtripWithAuthToken) {
  // The setup options writeSetup actually puts on the wire
  moxygen::Setup setup;
  setup.params.insertParam(
      Parameter(folly::to_underlying(SetupKey::PATH), std::string("/live")));
  setup.params.insertParam(
      Parameter(folly::to_underlying(SetupKey::MAX_REQUEST_ID), uint64_t{64}));
  setup.params.insertParam(Parameter(
      folly::to_underlying(SetupKey::AUTHORIZATION_TOKEN),
      writer_.encodeTokenValue(0, "stampolli")));

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  ASSERT_TRUE(writeClientSetup(writeBuf, setup, GetParam()).hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  skipFrameType(cursor);
  auto result = parser_.parseClientSetup(cursor, frameLength(cursor));
  ASSERT_TRUE(result.hasValue());

  const bool isDraft18 = getDraftMajorVersion(GetParam()) >= 18;
  ASSERT_EQ(result->params.size(), isDraft18 ? 2 : 3);
  EXPECT_EQ(result->params.at(0).key, folly::to_underlying(SetupKey::PATH));
  EXPECT_EQ(result->params.at(0).asString, "/live");
  size_t tokenIndex = 1;
  if (!isDraft18) {
    EXPECT_EQ(
        result->params.at(1).key,
        folly::to_underlying(SetupKey::MAX_REQUEST_ID));
    EXPECT_EQ(result->params.at(1).asUint64, 64);
    tokenIndex = 2;
  }
  // Written from the pre-encoded blob in asString, read back into asAuthToken.
  EXPECT_EQ(
      result->params.at(tokenIndex).key,
      folly::to_underlying(SetupKey::AUTHORIZATION_TOKEN));
  EXPECT_EQ(result->params.at(tokenIndex).asAuthToken.tokenType, 0);
  EXPECT_EQ(result->params.at(tokenIndex).asAuthToken.tokenValue, "stampolli");
}

TEST_P(MoQFramerTest, SetupRoundtripWithAuthorityAndImplementation) {
  moxygen::Setup setup;
  setup.params.insertParam(Parameter(
      folly::to_underlying(SetupKey::AUTHORITY), std::string("moq.example")));
  setup.params.insertParam(Parameter(
      folly::to_underlying(SetupKey::MOQT_IMPLEMENTATION), std::string("MOQ")));

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  ASSERT_TRUE(writeClientSetup(writeBuf, setup, GetParam()).hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  skipFrameType(cursor);
  auto result = parser_.parseClientSetup(cursor, frameLength(cursor));
  ASSERT_TRUE(result.hasValue());

  ASSERT_EQ(result->params.size(), 2);
  EXPECT_EQ(
      result->params.at(0).key, folly::to_underlying(SetupKey::AUTHORITY));
  EXPECT_EQ(result->params.at(0).asString, "moq.example");
  EXPECT_EQ(
      result->params.at(1).key,
      folly::to_underlying(SetupKey::MOQT_IMPLEMENTATION));
  EXPECT_EQ(result->params.at(1).asString, "MOQ");
}

TEST(MoQFramerTest, ServerSetupDeleteAliasIsNotExported) {
  MoQFrameParser parser;
  parser.initializeVersion(kVersionDraftCurrent);
  MoQTokenCache tokenCache;
  parser.setTokenCache(&tokenCache);
  parser.setTokenCacheMaxSize(100);
  ASSERT_TRUE(tokenCache.registerToken(42, 0, "stampolli").hasValue());

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  size_t size = 0;
  bool error = false;

  writeVarint(writeBuf, 1, size, error); // 1 parameter
  writeVarint(
      writeBuf,
      folly::to_underlying(SetupKey::AUTHORIZATION_TOKEN),
      size,
      error);

  folly::IOBufQueue tokenBuf{folly::IOBufQueue::cacheChainLength()};
  size_t tokenSize = 0;
  writeVarint(
      tokenBuf,
      folly::to_underlying(AliasType::DELETE_ALIAS),
      tokenSize,
      error);
  writeVarint(tokenBuf, 42, tokenSize, error);

  writeVarint(writeBuf, tokenSize, size, error);
  writeBuf.append(tokenBuf.move());
  size += tokenSize;
  ASSERT_FALSE(error);

  auto buffer = writeBuf.move();
  folly::io::Cursor cursor(buffer.get());
  auto result =
      parser.parseServerSetup(cursor, buffer->computeChainDataLength());

  ASSERT_TRUE(result.hasValue());
  EXPECT_TRUE(result->params.empty());
  EXPECT_TRUE(tokenCache.getTokenForAlias(42).hasError());
}
// Helper to write a datagram to a buffer
static void writeDatagram(
    folly::IOBufQueue& writeBuf,
    DatagramType dgType,
    uint64_t trackAlias,
    uint64_t group,
    std::optional<uint64_t> objectId,
    std::optional<uint8_t> priority,
    std::optional<ObjectStatus> status,
    const std::string& payload = "") {
  size_t size = 0;
  bool error = false;
  writeVarint(writeBuf, folly::to_underlying(dgType), size, error); // type
  writeVarint(writeBuf, trackAlias, size, error); // track alias
  writeVarint(writeBuf, group, size, error);      // group
  if (objectId.has_value()) {
    writeVarint(writeBuf, *objectId, size, error); // object ID
  }
  if (priority.has_value()) {
    folly::io::QueueAppender appender(&writeBuf, 1);
    appender.writeBE<uint8_t>(*priority); // priority
  }
  if (status.has_value()) {
    writeVarint(writeBuf, folly::to_underlying(*status), size, error); // status
  }
  if (!payload.empty()) {
    writeBuf.append(folly::IOBuf::copyBuffer(payload));
  }
}

// Helper to parse and check datagram header
static auto parseAndCheckDatagram(
    MoQFrameParser& parser,
    folly::IOBuf* buf,
    DatagramType expectedType,
    uint64_t expectedTrackAlias,
    uint64_t expectedGroup,
    uint64_t expectedId,
    std::optional<uint8_t> expectedPriority,
    ObjectStatus expectedStatus,
    std::optional<uint64_t> expectedLength = std::nullopt) {
  folly::io::Cursor cursor(buf);
  auto parsedType = quic::follyutils::decodeQuicInteger(cursor);
  EXPECT_TRUE(parsedType.has_value());
  EXPECT_EQ(parsedType->first, folly::to_underlying(expectedType));
  auto length = cursor.totalLength();
  auto parseResult = parser.parseDatagramObjectHeader(
      cursor, DatagramType(parsedType->first), length);
  EXPECT_TRUE(parseResult.hasValue());
  EXPECT_EQ(parseResult->trackAlias, TrackAlias(expectedTrackAlias));
  EXPECT_EQ(parseResult->objectHeader.group, expectedGroup);
  EXPECT_EQ(parseResult->objectHeader.id, expectedId);
  EXPECT_EQ(parseResult->objectHeader.priority, expectedPriority);
  EXPECT_EQ(parseResult->objectHeader.status, expectedStatus);
  if (expectedLength.has_value()) {
    EXPECT_EQ(parseResult->objectHeader.length, *expectedLength);
  }
  return parseResult;
}

// Test datagram types without priority
TEST(MoQFramerTest, DatagramWithoutPriority) {
  uint64_t version = kVersionDraft16;
  MoQFrameWriter writer;
  writer.initializeVersion(version);
  MoQFrameParser parser;
  parser.initializeVersion(version);

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  auto dgType = getDatagramType(
      version, false, false, false, false, false); // priority NOT present
  EXPECT_EQ(dgType, DatagramType::OBJECT_DATAGRAM_NO_EXT_NO_PRI);

  writeDatagram(
      writeBuf, dgType, 22, 33, 44, std::nullopt, std::nullopt, "payload");
  auto serialized = writeBuf.move();
  parseAndCheckDatagram(
      parser,
      serialized.get(),
      dgType,
      22,
      33,
      44,
      std::nullopt,
      ObjectStatus::NORMAL,
      7);
}

// Test datagram with priority present
TEST(MoQFramerTest, DatagramWithPriority) {
  uint64_t version = kVersionDraft16;
  MoQFrameWriter writer;
  writer.initializeVersion(version);
  MoQFrameParser parser;
  parser.initializeVersion(version);

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  auto dgType = getDatagramType(
      version, false, false, false, false, true); // priority present
  EXPECT_EQ(dgType, DatagramType::OBJECT_DATAGRAM_NO_EXT);

  writeDatagram(writeBuf, dgType, 22, 33, 44, 200, std::nullopt, "payload");
  auto serialized = writeBuf.move();
  parseAndCheckDatagram(
      parser, serialized.get(), dgType, 22, 33, 44, 200, ObjectStatus::NORMAL);
}

// Test status datagram with Object ID
TEST(MoQFramerTest, StatusDatagramWithObjectID) {
  uint64_t version = kVersionDraft16;
  MoQFrameWriter writer;
  writer.initializeVersion(version);
  MoQFrameParser parser;
  parser.initializeVersion(version);

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  auto dgType = getDatagramType(
      version,
      true,
      false,
      false,
      true,
      true); // status, object ID zero, priority present
  EXPECT_EQ(dgType, DatagramType::OBJECT_DATAGRAM_STATUS_ID_ZERO);

  writeDatagram(
      writeBuf,
      dgType,
      22,
      33,
      std::nullopt, // object ID not on wire (zero)
      100,
      ObjectStatus::END_OF_GROUP);
  auto serialized = writeBuf.move();
  parseAndCheckDatagram(
      parser,
      serialized.get(),
      dgType,
      22,
      33,
      0,
      100,
      ObjectStatus::END_OF_GROUP,
      0);
}

// Test status datagram without priority
TEST(MoQFramerTest, StatusDatagramWithoutPriority) {
  uint64_t version = kVersionDraft16;
  MoQFrameWriter writer;
  writer.initializeVersion(version);
  MoQFrameParser parser;
  parser.initializeVersion(version);

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  auto dgType = getDatagramType(
      version,
      true,
      false,
      false,
      false,
      false); // status, object ID present, no priority
  EXPECT_EQ(dgType, DatagramType::OBJECT_DATAGRAM_STATUS_NO_PRI);

  writeDatagram(
      writeBuf, dgType, 22, 33, 55, std::nullopt, ObjectStatus::END_OF_GROUP);
  auto serialized = writeBuf.move();
  parseAndCheckDatagram(
      parser,
      serialized.get(),
      dgType,
      22,
      33,
      55,
      std::nullopt,
      ObjectStatus::END_OF_GROUP,
      0);
}

// Test isValidDatagramType
TEST(MoQFramerTest, ValidDatagramTypes) {
  uint64_t version = kVersionDraft16;
  // All payload types (0x00-0x0F) should be valid
  for (uint64_t type = 0x00; type <= 0x0F; ++type) {
    EXPECT_TRUE(isValidDatagramType(version, type))
        << "Type 0x" << std::hex << type << " should be valid";
  }
  // Status types (0x20-0x25, 0x28-0x2D) should be valid
  for (uint64_t type = 0x20; type <= 0x25; ++type) {
    EXPECT_TRUE(isValidDatagramType(version, type))
        << "Type 0x" << std::hex << type << " should be valid";
  }
  for (uint64_t type = 0x28; type <= 0x2D; ++type) {
    EXPECT_TRUE(isValidDatagramType(version, type))
        << "Type 0x" << std::hex << type << " should be valid";
  }
  // Invalid types should be rejected
  EXPECT_FALSE(isValidDatagramType(version, 0x10));
  EXPECT_FALSE(isValidDatagramType(version, 0x1F));
  EXPECT_FALSE(isValidDatagramType(version, 0x26));
  EXPECT_FALSE(isValidDatagramType(version, 0x27));
  EXPECT_FALSE(isValidDatagramType(version, 0x2E));
  EXPECT_FALSE(isValidDatagramType(version, 0x30));
}

TEST(MoQFramerTestUtils, IsValidSubgroupTypeSetBased) {
  static const std::set<uint64_t> validV16 = {
      0x10, 0x11, 0x12, 0x13, 0x14, 0x15, 0x18, 0x19, 0x1A, 0x1B, 0x1C, 0x1D,
      0x30, 0x31, 0x32, 0x33, 0x34, 0x35, 0x38, 0x39, 0x3A, 0x3B, 0x3C, 0x3D};
  static const std::set<uint64_t> validV18 = {
      0x10, 0x11, 0x12, 0x13, 0x14, 0x15, 0x18, 0x19, 0x1A, 0x1B, 0x1C, 0x1D,
      0x30, 0x31, 0x32, 0x33, 0x34, 0x35, 0x38, 0x39, 0x3A, 0x3B, 0x3C, 0x3D,
      0x50, 0x51, 0x52, 0x53, 0x54, 0x55, 0x58, 0x59, 0x5A, 0x5B, 0x5C, 0x5D,
      0x70, 0x71, 0x72, 0x73, 0x74, 0x75, 0x78, 0x79, 0x7A, 0x7B, 0x7C, 0x7D};

  uint64_t version16 = kVersionDraft16;
  uint64_t version18 = kVersionDraft18;

  for (uint64_t t = 0; t <= 255; ++t) {
    bool shouldBeValidV16 = validV16.count(t) > 0;
    EXPECT_EQ(isValidSubgroupType(version16, t), shouldBeValidV16)
        << "v16: 0x" << std::hex << t;
    bool shouldBeValidV18 = validV18.count(t) > 0;
    EXPECT_EQ(isValidSubgroupType(version18, t), shouldBeValidV18)
        << "v18: 0x" << std::hex << t;
  }
}

// Helper for round-trip datagram test
void testDatagramPriorityRoundTrip(
    uint64_t version,
    std::optional<uint8_t> priority,
    DatagramType expectedType,
    std::optional<uint8_t> expectedPriority) {
  MoQFrameWriter writer;
  writer.initializeVersion(version);
  MoQFrameParser parser;
  parser.initializeVersion(version);

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  ObjectHeader objHeader = {
      100, 0, 200, priority, ObjectStatus::NORMAL, noExtensions(), 7};
  auto result = writer.writeDatagramObject(
      writeBuf, TrackAlias(50), objHeader, folly::IOBuf::copyBuffer("payload"));
  EXPECT_TRUE(result.hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  auto parsedType = quic::follyutils::decodeQuicInteger(cursor);
  EXPECT_TRUE(parsedType.has_value());
  EXPECT_EQ(parsedType->first, folly::to_underlying(expectedType));
  auto length = cursor.totalLength();
  auto parseResult = parser.parseDatagramObjectHeader(
      cursor, DatagramType(parsedType->first), length);
  EXPECT_TRUE(parseResult.hasValue());
  EXPECT_EQ(parseResult->trackAlias, TrackAlias(50));
  EXPECT_EQ(parseResult->objectHeader.group, 100);
  EXPECT_EQ(parseResult->objectHeader.id, 200);
  EXPECT_EQ(parseResult->objectHeader.priority, expectedPriority);
  EXPECT_EQ(parseResult->objectHeader.status, ObjectStatus::NORMAL);
}

// Then each test becomes a one-liner:
TEST(MoQFramerTest, OptionalPriorityDatagramRoundTripNone) {
  testDatagramPriorityRoundTrip(
      kVersionDraft16,
      std::nullopt,
      DatagramType::OBJECT_DATAGRAM_NO_EXT_NO_PRI,
      std::nullopt);
}
TEST(MoQFramerTest, OptionalPriorityDatagramRoundTripValue) {
  testDatagramPriorityRoundTrip(
      kVersionDraft16, 64, DatagramType::OBJECT_DATAGRAM_NO_EXT, 64);
}

// Helper for round-trip subgroup header test
void testSubgroupPriorityRoundTrip(
    uint64_t version,
    std::optional<uint8_t> priority,
    StreamType expectedType,
    std::optional<uint8_t> expectedPriority) {
  MoQFrameWriter writer;
  writer.initializeVersion(version);
  MoQFrameParser parser;
  parser.initializeVersion(version);

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  ObjectHeader objHeader = {
      100, 50, 200, priority, ObjectStatus::NORMAL, noExtensions(), 0};

  auto result = writer.writeSubgroupHeader(
      writeBuf, TrackAlias(25), objHeader, SubgroupOptions{});
  EXPECT_TRUE(result.hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  auto parsedStreamType = quic::follyutils::decodeQuicInteger(cursor);
  EXPECT_TRUE(parsedStreamType.has_value());
  auto streamType = StreamType(parsedStreamType->first);
  EXPECT_EQ(streamType, expectedType);
  auto sgOptions = getSubgroupOptions(version, streamType);
  auto parseResult =
      parser.parseSubgroupHeader(cursor, cursor.totalLength(), sgOptions);
  EXPECT_TRUE(parseResult.hasValue());
  EXPECT_EQ(parseResult->value.trackAlias, TrackAlias(25));
  EXPECT_EQ(parseResult->value.objectHeader.group, 100);
  EXPECT_EQ(parseResult->value.objectHeader.subgroup, 50);
  EXPECT_EQ(parseResult->value.objectHeader.priority, expectedPriority);
}

// Test round-trip write/read with std::nullopt priority in subgroup
TEST(MoQFramerTest, OptionalPrioritySubgroupRoundTripNone) {
  testSubgroupPriorityRoundTrip(
      kVersionDraft16,
      std::nullopt,
      StreamType::SUBGROUP_HEADER_SG_NO_PRI,
      std::nullopt);
}

// Test round-trip write/read with explicit priority in subgroup
TEST(MoQFramerTest, OptionalPrioritySubgroupRoundTripValue) {
  testSubgroupPriorityRoundTrip(
      kVersionDraft16, 80, StreamType::SUBGROUP_HEADER_SG, 80);
}

TEST(MoQFramerTest, FirstObjectSubgroupHeaderRoundTripDraft18) {
  MoQFrameWriter writer;
  writer.initializeVersion(kVersionDraft18);
  MoQFrameParser parser;
  parser.initializeVersion(kVersionDraft18);

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  ObjectHeader objHeader = {
      100, 50, 200, 64, ObjectStatus::NORMAL, noExtensions(), 0};
  auto result = writer.writeSubgroupHeader(
      writeBuf,
      TrackAlias(25),
      objHeader,
      SubgroupOptions{.beginsWithFirstObject = true});
  ASSERT_TRUE(result.hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  auto parsedStreamType = decodeMoQVarint(cursor);
  ASSERT_TRUE(parsedStreamType.has_value());
  EXPECT_EQ(parsedStreamType->first, 0x54);

  auto sgOptions =
      getSubgroupOptions(kVersionDraft18, StreamType(parsedStreamType->first));
  EXPECT_TRUE(sgOptions.beginsWithFirstObject);
  auto parseResult =
      parser.parseSubgroupHeader(cursor, cursor.totalLength(), sgOptions);
  ASSERT_TRUE(parseResult.hasValue());
  EXPECT_EQ(parseResult->value.trackAlias, TrackAlias(25));
  EXPECT_EQ(parseResult->value.objectHeader.group, 100);
  EXPECT_EQ(parseResult->value.objectHeader.subgroup, 50);
  EXPECT_EQ(parseResult->value.objectHeader.priority, 64);
}

TEST(MoQFramerTest, FirstObjectSubgroupHeaderIgnoredBeforeDraft18) {
  MoQFrameWriter writer;
  writer.initializeVersion(kVersionDraft17);

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  ObjectHeader objHeader = {
      100, 50, 200, 64, ObjectStatus::NORMAL, noExtensions(), 0};
  auto result = writer.writeSubgroupHeader(
      writeBuf,
      TrackAlias(25),
      objHeader,
      SubgroupOptions{.beginsWithFirstObject = true});
  ASSERT_TRUE(result.hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  auto parsedStreamType = decodeMoQVarint(cursor);
  ASSERT_TRUE(parsedStreamType.has_value());
  EXPECT_EQ(parsedStreamType->first, 0x14);
  EXPECT_FALSE(isValidSubgroupType(kVersionDraft17, 0x54));
  EXPECT_FALSE(getSubgroupOptions(kVersionDraft17, StreamType(0x54))
                   .beginsWithFirstObject);
}

class MoQFramerV16PlusTest : public ::testing::TestWithParam<uint64_t> {
 public:
  void SetUp() override {
    parser_.initializeVersion(GetParam());
    writer_.initializeVersion(GetParam());
  }

 protected:
  MoQFrameParser parser_;
  MoQFrameWriter writer_;

  size_t frameLength(folly::io::Cursor& cursor, bool checkAdvance = true) {
    if (!cursor.canAdvance(2)) {
      throw std::runtime_error("Cannot read frame length");
    }
    size_t res = cursor.readBE<uint16_t>();
    if (checkAdvance && !cursor.canAdvance(res)) {
      throw std::runtime_error("Frame length exceeds available data");
    }
    return res;
  }
};

// Drafts 16-17: control-stream framing that draft 18 moved off the control
// stream or removed.
class MoQFramerV16_17Test : public MoQFramerV16PlusTest {};

// Test default GroupOrder for SubscribeRequest when param not present
TEST_P(MoQFramerV16PlusTest, SubscribeRequestDefaultGroupOrder) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  SubscribeRequest req = SubscribeRequest::make(
      FullTrackName({TrackNamespace({"ns"}), "track"}),
      /*priority*/ 128,
      /*groupOrder*/ std::nullopt,
      /*forward*/ true,
      /*locType*/ LocationType::LargestObject,
      /*start*/ std::nullopt,
      /*endGroup*/ 0,
      /*params*/ {});

  auto writeResult = writer_.writeSubscribeRequest(writeBuf, req);
  EXPECT_TRUE(writeResult.hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());

  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::SUBSCRIBE));

  auto parseResult = parser_.parseSubscribeRequest(cursor, frameLength(cursor));
  EXPECT_TRUE(parseResult.hasValue());

  EXPECT_EQ(parseResult->groupOrder, std::nullopt);
}

// Test explicit GroupOrder param overrides default for SubscribeRequest
TEST_P(MoQFramerV16PlusTest, SubscribeRequestExplicitGroupOrder) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  SubscribeRequest req = SubscribeRequest::make(
      FullTrackName({TrackNamespace({"ns"}), "track"}),
      /*priority*/ 128,
      /*groupOrder*/ GroupOrder::NewestFirst, // Non-default, writer will write
                                              // it
      /*forward*/ true,
      /*locType*/ LocationType::LargestObject,
      /*start*/ std::nullopt,
      /*endGroup*/ 0,
      /*params*/ {});

  auto writeResult = writer_.writeSubscribeRequest(writeBuf, req);
  EXPECT_TRUE(writeResult.hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());

  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::SUBSCRIBE));

  auto parseResult = parser_.parseSubscribeRequest(cursor, frameLength(cursor));
  EXPECT_TRUE(parseResult.hasValue());

  // Explicit value should be preserved
  EXPECT_EQ(parseResult->groupOrder, GroupOrder::NewestFirst);
}

TEST_P(MoQFramerV16PlusTest, SubscribeRequestInvalidGroupOrder) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  auto req = SubscribeRequest::make(
      FullTrackName({TrackNamespace({"ns"}), "track"}),
      /*priority*/ 128,
      /*groupOrder*/ static_cast<GroupOrder>(0));
  ASSERT_TRUE(writer_.writeSubscribeRequest(writeBuf, req).hasValue());
  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  quic::follyutils::decodeQuicInteger(cursor);

  auto parseResult = parser_.parseSubscribeRequest(cursor, frameLength(cursor));

  ASSERT_TRUE(parseResult.hasError());
  EXPECT_EQ(parseResult.error(), ErrorCode::PROTOCOL_VIOLATION);
}

// Test default GroupOrder for SubscribeOk when param not present
TEST_P(MoQFramerV16PlusTest, SubscribeOkDefaultGroupOrder) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  SubscribeOk subscribeOk;
  subscribeOk.requestID = RequestID(42);
  subscribeOk.trackAlias = TrackAlias(1);
  subscribeOk.expires = std::chrono::milliseconds(1000);
  subscribeOk.largest = AbsoluteLocation{10, 20};

  auto writeResult = writer_.writeSubscribeOk(writeBuf, subscribeOk);
  EXPECT_TRUE(writeResult.hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());

  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::SUBSCRIBE_OK));

  auto parseResult = parser_.parseSubscribeOk(cursor, frameLength(cursor));
  EXPECT_TRUE(parseResult.hasValue());

  // When GROUP_ORDER param is not written, parser should set to OldestFirst
  EXPECT_EQ(parseResult->groupOrder, GroupOrder::OldestFirst);
}

// Test explicit GroupOrder param overrides default for SubscribeOk
TEST_P(MoQFramerV16PlusTest, SubscribeOkExplicitGroupOrder) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  SubscribeOk subscribeOk;
  subscribeOk.requestID = RequestID(42);
  subscribeOk.trackAlias = TrackAlias(1);
  subscribeOk.expires = std::chrono::milliseconds(1000);
  setPublisherGroupOrder(subscribeOk, GroupOrder::NewestFirst);
  subscribeOk.largest = AbsoluteLocation{10, 20};

  auto writeResult = writer_.writeSubscribeOk(writeBuf, subscribeOk);
  EXPECT_TRUE(writeResult.hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());

  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::SUBSCRIBE_OK));

  auto parseResult = parser_.parseSubscribeOk(cursor, frameLength(cursor));
  EXPECT_TRUE(parseResult.hasValue());

  EXPECT_EQ(parseResult->groupOrder, GroupOrder::NewestFirst);
}

TEST_P(MoQFramerV16PlusTest, SubscribeOkInvalidPublisherGroupOrder) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  SubscribeOk subscribeOk;
  subscribeOk.requestID = RequestID(42);
  subscribeOk.trackAlias = TrackAlias(1);
  setPublisherGroupOrder(subscribeOk, static_cast<GroupOrder>(3));
  ASSERT_TRUE(writer_.writeSubscribeOk(writeBuf, subscribeOk).hasValue());
  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  quic::follyutils::decodeQuicInteger(cursor);

  auto parseResult = parser_.parseSubscribeOk(cursor, frameLength(cursor));

  ASSERT_TRUE(parseResult.hasError());
  EXPECT_EQ(parseResult.error(), ErrorCode::PROTOCOL_VIOLATION);
}

TEST_P(MoQFramerV16PlusTest, PublishInvalidPublisherGroupOrder) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  PublishRequest publishRequest;
  publishRequest.requestID = RequestID(100);
  publishRequest.fullTrackName =
      FullTrackName({TrackNamespace({"test"}), "pub"});
  setPublisherGroupOrder(publishRequest, static_cast<GroupOrder>(0));
  ASSERT_TRUE(writer_.writePublish(writeBuf, publishRequest).hasValue());
  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  quic::follyutils::decodeQuicInteger(cursor);

  auto parseResult = parser_.parsePublish(cursor, frameLength(cursor));

  ASSERT_TRUE(parseResult.hasError());
  EXPECT_EQ(parseResult.error(), ErrorCode::PROTOCOL_VIOLATION);
}

TEST_P(MoQFramerV16PlusTest, FetchOkInvalidPublisherGroupOrder) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  FetchOk fetchOk;
  fetchOk.requestID = RequestID(7);
  fetchOk.endLocation = AbsoluteLocation{1, 0};
  setPublisherGroupOrder(fetchOk, static_cast<GroupOrder>(3));
  ASSERT_TRUE(writer_.writeFetchOk(writeBuf, fetchOk).hasValue());
  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  quic::follyutils::decodeQuicInteger(cursor);

  auto parseResult = parser_.parseFetchOk(cursor, frameLength(cursor));

  ASSERT_TRUE(parseResult.hasError());
  EXPECT_EQ(parseResult.error(), ErrorCode::PROTOCOL_VIOLATION);
}

TEST_P(MoQFramerV16PlusTest, SubscribeOkExpiresParameter) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  SubscribeOk subscribeOk;
  subscribeOk.requestID = RequestID(42);
  subscribeOk.trackAlias = TrackAlias(1);
  subscribeOk.expires = std::chrono::milliseconds(5000);
  subscribeOk.groupOrder = GroupOrder::OldestFirst;
  subscribeOk.largest = AbsoluteLocation{10, 20};

  auto writeResult = writer_.writeSubscribeOk(writeBuf, subscribeOk);
  EXPECT_TRUE(writeResult.hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());

  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::SUBSCRIBE_OK));

  auto parseResult = parser_.parseSubscribeOk(cursor, frameLength(cursor));
  EXPECT_TRUE(parseResult.hasValue());

  // Verify expires is correctly parsed from parameter
  EXPECT_EQ(parseResult->expires, std::chrono::milliseconds(5000));
  // Draft 18+: requestID is implicit from the bidi stream context and not on
  // the wire; the parser leaves it default-initialized.
  if (getDraftMajorVersion(GetParam()) < 18) {
    EXPECT_EQ(parseResult->requestID, RequestID(42));
  }
  EXPECT_EQ(parseResult->trackAlias, TrackAlias(1));
  EXPECT_EQ(parseResult->groupOrder, GroupOrder::OldestFirst);
}

TEST_P(MoQFramerV16PlusTest, SubscribeOkExpiresZeroNotWritten) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  SubscribeOk subscribeOk;
  subscribeOk.requestID = RequestID(42);
  subscribeOk.trackAlias = TrackAlias(1);
  subscribeOk.expires = std::chrono::milliseconds(0); // Zero expires
  setPublisherGroupOrder(subscribeOk, GroupOrder::NewestFirst);
  subscribeOk.largest = AbsoluteLocation{10, 20};

  auto writeResult = writer_.writeSubscribeOk(writeBuf, subscribeOk);
  EXPECT_TRUE(writeResult.hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());

  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::SUBSCRIBE_OK));

  auto parseResult = parser_.parseSubscribeOk(cursor, frameLength(cursor));
  EXPECT_TRUE(parseResult.hasValue());

  // When EXPIRES param not written (value=0), parser should default to 0
  EXPECT_EQ(parseResult->expires, std::chrono::milliseconds(0));
  EXPECT_EQ(parseResult->groupOrder, GroupOrder::NewestFirst);
}

// Test default GroupOrder for Publish when param not present
TEST_P(MoQFramerV16PlusTest, PublishDefaultGroupOrder) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  PublishRequest publishRequest;
  publishRequest.requestID = RequestID(100);
  publishRequest.fullTrackName =
      FullTrackName({TrackNamespace({"test"}), "pub"});

  auto writeResult = writer_.writePublish(writeBuf, publishRequest);
  EXPECT_TRUE(writeResult.hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());

  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::PUBLISH));

  auto parseResult = parser_.parsePublish(cursor, frameLength(cursor));
  EXPECT_TRUE(parseResult.hasValue());

  // When GROUP_ORDER param is not in params, parser should set to OldestFirst
  EXPECT_EQ(parseResult->groupOrder, GroupOrder::OldestFirst);
}

// Test explicit GroupOrder param overrides default for Publish
TEST_P(MoQFramerV16PlusTest, PublishExplicitGroupOrder) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  PublishRequest publishRequest;
  publishRequest.requestID = RequestID(100);
  publishRequest.fullTrackName =
      FullTrackName({TrackNamespace({"test"}), "pub"});
  setPublisherGroupOrder(publishRequest, GroupOrder::NewestFirst);

  auto writeResult = writer_.writePublish(writeBuf, publishRequest);
  EXPECT_TRUE(writeResult.hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());

  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::PUBLISH));

  auto parseResult = parser_.parsePublish(cursor, frameLength(cursor));
  EXPECT_TRUE(parseResult.hasValue());

  EXPECT_EQ(parseResult->groupOrder, GroupOrder::NewestFirst);
}

// Test default GroupOrder for PublishOk when param not present
// At draft 18+, PUBLISH_OK is sent as REQUEST_OK on a per-request bidi stream;
// parse via parseRequestOk + toPublishOk in that case.
PublishOk roundTripPublishOk(
    MoQFrameWriter& writer,
    MoQFrameParser& parser,
    const PublishOk& publishOk,
    uint64_t majorVersion,
    std::function<size_t(folly::io::Cursor&)> frameLength) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  EXPECT_TRUE(writer.writePublishOk(writeBuf, publishOk).hasValue());
  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  if (majorVersion >= 18) {
    EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::REQUEST_OK));
    auto requestOk = parser.parseRequestOk(
        cursor, frameLength(cursor), FrameType::PUBLISH_OK);
    EXPECT_TRUE(requestOk.hasValue());
    auto parsed = requestOk->toPublishOk(majorVersion);
    EXPECT_TRUE(parsed.hasValue());
    return parsed.value();
  }
  EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::PUBLISH_OK));
  auto parseResult = parser.parsePublishOk(cursor, frameLength(cursor));
  EXPECT_TRUE(parseResult.hasValue());
  return parseResult.value();
}

TEST_P(MoQFramerV16PlusTest, PublishOkDefaultGroupOrder) {
  PublishOk publishOk;
  publishOk.requestID = RequestID(200);
  publishOk.forward = true;
  publishOk.subscriberPriority = 128;
  publishOk.filter = LocationFilter::nextObject();

  auto parsed = roundTripPublishOk(
      writer_,
      parser_,
      publishOk,
      getDraftMajorVersion(GetParam()),
      [this](folly::io::Cursor& c) { return frameLength(c); });
  EXPECT_EQ(parsed.groupOrder, std::nullopt);
}

// Test explicit GroupOrder param overrides default for PublishOk
TEST_P(MoQFramerV16PlusTest, PublishOkExplicitGroupOrder) {
  PublishOk publishOk;
  publishOk.requestID = RequestID(200);
  publishOk.forward = true;
  publishOk.subscriberPriority = 128;
  publishOk.groupOrder =
      GroupOrder::OldestFirst; // Non-default, will be written
  publishOk.filter = LocationFilter::nextObject();

  auto parsed = roundTripPublishOk(
      writer_,
      parser_,
      publishOk,
      getDraftMajorVersion(GetParam()),
      [this](folly::io::Cursor& c) { return frameLength(c); });
  // PUBLISH_OK does not carry GROUP_ORDER in draft 22.
  EXPECT_EQ(
      parsed.groupOrder,
      getDraftMajorVersion(GetParam()) >= 22
          ? std::nullopt
          : std::optional<GroupOrder>(GroupOrder::OldestFirst));
}

// Test default GroupOrder for Fetch when param not present
TEST_P(MoQFramerV16PlusTest, FetchDefaultGroupOrder) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  Fetch fetchRequest(
      RequestID(300),
      FullTrackName({TrackNamespace({"test"}), "fetch"}),
      AbsoluteLocation{5, 10},  // start
      AbsoluteLocation{15, 20}, // end
      kDefaultPriority);        // priority

  auto writeResult = writer_.writeFetch(writeBuf, fetchRequest);
  EXPECT_TRUE(writeResult.hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());

  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::FETCH));

  auto parseResult = parser_.parseFetch(cursor, frameLength(cursor));
  EXPECT_TRUE(parseResult.hasValue());

  // When GROUP_ORDER param is not written, parser should set to OldestFirst
  EXPECT_EQ(parseResult->groupOrder, GroupOrder::OldestFirst);
}

// Test explicit GroupOrder param overrides default for Fetch
TEST_P(MoQFramerV16PlusTest, FetchExplicitGroupOrder) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  Fetch fetchRequest(
      RequestID(300),
      FullTrackName({TrackNamespace({"test"}), "fetch"}),
      AbsoluteLocation{5, 10},  // start
      AbsoluteLocation{15, 20}, // end
      kDefaultPriority,         // priority
      GroupOrder::NewestFirst); // Non-default, will be written

  auto writeResult = writer_.writeFetch(writeBuf, fetchRequest);
  EXPECT_TRUE(writeResult.hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());

  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::FETCH));

  auto parseResult = parser_.parseFetch(cursor, frameLength(cursor));
  EXPECT_TRUE(parseResult.hasValue());

  // Explicit value should be preserved
  EXPECT_EQ(parseResult->groupOrder, GroupOrder::NewestFirst);
}

TEST_P(MoQFramerV16PlusTest, FetchExplicitPriority) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  Fetch fetchRequest(
      RequestID(300),
      FullTrackName({TrackNamespace({"test"}), "fetch"}),
      AbsoluteLocation{5, 10},  // start
      AbsoluteLocation{15, 20}, // end
      7,                        // priority
      GroupOrder::OldestFirst);

  auto writeResult = writer_.writeFetch(writeBuf, fetchRequest);
  EXPECT_TRUE(writeResult.hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());

  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::FETCH));

  auto parseResult = parser_.parseFetch(cursor, frameLength(cursor));
  ASSERT_TRUE(parseResult.hasValue());
  EXPECT_EQ(parseResult->priority, 7);
}

TEST_P(MoQFramerV16PlusTest, ParseFetchObjectHeaderCursorUnderflow) {
  auto emptyBuf = folly::IOBuf::create(0);
  folly::io::Cursor cursor(emptyBuf.get());

  ObjectHeader headerTemplate;
  // Pass length = 1 so remainingLength >= 1 check passes,
  // but cursor has no data to actually read
  size_t length = 1;
  auto parseResult =
      parser_.parseFetchObjectHeader(cursor, length, headerTemplate);

  // Should return PARSE_UNDERFLOW, not crash
  EXPECT_TRUE(parseResult.hasError());
  EXPECT_EQ(parseResult.error(), ErrorCode::PARSE_UNDERFLOW);
}

// Test SubscribeNamespace with forward = false (draft 18+ moves
// SUBSCRIBE_NAMESPACE off the control stream).
TEST_P(MoQFramerV16_17Test, SubscribeNamespaceForwardFalse) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  SubscribeNamespace subscribeNamespace;
  subscribeNamespace.requestID = RequestID(42);
  subscribeNamespace.trackNamespacePrefix =
      TrackNamespace(std::vector<std::string>{"ns", "prefix"});
  subscribeNamespace.forward = false;

  auto writeResult =
      writer_.writeSubscribeNamespace(writeBuf, subscribeNamespace);
  EXPECT_TRUE(writeResult.hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());

  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  EXPECT_EQ(
      frameType->first,
      folly::to_underlying(FrameType::LEGACY_SUBSCRIBE_NAMESPACE));

  auto parseResult =
      parser_.parseSubscribeNamespace(cursor, frameLength(cursor));
  EXPECT_TRUE(parseResult.hasValue());

  // Verify all fields match
  EXPECT_EQ(parseResult->requestID, subscribeNamespace.requestID);
  EXPECT_EQ(
      parseResult->trackNamespacePrefix,
      subscribeNamespace.trackNamespacePrefix);
  EXPECT_EQ(parseResult->forward, subscribeNamespace.forward);
  EXPECT_EQ(parseResult->forward, false);
}

// Test PUBLISH with largest location roundtrips correctly
// (largest is sent as LARGEST_OBJECT parameter, not fixed fields)
TEST_P(MoQFramerV16PlusTest, PublishWithLargestLocation) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  PublishRequest publishRequest;
  publishRequest.requestID = RequestID(100);
  publishRequest.fullTrackName =
      FullTrackName({TrackNamespace({"test"}), "pub"});
  publishRequest.trackAlias = TrackAlias(42);
  setPublisherGroupOrder(publishRequest, GroupOrder::NewestFirst);
  publishRequest.largest = AbsoluteLocation{5, 10};
  publishRequest.forward = true;

  auto writeResult = writer_.writePublish(writeBuf, publishRequest);
  EXPECT_TRUE(writeResult.hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());

  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::PUBLISH));

  auto parseResult = parser_.parsePublish(cursor, frameLength(cursor));
  EXPECT_TRUE(parseResult.hasValue());

  EXPECT_EQ(parseResult->requestID, publishRequest.requestID);
  EXPECT_EQ(parseResult->trackAlias, publishRequest.trackAlias);
  EXPECT_EQ(parseResult->groupOrder, GroupOrder::NewestFirst);
  EXPECT_TRUE(parseResult->largest.has_value());
  EXPECT_EQ(parseResult->largest->group, 5);
  EXPECT_EQ(parseResult->largest->object, 10);
  EXPECT_TRUE(parseResult->forward);
}

// Test PUBLISH without largest location roundtrips correctly
TEST_P(MoQFramerV16PlusTest, PublishWithoutLargestLocation) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  PublishRequest publishRequest;
  publishRequest.requestID = RequestID(101);
  publishRequest.fullTrackName =
      FullTrackName({TrackNamespace({"test"}), "pub"});
  publishRequest.trackAlias = TrackAlias(43);
  publishRequest.largest = std::nullopt;

  auto writeResult = writer_.writePublish(writeBuf, publishRequest);
  EXPECT_TRUE(writeResult.hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());

  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::PUBLISH));

  auto parseResult = parser_.parsePublish(cursor, frameLength(cursor));
  EXPECT_TRUE(parseResult.hasValue());

  EXPECT_EQ(parseResult->requestID, publishRequest.requestID);
  EXPECT_FALSE(parseResult->largest.has_value());
}

// Test SubscribeOk with largest location roundtrips correctly
TEST_P(MoQFramerV16PlusTest, SubscribeOkWithLargestLocation) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  SubscribeOk subscribeOk;
  subscribeOk.requestID = RequestID(42);
  subscribeOk.trackAlias = TrackAlias(1);
  subscribeOk.expires = std::chrono::milliseconds(0);
  subscribeOk.groupOrder = GroupOrder::OldestFirst;
  subscribeOk.largest = AbsoluteLocation{5, 10};

  auto writeResult = writer_.writeSubscribeOk(writeBuf, subscribeOk);
  EXPECT_TRUE(writeResult.hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());

  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::SUBSCRIBE_OK));

  auto parseResult = parser_.parseSubscribeOk(cursor, frameLength(cursor));
  EXPECT_TRUE(parseResult.hasValue());

  EXPECT_TRUE(parseResult->largest.has_value());
  EXPECT_EQ(parseResult->largest->group, 5);
  EXPECT_EQ(parseResult->largest->object, 10);
}

INSTANTIATE_TEST_SUITE_P(
    MoQFramerV16_17Test,
    MoQFramerV16_17Test,
    ::testing::Values(kVersionDraft16, kVersionDraft17),
    moxygen::test::versionName);

// Test Namespace message roundtrip
TEST_P(MoQFramerV16PlusTest, NamespaceRoundtrip) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  Namespace ns;
  ns.trackNamespaceSuffix =
      TrackNamespace(std::vector<std::string>{"suffix", "part"});

  auto writeResult = writer_.writeNamespace(writeBuf, ns);
  EXPECT_TRUE(writeResult.hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());

  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::NAMESPACE));

  auto parseResult = parser_.parseNamespace(cursor, frameLength(cursor));
  EXPECT_TRUE(parseResult.hasValue());

  EXPECT_EQ(parseResult->trackNamespaceSuffix, ns.trackNamespaceSuffix);
}

// Test Namespace message with empty suffix
TEST_P(MoQFramerV16PlusTest, NamespaceEmptySuffix) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  Namespace ns;
  ns.trackNamespaceSuffix = TrackNamespace(std::vector<std::string>{});

  auto writeResult = writer_.writeNamespace(writeBuf, ns);
  EXPECT_TRUE(writeResult.hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());

  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::NAMESPACE));

  auto parseResult = parser_.parseNamespace(cursor, frameLength(cursor));
  EXPECT_TRUE(parseResult.hasValue());

  EXPECT_EQ(parseResult->trackNamespaceSuffix, ns.trackNamespaceSuffix);
}

// Test that a namespace field with length 0 is rejected with PROTOCOL_VIOLATION
TEST_P(MoQFramerV16PlusTest, NamespaceEmptyFieldValueProtocolViolation) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  // Manually construct a NAMESPACE frame with one empty field value:
  //   Frame type: NAMESPACE
  //   Frame length: 2 bytes
  //   Tuple item count: 1
  //   Field 1 length: 0 (empty - violates draft 16 requirement)
  bool error = false;
  size_t size = 0;
  writeVarint(
      writeBuf, folly::to_underlying(FrameType::NAMESPACE), size, error);
  // Frame length (2 bytes): tuple count (1 byte) + field length 0 (1 byte) = 2
  writeBuf.append("\x00\x02", 2);
  // Tuple with 1 item, where the item has length 0
  writeBuf.append("\x01\x00", 2);

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());

  // Skip frame type
  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::NAMESPACE));

  auto parseResult = parser_.parseNamespace(cursor, frameLength(cursor));
  EXPECT_TRUE(parseResult.hasError());
  EXPECT_EQ(parseResult.error(), ErrorCode::PROTOCOL_VIOLATION);
}

// Test NamespaceDone message roundtrip
TEST_P(MoQFramerV16PlusTest, NamespaceDoneRoundtrip) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  NamespaceDone namespaceDone;
  namespaceDone.trackNamespaceSuffix =
      TrackNamespace(std::vector<std::string>{"done", "suffix"});

  auto writeResult = writer_.writeNamespaceDone(writeBuf, namespaceDone);
  EXPECT_TRUE(writeResult.hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());

  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::NAMESPACE_DONE));

  auto parseResult = parser_.parseNamespaceDone(cursor, frameLength(cursor));
  EXPECT_TRUE(parseResult.hasValue());

  EXPECT_EQ(
      parseResult->trackNamespaceSuffix, namespaceDone.trackNamespaceSuffix);
}

// Test SubscribeNamespace with Subscribe Options (drafts 16-17)
TEST_P(MoQFramerV16_17Test, SubscribeNamespaceWithOptions) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  SubscribeNamespace subscribeNamespace;
  subscribeNamespace.requestID = RequestID(100);
  subscribeNamespace.trackNamespacePrefix =
      TrackNamespace(std::vector<std::string>{"test", "namespace"});
  subscribeNamespace.options = SubscribeNamespaceOptions::NAMESPACE;
  subscribeNamespace.forward = true;

  auto writeResult =
      writer_.writeSubscribeNamespace(writeBuf, subscribeNamespace);
  EXPECT_TRUE(writeResult.hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());

  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  EXPECT_EQ(
      frameType->first,
      folly::to_underlying(FrameType::LEGACY_SUBSCRIBE_NAMESPACE));

  auto parseResult =
      parser_.parseSubscribeNamespace(cursor, frameLength(cursor));
  EXPECT_TRUE(parseResult.hasValue());

  EXPECT_EQ(parseResult->requestID, subscribeNamespace.requestID);
  EXPECT_EQ(
      parseResult->trackNamespacePrefix,
      subscribeNamespace.trackNamespacePrefix);
  EXPECT_EQ(parseResult->options, SubscribeNamespaceOptions::NAMESPACE);
  EXPECT_EQ(parseResult->forward, subscribeNamespace.forward);
}

// Test SubscribeNamespace with BOTH option (drafts 16-17)
TEST_P(MoQFramerV16_17Test, SubscribeNamespaceWithBothOption) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  SubscribeNamespace subscribeNamespace;
  subscribeNamespace.requestID = RequestID(200);
  subscribeNamespace.trackNamespacePrefix =
      TrackNamespace(std::vector<std::string>{"both", "test"});
  subscribeNamespace.options = SubscribeNamespaceOptions::BOTH;
  subscribeNamespace.forward = false;

  auto writeResult =
      writer_.writeSubscribeNamespace(writeBuf, subscribeNamespace);
  EXPECT_TRUE(writeResult.hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());

  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  EXPECT_EQ(
      frameType->first,
      folly::to_underlying(FrameType::LEGACY_SUBSCRIBE_NAMESPACE));

  auto parseResult =
      parser_.parseSubscribeNamespace(cursor, frameLength(cursor));
  EXPECT_TRUE(parseResult.hasValue());

  EXPECT_EQ(parseResult->requestID, subscribeNamespace.requestID);
  EXPECT_EQ(
      parseResult->trackNamespacePrefix,
      subscribeNamespace.trackNamespacePrefix);
  EXPECT_EQ(parseResult->options, SubscribeNamespaceOptions::BOTH);
  EXPECT_EQ(parseResult->forward, false);
}

// Test SubscribeNamespace with PUBLISH option (drafts 16-17)
TEST_P(MoQFramerV16_17Test, SubscribeNamespaceWithPublishOption) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  SubscribeNamespace subscribeNamespace;
  subscribeNamespace.requestID = RequestID(300);
  subscribeNamespace.trackNamespacePrefix =
      TrackNamespace(std::vector<std::string>{"publish", "only"});
  subscribeNamespace.options = SubscribeNamespaceOptions::PUBLISH;
  subscribeNamespace.forward = true;

  auto writeResult =
      writer_.writeSubscribeNamespace(writeBuf, subscribeNamespace);
  EXPECT_TRUE(writeResult.hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());

  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  EXPECT_EQ(
      frameType->first,
      folly::to_underlying(FrameType::LEGACY_SUBSCRIBE_NAMESPACE));

  auto parseResult =
      parser_.parseSubscribeNamespace(cursor, frameLength(cursor));
  EXPECT_TRUE(parseResult.hasValue());

  EXPECT_EQ(parseResult->requestID, subscribeNamespace.requestID);
  EXPECT_EQ(
      parseResult->trackNamespacePrefix,
      subscribeNamespace.trackNamespacePrefix);
  EXPECT_EQ(parseResult->options, SubscribeNamespaceOptions::PUBLISH);
  EXPECT_EQ(parseResult->forward, true);
}

// Test RequestError with retryInterval
TEST_P(MoQFramerV16PlusTest, RequestErrorWithRetryInterval) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  RequestError requestError;
  requestError.requestID = RequestID(42);
  requestError.errorCode = RequestErrorCode::INTERNAL_ERROR;
  requestError.reasonPhrase = "temporary failure";
  requestError.retryInterval =
      std::chrono::milliseconds{5000}; // 5 seconds (minus one per spec)

  auto writeResult = writer_.writeRequestError(
      writeBuf, requestError, FrameType::REQUEST_ERROR);
  EXPECT_TRUE(writeResult.hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());

  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::REQUEST_ERROR));

  auto parseResult = parser_.parseRequestError(
      cursor, frameLength(cursor), FrameType::REQUEST_ERROR);
  EXPECT_TRUE(parseResult.hasValue());

  // Draft 18+: requestID is implicit from the bidi stream context and not on
  // the wire; the parser leaves it default-initialized.
  if (getDraftMajorVersion(GetParam()) < 18) {
    EXPECT_EQ(parseResult->requestID, requestError.requestID);
  }
  EXPECT_EQ(parseResult->errorCode, requestError.errorCode);
  EXPECT_EQ(parseResult->retryInterval, requestError.retryInterval);
  EXPECT_EQ(parseResult->reasonPhrase, requestError.reasonPhrase);
}

// Test parsing End of Unknown Range marker (0x10C)
// End of Range markers require varint encoding
TEST_P(MoQFramerV16PlusTest, ParseEndOfUnknownRange) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  // Write FETCH header
  writer_.writeFetchHeader(writeBuf, RequestID(1));

  // Write End of Unknown Range marker (0x10C) + Group ID + Object ID via the
  // version-aware writeVarint (QUIC varint at <17, MoQ varint at >=17).
  size_t size = 0;
  bool error = false;
  writer_.writeVarint(
      writeBuf, kSerializationFlagEndOfUnknownRange, size, error);
  writer_.writeVarint(writeBuf, 5, size, error);  // Group ID
  writer_.writeVarint(writeBuf, 10, size, error); // Object ID
  ASSERT_FALSE(error);

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());

  // Skip FETCH stream header
  auto streamType = quic::follyutils::decodeQuicInteger(cursor);
  EXPECT_EQ(streamType->first, folly::to_underlying(StreamType::FETCH_HEADER));

  auto fetchHeaderResult =
      parser_.parseFetchHeader(cursor, cursor.totalLength());
  EXPECT_TRUE(fetchHeaderResult.hasValue());

  ObjectHeader headerTemplate;
  auto parseResult = parser_.parseFetchObjectHeader(
      cursor, cursor.totalLength(), headerTemplate);

  EXPECT_TRUE(parseResult.hasValue());
  ASSERT_TRUE(
      std::holds_alternative<MoQFrameParser::EndOfRangeMarker>(
          parseResult->value));
  auto& marker = std::get<MoQFrameParser::EndOfRangeMarker>(parseResult->value);
  EXPECT_EQ(marker.groupId, 5);
  EXPECT_EQ(marker.objectId, 10);
  EXPECT_TRUE(marker.isUnknownOrNonexistent);
}

// Test parsing End of Non-Existent Range marker (0x8C)
// End of Range markers require varint encoding
TEST_P(MoQFramerV16PlusTest, ParseEndOfNonExistentRange) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  // Write FETCH header
  writer_.writeFetchHeader(writeBuf, RequestID(1));

  // Write End of Non-Existent Range marker (0x8C) + Group ID + Object ID via
  // the version-aware writeVarint (QUIC varint at <17, MoQ varint at >=17).
  size_t size = 0;
  bool error = false;
  writer_.writeVarint(
      writeBuf, kSerializationFlagEndOfNonExistentRange, size, error);
  writer_.writeVarint(writeBuf, 3, size, error); // Group ID
  writer_.writeVarint(writeBuf, 7, size, error); // Object ID
  ASSERT_FALSE(error);

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());

  // Skip FETCH stream header
  auto streamType = quic::follyutils::decodeQuicInteger(cursor);
  EXPECT_EQ(streamType->first, folly::to_underlying(StreamType::FETCH_HEADER));

  auto fetchHeaderResult =
      parser_.parseFetchHeader(cursor, cursor.totalLength());
  EXPECT_TRUE(fetchHeaderResult.hasValue());

  ObjectHeader headerTemplate;
  auto parseResult = parser_.parseFetchObjectHeader(
      cursor, cursor.totalLength(), headerTemplate);

  EXPECT_TRUE(parseResult.hasValue());
  ASSERT_TRUE(
      std::holds_alternative<MoQFrameParser::EndOfRangeMarker>(
          parseResult->value));
  auto& marker = std::get<MoQFrameParser::EndOfRangeMarker>(parseResult->value);
  EXPECT_EQ(marker.groupId, 3);
  EXPECT_EQ(marker.objectId, 7);
  EXPECT_FALSE(marker.isUnknownOrNonexistent);
}

// Test that invalid serialization flags >= 128 (not 0x8C or 0x10C) cause error
// Values >= 128 require varint encoding
TEST_P(MoQFramerV16PlusTest, ParseInvalidSerializationFlags) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  // Write FETCH header
  writer_.writeFetchHeader(writeBuf, RequestID(1));

  // Write invalid serialization flags (0x80 = 128, which is >= 128 but not
  // 0x8C or 0x10C)
  // 128 as varint: 128 >= 64, so 2-byte encoding: 0x40 | (128 >> 8), 128 & 0xFF
  // = 0x40 | 0, 0x80
  writeBuf.append(folly::IOBuf::copyBuffer("\x40\x80"));

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());

  // Skip FETCH stream header
  auto streamType = quic::follyutils::decodeQuicInteger(cursor);
  EXPECT_EQ(streamType->first, folly::to_underlying(StreamType::FETCH_HEADER));

  auto fetchHeaderResult =
      parser_.parseFetchHeader(cursor, cursor.totalLength());
  EXPECT_TRUE(fetchHeaderResult.hasValue());

  ObjectHeader headerTemplate;
  auto parseResult = parser_.parseFetchObjectHeader(
      cursor, cursor.totalLength(), headerTemplate);

  EXPECT_TRUE(parseResult.hasError());
  EXPECT_EQ(parseResult.error(), ErrorCode::PROTOCOL_VIOLATION);
}

// Test that parsing FETCH object with datagram forwarding preference (bit 0x40)
// succeeds
TEST_P(MoQFramerV16PlusTest, FetchObjectWithDatagramForwardingPreference) {
  // Use the public writeStreamObject API with
  // forwardingPreferenceIsDatagram=true
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  // Write FETCH header using the public API
  auto headerResult = writer_.writeFetchHeader(writeBuf, RequestID(1));
  EXPECT_TRUE(headerResult.hasValue());

  // Create an object header
  ObjectHeader obj(
      1, // group
      2, // subgroup
      3, // id
      5, // priority
      ObjectStatus::NORMAL,
      Extensions({}, {}),
      4 /* length */);

  // Write a FETCH object with forwardingPreferenceIsDatagram = true
  auto objResult = writer_.writeStreamObject(
      writeBuf,
      StreamType::FETCH_HEADER,
      obj,
      folly::IOBuf::copyBuffer("test"),
      true /* forwardingPreferenceIsDatagram */);
  EXPECT_TRUE(objResult.hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());

  // Skip stream type
  auto streamType = quic::follyutils::decodeQuicInteger(cursor);
  EXPECT_TRUE(streamType.has_value());
  EXPECT_EQ(streamType->first, folly::to_underlying(StreamType::FETCH_HEADER));

  // Parse FETCH header
  auto fetchHeaderResult =
      parser_.parseFetchHeader(cursor, cursor.totalLength());
  EXPECT_TRUE(fetchHeaderResult.hasValue());

  // Parse the FETCH object - should succeed with bit 0x40 set
  ObjectHeader headerTemplate;
  auto objParseResult = parser_.parseFetchObjectHeader(
      cursor, cursor.totalLength(), headerTemplate);
  EXPECT_TRUE(objParseResult.hasValue())
      << "FETCH object with datagram forwarding preference (bit 0x40) should "
         "parse successfully";
  auto& objHeader = std::get<ObjectHeader>(objParseResult->value);
  EXPECT_EQ(objHeader.group, 1);
  EXPECT_EQ(objHeader.id, 3);
  EXPECT_EQ(objHeader.status, ObjectStatus::NORMAL);
}

// Test that parsing FETCH object with reserved bit 0x80 set returns error
TEST_P(MoQFramerV16PlusTest, FetchObjectReservedBit0x80ReturnsError) {
  // Manually construct a FETCH object with bit 0x80 set
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  // Write FETCH header
  writer_.writeFetchHeader(writeBuf, RequestID(1));

  // Now write a malformed FETCH object with reserved bit 0x80 set
  // Flags are varint-encoded. 0x80 (128) as QUIC varint:
  // 128 >= 64, so 2-byte encoding: 0x40 | (128 >> 8), 128 & 0xFF = 0x40, 0x80
  writeBuf.append(folly::IOBuf::copyBuffer("\x40\x80"));

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());

  // Skip stream type
  auto parsedStreamType = quic::follyutils::decodeQuicInteger(cursor);
  EXPECT_TRUE(parsedStreamType.has_value());

  auto fetchHeaderResult =
      parser_.parseFetchHeader(cursor, cursor.totalLength());
  EXPECT_TRUE(fetchHeaderResult.hasValue());

  ObjectHeader headerTemplate;
  auto objParseResult = parser_.parseFetchObjectHeader(
      cursor, cursor.totalLength(), headerTemplate);
  EXPECT_TRUE(objParseResult.hasError())
      << "Should return error when reserved bit 0x80 is set";
  EXPECT_EQ(objParseResult.error(), ErrorCode::PROTOCOL_VIOLATION);
}

// Regression test: calculateExtensionVectorSize must account for delta-encoded
// extension types.
TEST_P(MoQFramerV16PlusTest, ExtensionBlockLengthWithDeltaEncoding) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  // Use large extension types with small deltas between them.
  std::vector<Extension> exts = {
      Extension{765966, 1}, // 4-byte varint absolute
      Extension{765968, 2}, // delta=2, 1-byte varint
      Extension{765970, 3}, // delta=2, 1-byte varint
  };

  ObjectHeader obj(
      2, // group
      3, // subgroup
      4, // id
      5, // priority
      ObjectStatus::NORMAL,
      Extensions(exts, {}),
      4); // length

  auto streamType =
      getSubgroupStreamType(GetParam(), SubgroupIDFormat::Present, true, false);
  auto res = writer_.writeSubgroupHeader(
      writeBuf, TrackAlias(1), obj, SubgroupOptions{.hasExtensions = true});
  ASSERT_TRUE(res.hasValue());
  res = writer_.writeStreamObject(
      writeBuf, streamType, obj, folly::IOBuf::copyBuffer("AAAA"));
  ASSERT_TRUE(res.hasValue());

  // Parse back
  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  auto parsedStreamType = quic::follyutils::decodeQuicInteger(cursor);
  ASSERT_TRUE(parsedStreamType.has_value());
  EXPECT_EQ(StreamType(parsedStreamType->first), streamType);
  auto sgOptions = getSubgroupOptions(GetParam(), streamType);
  auto hdrRes =
      parser_.parseSubgroupHeader(cursor, cursor.totalLength(), sgOptions);
  ASSERT_TRUE(hdrRes.hasValue());

  auto objRes = parser_.parseSubgroupObjectHeader(
      cursor, cursor.totalLength(), hdrRes->value.objectHeader, sgOptions);
  ASSERT_TRUE(objRes.hasValue())
      << "Object should parse successfully (delta-encoded extensions)";
  EXPECT_EQ(objRes->value.group, 2);
  EXPECT_EQ(objRes->value.id, 4);
  EXPECT_EQ(objRes->value.priority, 5);
  EXPECT_EQ(objRes->value.status, ObjectStatus::NORMAL);
  EXPECT_EQ(*objRes->value.length, 4);
  ASSERT_EQ(objRes->value.extensions.size(), 3);
  EXPECT_EQ(objRes->value.extensions.getMutableExtensions()[0].type, 765966);
  EXPECT_EQ(objRes->value.extensions.getMutableExtensions()[0].intValue, 1);
  EXPECT_EQ(objRes->value.extensions.getMutableExtensions()[1].type, 765968);
  EXPECT_EQ(objRes->value.extensions.getMutableExtensions()[1].intValue, 2);
  EXPECT_EQ(objRes->value.extensions.getMutableExtensions()[2].type, 765970);
  EXPECT_EQ(objRes->value.extensions.getMutableExtensions()[2].intValue, 3);
}

// Verify calculateExtensionVectorSize matches actual written size for
// delta-encoded extensions.
TEST_P(MoQFramerV16PlusTest, CalculateExtensionVectorSizeMatchesWritten) {
  // Extensions with large types that benefit from delta encoding
  std::vector<Extension> exts = {
      Extension{100000, 42},
      Extension{100002, 99},
      Extension{100004, 7},
  };
  Extensions extensions(exts, {});

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  size_t size = 0;
  bool error = false;
  writer_.writeExtensions(writeBuf, extensions, size, error);
  ASSERT_FALSE(error);

  auto buffer = writeBuf.move();
  auto totalWritten = buffer->computeChainDataLength();

  // The length prefix varint encodes the extension block size.
  // Parse it to get the declared block length.
  folly::io::Cursor cursor(buffer.get());
  auto blockLen = quic::follyutils::decodeQuicInteger(cursor);
  ASSERT_TRUE(blockLen.has_value());

  // The remaining bytes after the length prefix should exactly equal
  // the declared block length.
  auto remainingBytes = cursor.totalLength();
  EXPECT_EQ(blockLen->first, remainingBytes)
      << "Extension block length prefix must match actual extension data size";

  // Also verify the extensions parse correctly
  ObjectHeader obj;
  size_t parseLen = totalWritten;
  folly::io::Cursor parseCursor(buffer.get());
  auto parseResult = parser_.parseExtensions(parseCursor, parseLen, obj);
  ASSERT_TRUE(parseResult.hasValue()) << "Extensions should parse successfully";
  EXPECT_EQ(obj.extensions.size(), 3);
}

INSTANTIATE_TEST_SUITE_P(
    MoQFramerV16PlusTest,
    MoQFramerV16PlusTest,
    ::testing::Values(kVersionDraft16, kVersionDraft18, kVersionDraft22),
    moxygen::test::versionName);

// ===========================================================================
// Draft 18+ tests: SUBSCRIBE_NAMESPACE / SUBSCRIBE_TRACKS split
// ===========================================================================

class MoQFramerV18Test : public ::testing::Test {
 public:
  void SetUp() override {
    parser_.initializeVersion(kVersionDraft18);
    writer_.initializeVersion(kVersionDraft18);
  }

 protected:
  MoQFrameParser parser_;
  MoQFrameWriter writer_;

  size_t frameLength(folly::io::Cursor& cursor) {
    if (!cursor.canAdvance(2)) {
      throw std::runtime_error("Cannot read frame length");
    }
    size_t res = cursor.readBE<uint16_t>();
    if (!cursor.canAdvance(res)) {
      throw std::runtime_error("Frame length exceeds available data");
    }
    return res;
  }
};

TEST_F(MoQFramerV18Test, PaddingTypesAreDraft18Only) {
  EXPECT_TRUE(isPaddingStreamType(
      kVersionDraft18, folly::to_underlying(StreamType::PADDING)));
  EXPECT_FALSE(isPaddingStreamType(
      kVersionDraft17, folly::to_underlying(StreamType::PADDING)));

  EXPECT_TRUE(isPaddingDatagramType(
      kVersionDraft18, folly::to_underlying(DatagramType::PADDING)));
  EXPECT_FALSE(isPaddingDatagramType(
      kVersionDraft17, folly::to_underlying(DatagramType::PADDING)));
}

TEST_F(MoQFramerV18Test, WritePaddingStream) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  auto result = writer_.writePaddingStream(writeBuf, 3);

  ASSERT_TRUE(result.hasValue());
  auto serialized = writeBuf.move();
  EXPECT_EQ(*result, serialized->computeChainDataLength());
  folly::io::Cursor cursor(serialized.get());
  auto type = parser_.decodeVarint(cursor);
  ASSERT_TRUE(type.has_value());
  EXPECT_EQ(type->first, folly::to_underlying(StreamType::PADDING));

  size_t remainingLength = cursor.totalLength();
  EXPECT_TRUE(parsePaddingData(cursor, remainingLength).hasValue());
  EXPECT_EQ(remainingLength, 0);
  EXPECT_EQ(cursor.totalLength(), 0);
}

TEST_F(MoQFramerV18Test, WritePaddingDatagram) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  auto result = writer_.writePaddingDatagram(writeBuf, 0);

  ASSERT_TRUE(result.hasValue());
  auto serialized = writeBuf.move();
  EXPECT_EQ(*result, serialized->computeChainDataLength());
  folly::io::Cursor cursor(serialized.get());
  auto type = parser_.decodeVarint(cursor);
  ASSERT_TRUE(type.has_value());
  EXPECT_EQ(type->first, folly::to_underlying(DatagramType::PADDING));

  size_t remainingLength = cursor.totalLength();
  EXPECT_TRUE(parsePaddingData(cursor, remainingLength).hasValue());
  EXPECT_EQ(remainingLength, 0);
}

TEST_F(MoQFramerV18Test, DatagramEndOfGroupRoundTrips) {
  // Regression test: the END_OF_GROUP bit must survive serialize -> parse.
  for (bool endOfGroup : {false, true}) {
    folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
    auto result = writer_.writeDatagramObject(
        writeBuf,
        TrackAlias(22), // trackAlias
        {33,            // group
         0,             // subgroup
         44,            // id
         55,            // priority
         ObjectStatus::NORMAL,
         noExtensions(),
         8},
        folly::IOBuf::copyBuffer("datagram"),
        endOfGroup);
    ASSERT_TRUE(result.hasValue());
    auto serialized = writeBuf.move();

    // The END_OF_GROUP bit (0x2) must actually be present in the first wire
    // byte (the datagram type varint) when endOfGroup is set.
    uint8_t firstWireByte = *serialized->data();
    EXPECT_EQ(bool(firstWireByte & DG_HAS_END_OF_GROUP), endOfGroup)
        << "wire byte=0x" << std::hex << int(firstWireByte)
        << " endOfGroup=" << std::dec << endOfGroup;

    folly::io::Cursor cursor(serialized.get());
    auto dgType = parser_.decodeVarint(cursor);
    ASSERT_TRUE(dgType.has_value());
    EXPECT_EQ(
        dgType->first,
        folly::to_underlying(
            getDatagramType(kVersionDraft18, false, false, endOfGroup, false)));
    auto length = cursor.totalLength();
    auto parseResult = parser_.parseDatagramObjectHeader(
        cursor, DatagramType(dgType->first), length);
    ASSERT_TRUE(parseResult.hasValue());
    EXPECT_EQ(parseResult->endOfGroup, endOfGroup)
        << "END_OF_GROUP bit lost for endOfGroup=" << endOfGroup;
  }
}

TEST_F(MoQFramerV18Test, PaddingDataRejectsNonZeroBytes) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  const uint8_t invalidPadding[] = {0x00, 0x01};
  writeBuf.append(invalidPadding, sizeof(invalidPadding));

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  size_t remainingLength = serialized->computeChainDataLength();
  auto result = parsePaddingData(cursor, remainingLength);

  ASSERT_TRUE(result.hasError());
  EXPECT_EQ(result.error(), ErrorCode::PROTOCOL_VIOLATION);
}

TEST_F(MoQFramerV18Test, Draft17WriterRejectsPadding) {
  MoQFrameWriter draft17Writer;
  draft17Writer.initializeVersion(kVersionDraft17);
  folly::IOBufQueue streamBuf{folly::IOBufQueue::cacheChainLength()};
  folly::IOBufQueue datagramBuf{folly::IOBufQueue::cacheChainLength()};

  EXPECT_TRUE(draft17Writer.writePaddingStream(streamBuf, 1).hasError());
  EXPECT_TRUE(draft17Writer.writePaddingDatagram(datagramBuf, 1).hasError());
  EXPECT_TRUE(streamBuf.empty());
  EXPECT_TRUE(datagramBuf.empty());
}

TEST_F(MoQFramerV18Test, PublishOkUsesRequestOkWireType) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  PublishOk publishOk;
  auto majorVersion = getDraftMajorVersion(kVersionDraft18);
  publishOk.requestID = RequestID(55);
  publishOk.forward = false;
  publishOk.subscriberPriority = 42;
  publishOk.groupOrder = GroupOrder::NewestFirst;
  publishOk.filter = LocationFilter::range({3, 4}, 9);
  publishOk.params.setMajorVersion(majorVersion);
  ASSERT_TRUE(
      publishOk.params
          .insertParam(Parameter(
              folly::to_underlying(TrackRequestParamKey::NEW_GROUP_REQUEST),
              uint64_t(11)))
          .hasValue());
  ASSERT_TRUE(publishOk.params
                  .insertParam(Parameter(
                      folly::to_underlying(TrackRequestParamKey::EXPIRES),
                      uint64_t(1234)))
                  .hasValue());
  ASSERT_TRUE(publishOk.params
                  .insertParam(Parameter(
                      folly::to_underlying(
                          TrackRequestParamKey::OBJECT_DELIVERY_TIMEOUT),
                      uint64_t(1000)))
                  .hasValue());
  ASSERT_TRUE(publishOk.params
                  .insertParam(Parameter(
                      folly::to_underlying(
                          TrackRequestParamKey::SUBGROUP_DELIVERY_TIMEOUT),
                      uint64_t(2000)))
                  .hasValue());

  auto writeResult = writer_.writePublishOk(writeBuf, publishOk);
  ASSERT_TRUE(writeResult.hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  ASSERT_TRUE(frameType.has_value());
  EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::REQUEST_OK));

  auto requestOk = parser_.parseRequestOk(
      cursor, frameLength(cursor), FrameType::REQUEST_OK);
  ASSERT_TRUE(requestOk.hasValue());
  EXPECT_EQ(
      getFirstIntParam(
          requestOk->params, TrackRequestParamKey::NEW_GROUP_REQUEST),
      uint64_t(11));
  EXPECT_EQ(
      getFirstIntParam(requestOk->params, TrackRequestParamKey::EXPIRES),
      std::nullopt);
  EXPECT_EQ(
      getFirstIntParam(
          requestOk->params, TrackRequestParamKey::OBJECT_DELIVERY_TIMEOUT),
      uint64_t(1000));
  EXPECT_EQ(
      getFirstIntParam(
          requestOk->params, TrackRequestParamKey::SUBGROUP_DELIVERY_TIMEOUT),
      uint64_t(2000));

  auto countRequestSpecificParam = [](const std::vector<Parameter>& params,
                                      TrackRequestParamKey key) {
    size_t count = 0;
    auto keyValue = folly::to_underlying(key);
    for (const auto& param : params) {
      if (param.key == keyValue) {
        ++count;
      }
    }
    return count;
  };
  EXPECT_EQ(
      countRequestSpecificParam(
          requestOk->requestSpecificParams,
          TrackRequestParamKey::NEW_GROUP_REQUEST),
      0);
  EXPECT_EQ(
      countRequestSpecificParam(
          requestOk->requestSpecificParams, TrackRequestParamKey::EXPIRES),
      1);

  auto parsed = requestOk->toPublishOk(majorVersion);
  ASSERT_TRUE(parsed.hasValue());
  const auto& parsedPublishOk = parsed.value();
  // Draft 18+ omits request_id from the REQUEST_OK wire format; it is implicit
  // from the bidi stream the response arrives on, so the framer round-trip does
  // not preserve it (the codec substitutes the stream's id on ingress).
  EXPECT_EQ(parsedPublishOk.requestID, RequestID(0));
  EXPECT_EQ(parsedPublishOk.forward, publishOk.forward);
  EXPECT_EQ(parsedPublishOk.subscriberPriority, publishOk.subscriberPriority);
  EXPECT_EQ(parsedPublishOk.groupOrder, publishOk.groupOrder);
  EXPECT_EQ(parsedPublishOk.filter, publishOk.filter);
  EXPECT_EQ(
      getFirstIntParam(
          parsedPublishOk.params, TrackRequestParamKey::NEW_GROUP_REQUEST),
      uint64_t(11));
  EXPECT_EQ(
      getFirstIntParam(parsedPublishOk.params, TrackRequestParamKey::EXPIRES),
      uint64_t(1234));
  EXPECT_EQ(
      getFirstIntParam(
          parsedPublishOk.params,
          TrackRequestParamKey::OBJECT_DELIVERY_TIMEOUT),
      uint64_t(1000));
  EXPECT_EQ(
      getFirstIntParam(
          parsedPublishOk.params,
          TrackRequestParamKey::SUBGROUP_DELIVERY_TIMEOUT),
      uint64_t(2000));
}

TEST_F(MoQFramerV18Test, RequestOkToPublishOkRejectsNonPublishOkParams) {
  RequestOk requestOk;
  requestOk.requestID = RequestID(55);
  requestOk.requestSpecificParams.emplace_back(
      folly::to_underlying(TrackRequestParamKey::LARGEST_OBJECT),
      std::optional<AbsoluteLocation>(AbsoluteLocation{3, 4}));

  auto parsed = requestOk.toPublishOk(getDraftMajorVersion(kVersionDraft18));
  EXPECT_TRUE(parsed.hasError());
  EXPECT_EQ(parsed.error(), ErrorCode::PROTOCOL_VIOLATION);
}

TEST(MoQFramerV22Test, PublishOkCarriesOnlyExpires) {
  constexpr uint64_t kExpiresMs = 1234;
  MoQFrameWriter writer;
  MoQFrameParser parser;
  writer.initializeVersion(kVersionDraft22);
  parser.initializeVersion(kVersionDraft22);

  PublishOk publishOk;
  publishOk.requestID = RequestID(55);
  publishOk.forward = false;
  publishOk.subscriberPriority = 42;
  publishOk.groupOrder = GroupOrder::NewestFirst;
  publishOk.filter = LocationFilter::range(AbsoluteLocation{3, 4}, uint64_t(9));
  publishOk.params.setMajorVersion(18);
  ASSERT_TRUE(
      publishOk.params
          .insertParam(Parameter(
              folly::to_underlying(TrackRequestParamKey::EXPIRES), kExpiresMs))
          .hasValue());
  ASSERT_TRUE(publishOk.params
                  .insertParam(Parameter(
                      folly::to_underlying(
                          TrackRequestParamKey::OBJECT_DELIVERY_TIMEOUT),
                      uint64_t(1000)))
                  .hasValue());
  ASSERT_TRUE(
      publishOk.params
          .insertParam(Parameter(
              folly::to_underlying(TrackRequestParamKey::NEW_GROUP_REQUEST),
              uint64_t(11)))
          .hasValue());

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  ASSERT_TRUE(writer.writePublishOk(writeBuf, publishOk).hasValue());
  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  const auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  ASSERT_TRUE(frameType.has_value());
  EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::REQUEST_OK));

  ASSERT_TRUE(cursor.canAdvance(sizeof(uint16_t)));
  const auto frameLength = cursor.readBE<uint16_t>();
  const auto requestOk =
      parser.parseRequestOk(cursor, frameLength, FrameType::PUBLISH_OK);
  ASSERT_TRUE(requestOk.hasValue());
  EXPECT_TRUE(requestOk->params.empty());
  ASSERT_EQ(requestOk->requestSpecificParams.size(), 1);
  EXPECT_EQ(
      requestOk->requestSpecificParams.front().key,
      folly::to_underlying(TrackRequestParamKey::EXPIRES));
  EXPECT_EQ(requestOk->requestSpecificParams.front().asUint64, kExpiresMs);

  const auto parsed =
      requestOk->toPublishOk(getDraftMajorVersion(kVersionDraft22));
  ASSERT_TRUE(parsed.hasValue());
  EXPECT_TRUE(parsed->forward);
  EXPECT_EQ(parsed->subscriberPriority, kDefaultPriority);
  EXPECT_EQ(parsed->groupOrder, std::nullopt);
  EXPECT_EQ(
      getFirstIntParam(parsed->params, TrackRequestParamKey::EXPIRES),
      kExpiresMs);
  EXPECT_EQ(
      getFirstIntParam(
          parsed->params, TrackRequestParamKey::OBJECT_DELIVERY_TIMEOUT),
      std::nullopt);
  EXPECT_EQ(
      getFirstIntParam(parsed->params, TrackRequestParamKey::NEW_GROUP_REQUEST),
      std::nullopt);
}

TEST(MoQFramerV22Test, PublishOkRejectsSubscriptionParameters) {
  RequestOk requestOk;
  requestOk.requestSpecificParams.emplace_back(
      folly::to_underlying(TrackRequestParamKey::FORWARD), uint64_t(0));

  const auto parsed =
      requestOk.toPublishOk(getDraftMajorVersion(kVersionDraft22));
  ASSERT_TRUE(parsed.hasError());
  EXPECT_EQ(parsed.error(), ErrorCode::PROTOCOL_VIOLATION);
}

TEST_F(MoQFramerV18Test, PublishOkWireTypeRejected) {
  MoQFrameWriter draft17Writer;
  draft17Writer.initializeVersion(kVersionDraft17);
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  PublishOk publishOk;
  publishOk.requestID = RequestID(55);
  auto writeResult = draft17Writer.writePublishOk(writeBuf, publishOk);
  ASSERT_TRUE(writeResult.hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  ASSERT_TRUE(frameType.has_value());
  EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::PUBLISH_OK));

  auto parsed = parser_.parsePublishOk(cursor, frameLength(cursor));
  ASSERT_TRUE(parsed.hasError());
  EXPECT_EQ(parsed.error(), ErrorCode::PROTOCOL_VIOLATION);
}

// Draft 18 renumbers SUBSCRIBE_NAMESPACE on the wire from 0x11 to 0x50 and
// drops the Subscribe Options + Forward fields from the message body.
TEST_F(MoQFramerV18Test, SubscribeNamespaceUsesNewWireTypeAndOmitsOptions) {
  SubscribeNamespace req;
  req.requestID = RequestID(42);
  req.trackNamespacePrefix =
      TrackNamespace(std::vector<std::string>{"example.com", "meeting=123"});
  // These pre-18 fields must be ignored on the wire.
  req.options = SubscribeNamespaceOptions::PUBLISH;
  req.forward = false;

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  ASSERT_TRUE(writer_.writeSubscribeNamespace(writeBuf, req).hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());

  auto wireType = decodeMoQVarint(cursor);
  ASSERT_TRUE(wireType.has_value());
  EXPECT_EQ(wireType->first, 0x50u);

  auto bodyLen = frameLength(cursor);
  auto parsed = parser_.parseSubscribeNamespace(cursor, bodyLen);
  ASSERT_TRUE(parsed.hasValue());

  EXPECT_EQ(parsed->requestID, req.requestID);
  EXPECT_EQ(parsed->trackNamespacePrefix, req.trackNamespacePrefix);
  // Defaults are restored on the parse side because the fields aren't on the
  // wire in draft 18. v18 SUBSCRIBE_NAMESPACE is NAMESPACE-only — PUBLISH
  // fan-out moved to the new SUBSCRIBE_TRACKS message.
  EXPECT_EQ(parsed->options, SubscribeNamespaceOptions::NAMESPACE);
  EXPECT_EQ(parsed->forward, true);
}

TEST_F(MoQFramerV18Test, SubscribeTracksRoundtrip) {
  SubscribeTracks req;
  req.requestID = RequestID(7);
  req.trackNamespacePrefix =
      TrackNamespace(std::vector<std::string>{"example.com", "live"});
  req.forward = true;

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  ASSERT_TRUE(writer_.writeSubscribeTracks(writeBuf, req).hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());

  auto wireType = decodeMoQVarint(cursor);
  ASSERT_TRUE(wireType.has_value());
  EXPECT_EQ(wireType->first, folly::to_underlying(FrameType::SUBSCRIBE_TRACKS));
  EXPECT_EQ(wireType->first, 0x51u);

  auto bodyLen = frameLength(cursor);
  auto parsed = parser_.parseSubscribeTracks(cursor, bodyLen);
  ASSERT_TRUE(parsed.hasValue());

  EXPECT_EQ(parsed->requestID, req.requestID);
  EXPECT_EQ(parsed->trackNamespacePrefix, req.trackNamespacePrefix);
  EXPECT_EQ(parsed->forward, true);
}

TEST_F(MoQFramerV18Test, SubscribeTracksForwardFalseSerializedAsParameter) {
  SubscribeTracks req;
  req.requestID = RequestID(99);
  req.trackNamespacePrefix =
      TrackNamespace(std::vector<std::string>{"announce-only"});
  req.forward = false;

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  ASSERT_TRUE(writer_.writeSubscribeTracks(writeBuf, req).hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  ASSERT_TRUE(decodeMoQVarint(cursor).has_value());

  auto bodyLen = frameLength(cursor);
  auto parsed = parser_.parseSubscribeTracks(cursor, bodyLen);
  ASSERT_TRUE(parsed.hasValue());
  EXPECT_EQ(parsed->forward, false);
}

// Draft 18+ REQUEST_ERROR carries a Redirect structure when errorCode ==
// REDIRECT. Verify round-trip of a fully-populated Redirect.
TEST_F(MoQFramerV18Test, RequestErrorRedirectRoundtrip) {
  RequestError requestError;
  requestError.requestID = RequestID(7);
  requestError.errorCode = RequestErrorCode::REDIRECT;
  requestError.reasonPhrase = "moved";
  requestError.retryInterval = std::chrono::milliseconds{1};
  Redirect redirect;
  redirect.connectUri = "https://relay.example.com/moq";
  redirect.fullTrackName.trackNamespace =
      TrackNamespace(std::vector<std::string>{"example.com", "live"});
  redirect.fullTrackName.trackName = "alt-track";
  requestError.redirect = redirect;

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  ASSERT_TRUE(
      writer_
          .writeRequestError(writeBuf, requestError, FrameType::REQUEST_ERROR)
          .hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  auto frameType = decodeMoQVarint(cursor);
  ASSERT_TRUE(frameType.has_value());
  EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::REQUEST_ERROR));

  auto bodyLen = frameLength(cursor);
  auto parsed =
      parser_.parseRequestError(cursor, bodyLen, FrameType::REQUEST_ERROR);
  ASSERT_TRUE(parsed.hasValue());

  // Draft 18+ omits request_id from REQUEST_ERROR (implicit from the bidi
  // stream); the framer round-trip leaves it at the default.
  EXPECT_EQ(parsed->requestID, RequestID(0));
  EXPECT_EQ(parsed->errorCode, RequestErrorCode::REDIRECT);
  EXPECT_EQ(parsed->reasonPhrase, requestError.reasonPhrase);
  EXPECT_EQ(parsed->retryInterval, requestError.retryInterval);
  ASSERT_TRUE(parsed->redirect.has_value());
  EXPECT_EQ(parsed->redirect->connectUri, redirect.connectUri);
  EXPECT_EQ(
      parsed->redirect->fullTrackName.trackNamespace,
      redirect.fullTrackName.trackNamespace);
  EXPECT_EQ(
      parsed->redirect->fullTrackName.trackName,
      redirect.fullTrackName.trackName);
}

// When errorCode == REDIRECT but no Redirect is supplied, the writer
// must refuse — silently substituting an empty Redirect would hide a
// caller bug and produce a misleading on-wire message. Callers that
// genuinely want "reuse current session URI / original Full Track Name"
// must set `redirect` to a default-constructed Redirect explicitly.
TEST_F(MoQFramerV18Test, RequestErrorRedirectWithoutRedirectIsRejected) {
  RequestError requestError;
  requestError.requestID = RequestID(3);
  requestError.errorCode = RequestErrorCode::REDIRECT;
  requestError.reasonPhrase = "";
  requestError.retryInterval = std::chrono::milliseconds{0};
  // Intentionally leave requestError.redirect unset.

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  EXPECT_FALSE(
      writer_
          .writeRequestError(writeBuf, requestError, FrameType::REQUEST_ERROR)
          .hasValue());
}

// Per draft-ietf-moq-transport-18 §10.6.2, REDIRECT is only permitted in
// response to SUBSCRIBE, FETCH, TRACK_STATUS, PUBLISH_NAMESPACE and
// SUBSCRIBE_NAMESPACE. The framer does not know that original request
// context for v18+ REQUEST_ERROR; session-layer validation handles it.
TEST_F(MoQFramerV18Test, RequestErrorRedirectDoesNotValidateRequestType) {
  RequestError requestError;
  requestError.requestID = RequestID(1);
  requestError.errorCode = RequestErrorCode::REDIRECT;
  requestError.reasonPhrase = "";
  requestError.retryInterval = std::chrono::milliseconds{0};
  requestError.redirect = Redirect{};

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  EXPECT_TRUE(
      writer_
          .writeRequestError(writeBuf, requestError, FrameType::PUBLISH_ERROR)
          .hasValue());
  EXPECT_TRUE(writer_
                  .writeRequestError(
                      writeBuf, requestError, FrameType::SUBSCRIBE_UPDATE)
                  .hasValue());
}

// The parser only decodes REQUEST_ERROR bytes. It cannot decide whether a
// REDIRECT is valid for the original request; session-layer enforcement handles
// that using pending request state.
TEST_F(MoQFramerV18Test, ParseRequestErrorDoesNotValidateRequestType) {
  // Hand-craft a REQUEST_ERROR body with errorCode == REDIRECT and a
  // valid Redirect payload.
  RequestError requestError;
  requestError.requestID = RequestID(42);
  requestError.errorCode = RequestErrorCode::REDIRECT;
  requestError.reasonPhrase = "moved";
  requestError.retryInterval = std::chrono::milliseconds{0};
  requestError.redirect = Redirect{};

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  ASSERT_TRUE(
      writer_.writeRequestError(writeBuf, requestError, FrameType::FETCH_ERROR)
          .hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  ASSERT_TRUE(decodeMoQVarint(cursor).has_value()); // frame type
  auto bodyLen = frameLength(cursor);

  // Parsing the same bytes as if they were a PUBLISH_ERROR still succeeds:
  // request-type redirect validation requires session context.
  auto parsed =
      parser_.parseRequestError(cursor, bodyLen, FrameType::PUBLISH_ERROR);
  ASSERT_TRUE(parsed.hasValue());
  EXPECT_EQ(parsed->errorCode, RequestErrorCode::REDIRECT);
  EXPECT_TRUE(parsed->redirect.has_value());
}

// When errorCode is anything other than REDIRECT, no Redirect bytes are
// written, and the parsed RequestError has no redirect.
TEST_F(MoQFramerV18Test, RequestErrorNonRedirectOmitsRedirect) {
  RequestError requestError;
  requestError.requestID = RequestID(9);
  requestError.errorCode = RequestErrorCode::INTERNAL_ERROR;
  requestError.reasonPhrase = "boom";
  requestError.retryInterval = std::chrono::milliseconds{0};
  // Set redirect anyway to confirm the writer ignores it for non-REDIRECT.
  Redirect redirect;
  redirect.connectUri = "ignored";
  requestError.redirect = redirect;

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  ASSERT_TRUE(
      writer_
          .writeRequestError(writeBuf, requestError, FrameType::REQUEST_ERROR)
          .hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  auto frameType = decodeMoQVarint(cursor);
  ASSERT_TRUE(frameType.has_value());

  auto bodyLen = frameLength(cursor);
  auto parsed =
      parser_.parseRequestError(cursor, bodyLen, FrameType::REQUEST_ERROR);
  ASSERT_TRUE(parsed.hasValue());
  EXPECT_FALSE(parsed->redirect.has_value());
}

TEST_F(MoQFramerV18Test, PublishBlockedRoundtrip) {
  PublishBlocked req;
  req.trackNamespaceSuffix =
      TrackNamespace(std::vector<std::string>{"sports", "soccer"});
  req.trackName = "highlights";

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  ASSERT_TRUE(writer_.writePublishBlocked(writeBuf, req).hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());

  auto wireType = decodeMoQVarint(cursor);
  ASSERT_TRUE(wireType.has_value());
  EXPECT_EQ(wireType->first, folly::to_underlying(FrameType::PUBLISH_BLOCKED));
  EXPECT_EQ(wireType->first, 0xFu);

  auto bodyLen = frameLength(cursor);
  auto parsed = parser_.parsePublishBlocked(cursor, bodyLen);
  ASSERT_TRUE(parsed.hasValue());

  EXPECT_EQ(parsed->trackNamespaceSuffix, req.trackNamespaceSuffix);
  EXPECT_EQ(parsed->trackName, req.trackName);
}

// Draft 18 added a Track Properties block at the end of REQUEST_OK. Verify
// that a populated TRACK_STATUS_OK round-trips its Track Properties through
// the wire and back into the TrackStatusOk struct.
TEST_F(MoQFramerV18Test, RequestOkTrackPropertiesRoundtrip) {
  TrackStatusOk trackStatusOk;
  trackStatusOk.requestID = 42;
  trackStatusOk.largest = AbsoluteLocation({3, 7});
  trackStatusOk.groupOrder = GroupOrder::OldestFirst;
  trackStatusOk.expires = std::chrono::milliseconds(2500);
  // Populate Track Properties with a couple of well-known properties.
  trackStatusOk.trackProperties.insertMutableExtension(
      Extension{kPublisherPriorityExtensionType, 100});
  trackStatusOk.trackProperties.insertMutableExtension(
      Extension{kDynamicGroupsExtensionType, 1});

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  ASSERT_TRUE(writer_.writeTrackStatusOk(writeBuf, trackStatusOk).hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  ASSERT_TRUE(frameType.has_value());
  EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::REQUEST_OK));

  auto bodyLen = frameLength(cursor);
  auto result = parser_.parseRequestOk(cursor, bodyLen, FrameType::REQUEST_OK);
  ASSERT_TRUE(result.hasValue());

  auto parsed = result->toTrackStatusOk();
  // Draft 18+ removed requestID from REQUEST_OK; codec sets it from stream ctx.
  EXPECT_EQ(parsed.expires, std::chrono::milliseconds(2500));
  ASSERT_TRUE(parsed.largest.has_value());
  EXPECT_EQ(parsed.largest->group, 3);
  EXPECT_EQ(parsed.largest->object, 7);

  EXPECT_EQ(parsed.trackProperties, trackStatusOk.trackProperties);
}

TEST_F(MoQFramerV18Test, TrackStatusOkGroupOrderFromTrackProperty) {
  TrackStatusOk trackStatusOk;
  trackStatusOk.requestID = 42;
  trackStatusOk.trackProperties.insertMutableExtension(
      Extension{
          kPublisherGroupOrderExtensionType,
          folly::to_underlying(GroupOrder::NewestFirst)});
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  ASSERT_TRUE(writer_.writeTrackStatusOk(writeBuf, trackStatusOk).hasValue());
  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  quic::follyutils::decodeQuicInteger(cursor);

  auto result = parser_.parseRequestOk(
      cursor, frameLength(cursor), FrameType::REQUEST_OK);

  ASSERT_TRUE(result.hasValue());
  EXPECT_EQ(result->toTrackStatusOk().groupOrder, GroupOrder::NewestFirst);
}

TEST_F(MoQFramerV18Test, RequestOkInvalidPublisherGroupOrder) {
  TrackStatusOk trackStatusOk;
  trackStatusOk.requestID = 42;
  trackStatusOk.trackProperties.insertMutableExtension(
      Extension{kPublisherGroupOrderExtensionType, 0});
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  ASSERT_TRUE(writer_.writeTrackStatusOk(writeBuf, trackStatusOk).hasValue());
  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  quic::follyutils::decodeQuicInteger(cursor);

  auto result = parser_.parseRequestOk(
      cursor, frameLength(cursor), FrameType::REQUEST_OK);

  ASSERT_TRUE(result.hasError());
  EXPECT_EQ(result.error(), ErrorCode::PROTOCOL_VIOLATION);
}

// REQUEST_OK with empty Track Properties must not emit any additional bytes
// past the parameter block (the spec encodes "no properties" by the absence
// of bytes — there is no count or length prefix).
TEST_F(MoQFramerV18Test, RequestOkEmptyTrackPropertiesEmitsNoBytes) {
  RequestOk requestOk;
  requestOk.requestID = RequestID(11);
  // trackProperties left empty intentionally.

  folly::IOBufQueue v18Buf{folly::IOBufQueue::cacheChainLength()};
  ASSERT_TRUE(writer_.writeRequestOk(v18Buf, requestOk, FrameType::REQUEST_OK)
                  .hasValue());

  // Draft 18 wire layout is: frame_type + length + num_params. requestID is
  // no longer on the wire (it is implicit from the bidi request stream).
  auto v18Bytes = v18Buf.move();
  folly::io::Cursor cursor(v18Bytes.get());
  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  ASSERT_TRUE(frameType.has_value());
  EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::REQUEST_OK));
  auto bodyLen = frameLength(cursor);
  auto numParams = quic::follyutils::decodeQuicInteger(cursor, bodyLen);
  ASSERT_TRUE(numParams.has_value());
  EXPECT_EQ(numParams->first, 0u);
  EXPECT_EQ(bodyLen, numParams->second);
}

// writeRequestOk must refuse to emit a frame whose semantic frame type is
// anything other than TRACK_STATUS_OK when trackProperties is non-empty - the
// spec requires Track Properties to be empty for those response shorthands.
TEST_F(
    MoQFramerV18Test,
    WriteRequestOkRejectsTrackPropertiesForNonTrackStatus) {
  RequestOk requestOk;
  requestOk.requestID = RequestID(5);
  requestOk.trackProperties.insertMutableExtension(
      Extension{kMaxCacheDurationExtensionType, 30000});

  const std::array<FrameType, 4> nonTrackStatusFrameTypes{
      FrameType::REQUEST_OK,
      FrameType::PUBLISH_NAMESPACE_OK,
      FrameType::SUBSCRIBE_NAMESPACE_OK,
      FrameType::PUBLISH_OK,
  };
  for (auto frameType : nonTrackStatusFrameTypes) {
    folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
    auto result = writer_.writeRequestOk(writeBuf, requestOk, frameType);
    ASSERT_TRUE(result.hasError()) << "Expected write failure for frameType="
                                   << folly::to_underlying(frameType);
    EXPECT_EQ(result.error(), quic::TransportErrorCode::PROTOCOL_VIOLATION);
  }

  // Sanity check: writing TRACK_STATUS_OK with the same trackProperties does
  // succeed so the test isn't accidentally validating the wrong invariant.
  folly::IOBufQueue okBuf{folly::IOBufQueue::cacheChainLength()};
  EXPECT_TRUE(
      writer_.writeRequestOk(okBuf, requestOk, FrameType::TRACK_STATUS_OK)
          .hasValue());
}

// Older drafts (e.g. draft 17) must not serialize or parse Track Properties
// on REQUEST_OK; a TrackStatusOk with trackProperties populated must
// roundtrip without the extra bytes.
TEST(MoQFramerRequestOkTrackProperties, Draft17DoesNotEmitTrackProperties) {
  MoQFrameWriter writer;
  MoQFrameParser parser;
  writer.initializeVersion(kVersionDraft17);
  parser.initializeVersion(kVersionDraft17);

  TrackStatusOk trackStatusOk;
  trackStatusOk.requestID = 1;
  trackStatusOk.largest = AbsoluteLocation({1, 2});
  trackStatusOk.expires = std::chrono::milliseconds(500);
  // Populate trackProperties even though draft 17 should ignore them.
  trackStatusOk.trackProperties.insertMutableExtension(
      Extension{kPublisherPriorityExtensionType, 100});

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  ASSERT_TRUE(writer.writeTrackStatusOk(writeBuf, trackStatusOk).hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  ASSERT_TRUE(quic::follyutils::decodeQuicInteger(cursor).has_value());
  size_t bodyLen = cursor.readBE<uint16_t>();
  auto result = parser.parseRequestOk(cursor, bodyLen, FrameType::REQUEST_OK);
  ASSERT_TRUE(result.hasValue());

  // Draft 17 has no Track Properties on the wire so it parses back as empty.
  EXPECT_TRUE(result->trackProperties.empty());
}

TEST_F(MoQFramerV18Test, FetchObjectDeltaDecodesAscendingOrder) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  writeFetchObjectWithSerializationFlags(
      writeBuf,
      0x1c, // group delta, object delta, priority
      10,
      std::nullopt,
      4,
      7);
  writeFetchObjectWithSerializationFlags(
      writeBuf,
      0x04, // same group, object delta
      std::nullopt,
      std::nullopt,
      3,
      std::nullopt);
  writeFetchObjectWithSerializationFlags(
      writeBuf,
      0x0c, // group delta, object delta
      1,
      std::nullopt,
      2,
      std::nullopt);

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  ObjectHeader headerTemplate;

  auto first = parser_.parseFetchObjectHeader(
      cursor, cursor.totalLength(), headerTemplate);
  ASSERT_TRUE(first.hasValue());
  ASSERT_TRUE(std::holds_alternative<ObjectHeader>(first->value));
  const auto& firstObj = std::get<ObjectHeader>(first->value);
  EXPECT_EQ(firstObj.group, 10);
  EXPECT_EQ(firstObj.id, 4);
  EXPECT_EQ(firstObj.priority, 7);

  auto second = parser_.parseFetchObjectHeader(
      cursor, cursor.totalLength(), headerTemplate);
  ASSERT_TRUE(second.hasValue());
  ASSERT_TRUE(std::holds_alternative<ObjectHeader>(second->value));
  const auto& secondObj = std::get<ObjectHeader>(second->value);
  EXPECT_EQ(secondObj.group, 10);
  EXPECT_EQ(secondObj.id, 7);
  EXPECT_EQ(secondObj.priority, 7);

  auto third = parser_.parseFetchObjectHeader(
      cursor, cursor.totalLength(), headerTemplate);
  ASSERT_TRUE(third.hasValue());
  ASSERT_TRUE(std::holds_alternative<ObjectHeader>(third->value));
  const auto& thirdObj = std::get<ObjectHeader>(third->value);
  EXPECT_EQ(thirdObj.group, 12);
  EXPECT_EQ(thirdObj.id, 2);
}

TEST_F(MoQFramerV18Test, FetchEndOfRangeSetsPriorGroupAndObject) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  writeFetchObjectWithSerializationFlags(
      writeBuf,
      0x1c, // group delta, object delta, priority
      5,
      std::nullopt,
      10,
      7);
  writeMoQVarintTo(writeBuf, kSerializationFlagEndOfUnknownRange);
  writeMoQVarintTo(writeBuf, 5);
  writeMoQVarintTo(writeBuf, 20);
  writeFetchObjectWithSerializationFlags(
      writeBuf,
      0x00, // same group, object ID is prior object ID plus one
      std::nullopt,
      std::nullopt,
      std::nullopt,
      std::nullopt);

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  ObjectHeader headerTemplate;

  auto first = parser_.parseFetchObjectHeader(
      cursor, cursor.totalLength(), headerTemplate);
  ASSERT_TRUE(first.hasValue());

  auto markerResult = parser_.parseFetchObjectHeader(
      cursor, cursor.totalLength(), headerTemplate);
  ASSERT_TRUE(markerResult.hasValue());
  ASSERT_TRUE(
      std::holds_alternative<MoQFrameParser::EndOfRangeMarker>(
          markerResult->value));
  const auto& marker =
      std::get<MoQFrameParser::EndOfRangeMarker>(markerResult->value);
  EXPECT_EQ(marker.groupId, 5);
  EXPECT_EQ(marker.objectId, 20);
  EXPECT_TRUE(marker.isUnknownOrNonexistent);

  auto next = parser_.parseFetchObjectHeader(
      cursor, cursor.totalLength(), headerTemplate);
  ASSERT_TRUE(next.hasValue());
  ASSERT_TRUE(std::holds_alternative<ObjectHeader>(next->value));
  const auto& nextObj = std::get<ObjectHeader>(next->value);
  EXPECT_EQ(nextObj.group, 5);
  EXPECT_EQ(nextObj.id, 21);
  EXPECT_EQ(nextObj.priority, 7);
}

TEST_F(MoQFramerV18Test, FetchObjectDeltaDecodesDescendingOrder) {
  parser_.setFetchGroupOrder(GroupOrder::NewestFirst);
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  writeFetchObjectWithSerializationFlags(
      writeBuf,
      0x1c, // group delta, object delta, priority
      10,
      std::nullopt,
      5,
      9);
  writeFetchObjectWithSerializationFlags(
      writeBuf,
      0x0c, // group delta, object delta
      2,
      std::nullopt,
      1,
      std::nullopt);

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  ObjectHeader headerTemplate;

  auto first = parser_.parseFetchObjectHeader(
      cursor, cursor.totalLength(), headerTemplate);
  ASSERT_TRUE(first.hasValue());
  auto second = parser_.parseFetchObjectHeader(
      cursor, cursor.totalLength(), headerTemplate);
  ASSERT_TRUE(second.hasValue());
  ASSERT_TRUE(std::holds_alternative<ObjectHeader>(second->value));
  const auto& secondObj = std::get<ObjectHeader>(second->value);
  EXPECT_EQ(secondObj.group, 7);
  EXPECT_EQ(secondObj.id, 1);
  EXPECT_EQ(secondObj.priority, 9);
}

TEST_F(MoQFramerV18Test, FetchFirstObjectRequiresGroupAndObjectDeltas) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  writeFetchObjectWithSerializationFlags(
      writeBuf,
      0x18, // group delta and priority, but no object delta
      10,
      std::nullopt,
      std::nullopt,
      7);

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  ObjectHeader headerTemplate;
  auto result = parser_.parseFetchObjectHeader(
      cursor, cursor.totalLength(), headerTemplate);
  ASSERT_TRUE(result.hasError());
  EXPECT_EQ(result.error(), ErrorCode::PROTOCOL_VIOLATION);
}

TEST_F(MoQFramerV18Test, FetchRejectsInvalidSerializationFlagsAbove127) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  writeFetchObjectWithSerializationFlags(
      writeBuf,
      0x1c, // group delta, object delta, priority
      5,
      std::nullopt,
      10,
      7);
  writeMoQVarintTo(writeBuf, 0x100);
  writeMoQVarintTo(writeBuf, 1);

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  ObjectHeader headerTemplate;
  auto first = parser_.parseFetchObjectHeader(
      cursor, cursor.totalLength(), headerTemplate);
  ASSERT_TRUE(first.hasValue());

  auto result = parser_.parseFetchObjectHeader(
      cursor, cursor.totalLength(), headerTemplate);
  ASSERT_TRUE(result.hasError());
  EXPECT_EQ(result.error(), ErrorCode::PROTOCOL_VIOLATION);
}

TEST_F(MoQFramerV18Test, FetchObjectDeltaRejectsDescendingGroupUnderflow) {
  parser_.setFetchGroupOrder(GroupOrder::NewestFirst);
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  writeFetchObjectWithSerializationFlags(
      writeBuf,
      0x1c, // group delta, object delta, priority
      0,
      std::nullopt,
      1,
      7);
  writeFetchObjectWithSerializationFlags(
      writeBuf,
      0x0c, // group delta, object delta
      0,
      std::nullopt,
      1,
      std::nullopt);

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  ObjectHeader headerTemplate;
  auto first = parser_.parseFetchObjectHeader(
      cursor, cursor.totalLength(), headerTemplate);
  ASSERT_TRUE(first.hasValue());

  auto second = parser_.parseFetchObjectHeader(
      cursor, cursor.totalLength(), headerTemplate);
  ASSERT_TRUE(second.hasError());
  EXPECT_EQ(second.error(), ErrorCode::PROTOCOL_VIOLATION);
}

TEST(MoQFramerFetchObjectDelta, Draft17FieldsRemainAbsolute) {
  MoQFrameParser parser;
  parser.initializeVersion(kVersionDraft17);
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};

  writeFetchObjectWithSerializationFlags(
      writeBuf,
      0x1c, // group ID, object ID, priority
      10,
      std::nullopt,
      4,
      7);
  writeFetchObjectWithSerializationFlags(
      writeBuf,
      0x0c, // group ID, object ID
      20,
      std::nullopt,
      3,
      std::nullopt);

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  ObjectHeader headerTemplate;
  auto first = parser.parseFetchObjectHeader(
      cursor, cursor.totalLength(), headerTemplate);
  ASSERT_TRUE(first.hasValue());

  auto second = parser.parseFetchObjectHeader(
      cursor, cursor.totalLength(), headerTemplate);
  ASSERT_TRUE(second.hasValue());
  ASSERT_TRUE(std::holds_alternative<ObjectHeader>(second->value));
  const auto& secondObj = std::get<ObjectHeader>(second->value);
  EXPECT_EQ(secondObj.group, 20);
  EXPECT_EQ(secondObj.id, 3);
}

TEST_F(MoQFramerV18Test, WriteFetchObjectDeltaEncodesAscendingOrder) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  ASSERT_TRUE(writer_.writeFetchHeader(writeBuf, RequestID(1)).hasValue());

  ObjectHeader first(10, 0, 4, 7, 1);
  ASSERT_TRUE(writer_
                  .writeStreamObject(
                      writeBuf,
                      StreamType::FETCH_HEADER,
                      first,
                      folly::IOBuf::copyBuffer("a"))
                  .hasValue());
  ObjectHeader second(10, 0, 7, 7, 1);
  ASSERT_TRUE(writer_
                  .writeStreamObject(
                      writeBuf,
                      StreamType::FETCH_HEADER,
                      second,
                      folly::IOBuf::copyBuffer("b"))
                  .hasValue());
  ObjectHeader third(12, 0, 2, 7, 1);
  ASSERT_TRUE(writer_
                  .writeStreamObject(
                      writeBuf,
                      StreamType::FETCH_HEADER,
                      third,
                      folly::IOBuf::copyBuffer("c"))
                  .hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());

  EXPECT_EQ(
      readVarintFrom(cursor), folly::to_underlying(StreamType::FETCH_HEADER));
  EXPECT_EQ(readVarintFrom(cursor), RequestID(1).value);

  EXPECT_EQ(readVarintFrom(cursor), 0x1c);
  EXPECT_EQ(readVarintFrom(cursor), 10);
  EXPECT_EQ(readVarintFrom(cursor), 4);
  EXPECT_EQ(cursor.readBE<uint8_t>(), 7);
  EXPECT_EQ(readVarintFrom(cursor), 1);
  cursor.skip(1);

  EXPECT_EQ(readVarintFrom(cursor), 0x04);
  EXPECT_EQ(readVarintFrom(cursor), 3);
  EXPECT_EQ(readVarintFrom(cursor), 1);
  cursor.skip(1);

  EXPECT_EQ(readVarintFrom(cursor), 0x0c);
  EXPECT_EQ(readVarintFrom(cursor), 1);
  EXPECT_EQ(readVarintFrom(cursor), 2);
  EXPECT_EQ(readVarintFrom(cursor), 1);
  cursor.skip(1);
  EXPECT_EQ(cursor.totalLength(), 0);
}

TEST_F(MoQFramerV18Test, WriteFetchZeroLengthObjectOmitsStatus) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  ASSERT_TRUE(writer_.writeFetchHeader(writeBuf, RequestID(1)).hasValue());

  ObjectHeader empty(10, 0, 4, 7, uint64_t(0));
  ASSERT_TRUE(
      writer_
          .writeStreamObject(writeBuf, StreamType::FETCH_HEADER, empty, nullptr)
          .hasValue());
  ObjectHeader next(10, 0, 5, 7, uint64_t(1));
  ASSERT_TRUE(writer_
                  .writeStreamObject(
                      writeBuf,
                      StreamType::FETCH_HEADER,
                      next,
                      folly::IOBuf::copyBuffer("b"))
                  .hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());

  EXPECT_EQ(
      readVarintFrom(cursor), folly::to_underlying(StreamType::FETCH_HEADER));
  EXPECT_EQ(readVarintFrom(cursor), RequestID(1).value);

  EXPECT_EQ(readVarintFrom(cursor), 0x1c);
  EXPECT_EQ(readVarintFrom(cursor), 10);
  EXPECT_EQ(readVarintFrom(cursor), 4);
  EXPECT_EQ(cursor.readBE<uint8_t>(), 7);
  EXPECT_EQ(readVarintFrom(cursor), 0);

  // No status varint between the two objects; 0x00 here would be read as the
  // next object's Serialization Flags.
  EXPECT_EQ(readVarintFrom(cursor), 0x00);
  EXPECT_EQ(readVarintFrom(cursor), 1);
  cursor.skip(1);
  EXPECT_EQ(cursor.totalLength(), 0);
}

TEST_F(MoQFramerV18Test, FetchZeroLengthObjectRoundTrips) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  ASSERT_TRUE(writer_.writeFetchHeader(writeBuf, RequestID(1)).hasValue());

  ObjectHeader empty(10, 0, 4, 7, uint64_t(0));
  ASSERT_TRUE(
      writer_
          .writeStreamObject(writeBuf, StreamType::FETCH_HEADER, empty, nullptr)
          .hasValue());
  ObjectHeader next(11, 0, 0, 7, uint64_t(1));
  ASSERT_TRUE(writer_
                  .writeStreamObject(
                      writeBuf,
                      StreamType::FETCH_HEADER,
                      next,
                      folly::IOBuf::copyBuffer("b"))
                  .hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  cursor.skip(1); // stream type
  ASSERT_TRUE(
      parser_.parseFetchHeader(cursor, cursor.totalLength()).hasValue());

  ObjectHeader headerTemplate;
  auto first = parser_.parseFetchObjectHeader(
      cursor, cursor.totalLength(), headerTemplate);
  ASSERT_TRUE(first.hasValue());
  ASSERT_TRUE(std::holds_alternative<ObjectHeader>(first->value));
  const auto& firstObj = std::get<ObjectHeader>(first->value);
  EXPECT_EQ(firstObj.group, 10);
  EXPECT_EQ(firstObj.id, 4);
  EXPECT_EQ(firstObj.length, 0);
  EXPECT_EQ(firstObj.status, ObjectStatus::NORMAL);

  auto second = parser_.parseFetchObjectHeader(
      cursor, cursor.totalLength(), headerTemplate);
  ASSERT_TRUE(second.hasValue());
  ASSERT_TRUE(std::holds_alternative<ObjectHeader>(second->value));
  const auto& secondObj = std::get<ObjectHeader>(second->value);
  EXPECT_EQ(secondObj.group, 11);
  EXPECT_EQ(secondObj.id, 0);
  EXPECT_EQ(secondObj.length, 1);
}

TEST_F(MoQFramerV18Test, WriteFetchObjectRejectsNonNormalStatus) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  ASSERT_TRUE(writer_.writeFetchHeader(writeBuf, RequestID(1)).hasValue());

  ObjectHeader endOfGroup(10, 0, 4, 7, ObjectStatus::END_OF_GROUP);
  EXPECT_TRUE(writer_
                  .writeStreamObject(
                      writeBuf, StreamType::FETCH_HEADER, endOfGroup, nullptr)
                  .hasError());
}

TEST_F(MoQFramerV18Test, WriteFetchObjectDeltaEncodesDescendingOrder) {
  writer_.setFetchGroupOrder(GroupOrder::NewestFirst);
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  ASSERT_TRUE(writer_.writeFetchHeader(writeBuf, RequestID(1)).hasValue());

  ObjectHeader first(10, 0, 5, 9, 1);
  ASSERT_TRUE(writer_
                  .writeStreamObject(
                      writeBuf,
                      StreamType::FETCH_HEADER,
                      first,
                      folly::IOBuf::copyBuffer("a"))
                  .hasValue());
  ObjectHeader second(7, 0, 1, 9, 1);
  ASSERT_TRUE(writer_
                  .writeStreamObject(
                      writeBuf,
                      StreamType::FETCH_HEADER,
                      second,
                      folly::IOBuf::copyBuffer("b"))
                  .hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  EXPECT_EQ(
      readVarintFrom(cursor), folly::to_underlying(StreamType::FETCH_HEADER));
  EXPECT_EQ(readVarintFrom(cursor), RequestID(1).value);

  EXPECT_EQ(readVarintFrom(cursor), 0x1c);
  EXPECT_EQ(readVarintFrom(cursor), 10);
  EXPECT_EQ(readVarintFrom(cursor), 5);
  EXPECT_EQ(cursor.readBE<uint8_t>(), 9);
  EXPECT_EQ(readVarintFrom(cursor), 1);
  cursor.skip(1);

  EXPECT_EQ(readVarintFrom(cursor), 0x0c);
  EXPECT_EQ(readVarintFrom(cursor), 2);
  EXPECT_EQ(readVarintFrom(cursor), 1);
  EXPECT_EQ(readVarintFrom(cursor), 1);
  cursor.skip(1);
  EXPECT_EQ(cursor.totalLength(), 0);
}

TEST(MoQFramerFetchObjectDelta, Draft17WriterFieldsRemainAbsolute) {
  MoQFrameWriter writer;
  writer.initializeVersion(kVersionDraft17);
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  ASSERT_TRUE(writer.writeFetchHeader(writeBuf, RequestID(1)).hasValue());

  ObjectHeader first(10, 0, 4, 7, 1);
  ASSERT_TRUE(writer
                  .writeStreamObject(
                      writeBuf,
                      StreamType::FETCH_HEADER,
                      first,
                      folly::IOBuf::copyBuffer("a"))
                  .hasValue());
  ObjectHeader second(20, 0, 3, 7, 1);
  ASSERT_TRUE(writer
                  .writeStreamObject(
                      writeBuf,
                      StreamType::FETCH_HEADER,
                      second,
                      folly::IOBuf::copyBuffer("b"))
                  .hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  EXPECT_EQ(
      readVarintFrom(cursor), folly::to_underlying(StreamType::FETCH_HEADER));
  EXPECT_EQ(readVarintFrom(cursor), RequestID(1).value);

  EXPECT_EQ(readVarintFrom(cursor), 0x1c);
  EXPECT_EQ(readVarintFrom(cursor), 10);
  EXPECT_EQ(readVarintFrom(cursor), 4);
  EXPECT_EQ(cursor.readBE<uint8_t>(), 7);
  EXPECT_EQ(readVarintFrom(cursor), 1);
  cursor.skip(1);

  EXPECT_EQ(readVarintFrom(cursor), 0x0c);
  EXPECT_EQ(readVarintFrom(cursor), 20);
  EXPECT_EQ(readVarintFrom(cursor), 3);
  EXPECT_EQ(readVarintFrom(cursor), 1);
  cursor.skip(1);
  EXPECT_EQ(cursor.totalLength(), 0);
}

// Draft 17 must continue to use wire type 0x11 for SUBSCRIBE_NAMESPACE.
TEST(MoQFramerWireTypeTranslation, Draft17UsesLegacyWireType) {
  MoQFrameWriter writer;
  writer.initializeVersion(kVersionDraft17);
  SubscribeNamespace req;
  req.requestID = RequestID(1);
  req.trackNamespacePrefix = TrackNamespace(std::vector<std::string>{"x"});

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  ASSERT_TRUE(writer.writeSubscribeNamespace(writeBuf, req).hasValue());

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  auto wireType = quic::follyutils::decodeQuicInteger(cursor);
  ASSERT_TRUE(wireType.has_value());
  EXPECT_EQ(wireType->first, 0x11u);
}

// Wire-level enumerator values: each FrameType integer IS a wire integer.
// LEGACY_SUBSCRIBE_NAMESPACE is the v17- wire value (0x11);
// SUBSCRIBE_NAMESPACE is the v18+ wire value (0x50). The writer picks between
// them based on the negotiated version; the parser accepts either and
// dispatches to the same handler.
TEST(MoQFramerSubscribeNamespaceWireType, EnumValuesMatchSpec) {
  EXPECT_EQ(folly::to_underlying(FrameType::LEGACY_SUBSCRIBE_NAMESPACE), 0x11u);
  EXPECT_EQ(folly::to_underlying(FrameType::SUBSCRIBE_NAMESPACE), 0x50u);
  EXPECT_EQ(folly::to_underlying(FrameType::SUBSCRIBE_TRACKS), 0x51u);
}

// On v18, the writer emits the renumbered SUBSCRIBE_NAMESPACE wire type 0x50
// (covered by SubscribeNamespaceUsesNewWireTypeAndOmitsOptions above) and the
// parser must continue to accept the legacy 0x11 wire type as input — round
// tripping a v17-emitted frame through the parser still produces a valid
// SubscribeNamespace.
TEST(MoQFramerSubscribeNamespaceWireType, ParserAcceptsLegacyWireType) {
  MoQFrameWriter v17Writer;
  v17Writer.initializeVersion(kVersionDraft17);
  SubscribeNamespace req;
  req.requestID = RequestID(7);
  req.trackNamespacePrefix = TrackNamespace(std::vector<std::string>{"foo"});
  folly::IOBufQueue buf{folly::IOBufQueue::cacheChainLength()};
  ASSERT_TRUE(v17Writer.writeSubscribeNamespace(buf, req).hasValue());

  auto serialized = buf.move();
  folly::io::Cursor cursor(serialized.get());
  auto wireType = quic::follyutils::decodeQuicInteger(cursor);
  ASSERT_TRUE(wireType.has_value());
  EXPECT_EQ(wireType->first, 0x11u);

  MoQFrameParser v17Parser;
  v17Parser.initializeVersion(kVersionDraft17);
  ASSERT_TRUE(cursor.canAdvance(2));
  size_t bodyLen = cursor.readBE<uint16_t>();
  auto parsed = v17Parser.parseSubscribeNamespace(cursor, bodyLen);
  ASSERT_TRUE(parsed.hasValue());
  EXPECT_EQ(parsed->requestID, req.requestID);
  EXPECT_EQ(parsed->trackNamespacePrefix, req.trackNamespacePrefix);
}

// Death tests for PublishNamespaceDone/PublishNamespaceCancel without
// requestID
TEST(MoQFramerDeathTest, PublishNamespaceDoneWithoutRequestIDDies) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  MoQFrameWriter writer;
  writer.initializeVersion(kVersionDraft16);

  // Create PublishNamespaceDone without requestID set
  PublishNamespaceDone publishNamespaceDone;

  EXPECT_DEATH(
      writer.writePublishNamespaceDone(writeBuf, publishNamespaceDone),
      "RequestID required for PublishNamespaceDone");
}

TEST(MoQFramerDeathTest, PublishNamespaceCancelWithoutRequestIDDies) {
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  MoQFrameWriter writer;
  writer.initializeVersion(kVersionDraft16);

  // Create PublishNamespaceCancel without requestID set
  PublishNamespaceCancel publishNamespaceCancel;
  publishNamespaceCancel.errorCode = PublishNamespaceErrorCode::INTERNAL_ERROR;
  publishNamespaceCancel.reasonPhrase = "internal error";
  // Note: requestID is not set

  EXPECT_DEATH(
      writer.writePublishNamespaceCancel(writeBuf, publishNamespaceCancel),
      "RequestID required for PublishNamespaceCancel");
}

// Tests for Parameters::isParamAllowed()
class ParametersIsParamAllowedTest : public ::testing::Test {};

TEST_F(ParametersIsParamAllowedTest, ParamAllowedForFrameType) {
  Parameters params(FrameType::SUBSCRIBE);
  EXPECT_TRUE(params.isParamAllowed(TrackRequestParamKey::DELIVERY_TIMEOUT));
  EXPECT_TRUE(params.isParamAllowed(TrackRequestParamKey::AUTHORIZATION_TOKEN));
  EXPECT_TRUE(params.isParamAllowed(TrackRequestParamKey::SUBSCRIBER_PRIORITY));
}

TEST_F(ParametersIsParamAllowedTest, ParamNotAllowedForFrameType) {
  Parameters params(FrameType::FETCH);
  EXPECT_FALSE(params.isParamAllowed(TrackRequestParamKey::DELIVERY_TIMEOUT));
  EXPECT_FALSE(params.isParamAllowed(TrackRequestParamKey::EXPIRES));
}

TEST_F(ParametersIsParamAllowedTest, ParamAllowedForAllFrameTypes) {
  // MAX_CACHE_DURATION and PUBLISHER_PRIORITY have empty sets = allowed for
  // all
  Parameters paramsPublishNamespace(FrameType::PUBLISH_NAMESPACE);
  EXPECT_TRUE(paramsPublishNamespace.isParamAllowed(
      TrackRequestParamKey::MAX_CACHE_DURATION));
  EXPECT_TRUE(paramsPublishNamespace.isParamAllowed(
      TrackRequestParamKey::PUBLISHER_PRIORITY));

  Parameters paramsFetch(FrameType::FETCH);
  EXPECT_TRUE(
      paramsFetch.isParamAllowed(TrackRequestParamKey::MAX_CACHE_DURATION));
  EXPECT_TRUE(
      paramsFetch.isParamAllowed(TrackRequestParamKey::PUBLISHER_PRIORITY));
}

TEST_F(ParametersIsParamAllowedTest, UnknownParamKeyReturnsTrue) {
  Parameters params(FrameType::SUBSCRIBE);
  // Cast an unknown value to TrackRequestParamKey
  auto unknownKey = static_cast<TrackRequestParamKey>(9999);
  EXPECT_TRUE(params.isParamAllowed(unknownKey));
}

TEST_F(ParametersIsParamAllowedTest, MultipleParamsMixedResults) {
  Parameters params(FrameType::PUBLISH_OK);
  // Allowed for PUBLISH_OK
  EXPECT_TRUE(params.isParamAllowed(TrackRequestParamKey::DELIVERY_TIMEOUT));
  EXPECT_TRUE(params.isParamAllowed(TrackRequestParamKey::SUBSCRIBER_PRIORITY));
  EXPECT_TRUE(params.isParamAllowed(TrackRequestParamKey::SUBSCRIPTION_FILTER));
  EXPECT_TRUE(params.isParamAllowed(TrackRequestParamKey::EXPIRES));
  EXPECT_TRUE(params.isParamAllowed(TrackRequestParamKey::GROUP_ORDER));
  EXPECT_TRUE(params.isParamAllowed(TrackRequestParamKey::FORWARD));
  // NOT allowed for PUBLISH_OK
  EXPECT_FALSE(
      params.isParamAllowed(TrackRequestParamKey::AUTHORIZATION_TOKEN));
  EXPECT_FALSE(params.isParamAllowed(TrackRequestParamKey::LARGEST_OBJECT));
}

TEST_F(
    ParametersIsParamAllowedTest,
    Draft22PublishOkRejectsSubscriptionParameters) {
  Parameters publishOkParams(FrameType::PUBLISH_OK);
  publishOkParams.setMajorVersion(22);
  Parameters requestOkParams(FrameType::REQUEST_OK);
  requestOkParams.setMajorVersion(22);

  for (const auto key :
       {TrackRequestParamKey::OBJECT_DELIVERY_TIMEOUT,
        TrackRequestParamKey::SUBGROUP_DELIVERY_TIMEOUT,
        TrackRequestParamKey::SUBSCRIBER_PRIORITY,
        TrackRequestParamKey::SUBSCRIPTION_FILTER,
        TrackRequestParamKey::GROUP_ORDER,
        TrackRequestParamKey::FORWARD,
        TrackRequestParamKey::NEW_GROUP_REQUEST}) {
    EXPECT_FALSE(publishOkParams.isParamAllowed(key));
    EXPECT_FALSE(requestOkParams.isParamAllowed(key));
  }
  EXPECT_TRUE(publishOkParams.isParamAllowed(TrackRequestParamKey::EXPIRES));
  EXPECT_TRUE(requestOkParams.isParamAllowed(TrackRequestParamKey::EXPIRES));
}

TEST_F(
    ParametersIsParamAllowedTest,
    PublishSubscriptionParamsAllowedByFrameAndVersion) {
  for (auto frameType : {FrameType::PUBLISH, FrameType::SUBSCRIBE_TRACKS}) {
    Parameters paramsV18(frameType);
    paramsV18.setMajorVersion(18);
    Parameters paramsV22(frameType);
    paramsV22.setMajorVersion(22);
    for (auto key :
         {TrackRequestParamKey::OBJECT_DELIVERY_TIMEOUT,
          TrackRequestParamKey::SUBGROUP_DELIVERY_TIMEOUT,
          TrackRequestParamKey::SUBSCRIBER_PRIORITY,
          TrackRequestParamKey::SUBSCRIPTION_FILTER,
          TrackRequestParamKey::GROUP_ORDER}) {
      EXPECT_EQ(
          paramsV18.isParamAllowed(key),
          frameType == FrameType::SUBSCRIBE_TRACKS);
      EXPECT_TRUE(paramsV22.isParamAllowed(key));
    }
  }
}

TEST(MoQFramerV22Test, PublishSubscriptionParamsRoundTrip) {
  const std::array<Parameter, 5> subscriptionParams = {
      Parameter(
          folly::to_underlying(TrackRequestParamKey::OBJECT_DELIVERY_TIMEOUT),
          uint64_t(1000)),
      Parameter(
          folly::to_underlying(TrackRequestParamKey::SUBGROUP_DELIVERY_TIMEOUT),
          uint64_t(2000)),
      Parameter(
          folly::to_underlying(TrackRequestParamKey::SUBSCRIBER_PRIORITY),
          uint64_t(64)),
      Parameter(
          folly::to_underlying(TrackRequestParamKey::GROUP_ORDER),
          folly::to_underlying(GroupOrder::NewestFirst)),
      Parameter(
          folly::to_underlying(TrackRequestParamKey::LOCATION_FILTER),
          LocationFilter::range(AbsoluteLocation{5, 2}, uint64_t(9)))};
  auto setSubscriptionParams = [&](auto& request) {
    request.params.setMajorVersion(22);
    for (const auto& param : subscriptionParams) {
      EXPECT_TRUE(request.params.insertParam(param).hasValue());
    }
  };

  auto expectSubscriptionParams = [&](const auto& request) {
    EXPECT_EQ(request.params.size(), subscriptionParams.size());
    for (const auto& expected : subscriptionParams) {
      auto actual = std::find_if(
          request.params.begin(), request.params.end(), [&](const auto& param) {
            return param.key == expected.key;
          });
      ASSERT_NE(actual, request.params.end());
      if (expected.key ==
          folly::to_underlying(TrackRequestParamKey::LOCATION_FILTER)) {
        EXPECT_EQ(actual->asLocationFilter, expected.asLocationFilter);
      } else {
        EXPECT_EQ(actual->asUint64, expected.asUint64);
      }
    }
  };

  MoQFrameWriter writer;
  MoQFrameParser parser;
  writer.initializeVersion(kVersionDraft22);
  parser.initializeVersion(kVersionDraft22);

  PublishRequest publish;
  publish.requestID = RequestID(1);
  publish.fullTrackName = FullTrackName{TrackNamespace({"example"}), "track"};
  publish.trackAlias = TrackAlias(1);
  setSubscriptionParams(publish);
  setPublisherGroupOrder(publish, GroupOrder::OldestFirst);
  folly::IOBufQueue publishBuf{folly::IOBufQueue::cacheChainLength()};
  ASSERT_TRUE(writer.writePublish(publishBuf, publish).hasValue());
  auto publishBytes = publishBuf.move();
  folly::io::Cursor publishCursor(publishBytes.get());
  ASSERT_TRUE(decodeMoQVarint(publishCursor).has_value());
  auto publishLength = publishCursor.readBE<uint16_t>();
  auto parsedPublish = parser.parsePublish(publishCursor, publishLength);
  ASSERT_TRUE(parsedPublish.hasValue());
  EXPECT_EQ(parsedPublish->groupOrder, GroupOrder::NewestFirst);
  expectSubscriptionParams(*parsedPublish);

  SubscribeTracks subscribeTracks;
  subscribeTracks.requestID = RequestID(3);
  subscribeTracks.trackNamespacePrefix = TrackNamespace({"example"});
  setSubscriptionParams(subscribeTracks);
  folly::IOBufQueue subscribeTracksBuf{folly::IOBufQueue::cacheChainLength()};
  ASSERT_TRUE(writer.writeSubscribeTracks(subscribeTracksBuf, subscribeTracks)
                  .hasValue());
  auto subscribeTracksBytes = subscribeTracksBuf.move();
  folly::io::Cursor subscribeTracksCursor(subscribeTracksBytes.get());
  ASSERT_TRUE(decodeMoQVarint(subscribeTracksCursor).has_value());
  auto subscribeTracksLength = subscribeTracksCursor.readBE<uint16_t>();
  auto parsedSubscribeTracks =
      parser.parseSubscribeTracks(subscribeTracksCursor, subscribeTracksLength);
  ASSERT_TRUE(parsedSubscribeTracks.hasValue());
  expectSubscriptionParams(*parsedSubscribeTracks);

  MoQFrameWriter writerV18;
  MoQFrameParser parserV18;
  writerV18.initializeVersion(kVersionDraft18);
  parserV18.initializeVersion(kVersionDraft18);
  SubscribeTracks subscribeTracksV18;
  subscribeTracksV18.requestID = RequestID(5);
  subscribeTracksV18.trackNamespacePrefix = TrackNamespace({"example"});
  setSubscriptionParams(subscribeTracksV18);
  folly::IOBufQueue subscribeTracksV18Buf{
      folly::IOBufQueue::cacheChainLength()};
  ASSERT_TRUE(
      writerV18.writeSubscribeTracks(subscribeTracksV18Buf, subscribeTracksV18)
          .hasValue());
  auto subscribeTracksV18Bytes = subscribeTracksV18Buf.move();
  folly::io::Cursor subscribeTracksV18Cursor(subscribeTracksV18Bytes.get());
  ASSERT_TRUE(decodeMoQVarint(subscribeTracksV18Cursor).has_value());
  auto subscribeTracksV18Length = subscribeTracksV18Cursor.readBE<uint16_t>();
  auto parsedSubscribeTracksV18 = parserV18.parseSubscribeTracks(
      subscribeTracksV18Cursor, subscribeTracksV18Length);
  ASSERT_TRUE(parsedSubscribeTracksV18.hasValue());
  expectSubscriptionParams(*parsedSubscribeTracksV18);
}

TEST(MoQFramerV22Test, PublishOmitsUnsupportedSubscriptionParams) {
  const auto filter =
      LocationFilter::range(AbsoluteLocation{5, 2}, uint64_t(9));
  for (auto version : {kVersionDraft16, kVersionDraft18}) {
    SCOPED_TRACE(version);
    MoQFrameWriter writer;
    writer.initializeVersion(version);
    MoQFrameParser parser;
    parser.initializeVersion(version);

    PublishRequest baseline;
    baseline.requestID = RequestID(1);
    baseline.fullTrackName =
        FullTrackName{TrackNamespace({"example"}), "track"};
    baseline.trackAlias = TrackAlias(1);
    baseline.forward = false;
    baseline.largest = AbsoluteLocation{10, 3};
    ASSERT_TRUE(baseline.params
                    .insertParam(Parameter(
                        folly::to_underlying(TrackRequestParamKey::EXPIRES),
                        uint64_t(1000)))
                    .hasValue());
    setPublisherGroupOrder(baseline, GroupOrder::OldestFirst);

    auto publish = baseline;
    publish.params.setMajorVersion(22);
    for (const auto& param :
         {Parameter(
              folly::to_underlying(
                  TrackRequestParamKey::OBJECT_DELIVERY_TIMEOUT),
              uint64_t(1000)),
          Parameter(
              folly::to_underlying(
                  TrackRequestParamKey::SUBGROUP_DELIVERY_TIMEOUT),
              uint64_t(2000)),
          Parameter(
              folly::to_underlying(TrackRequestParamKey::SUBSCRIBER_PRIORITY),
              uint64_t(64)),
          Parameter(
              folly::to_underlying(TrackRequestParamKey::LOCATION_FILTER),
              filter),
          Parameter(
              folly::to_underlying(TrackRequestParamKey::GROUP_ORDER),
              folly::to_underlying(GroupOrder::NewestFirst))}) {
      ASSERT_TRUE(publish.params.insertParam(param).hasValue());
    }

    folly::IOBufQueue baselineBuf{folly::IOBufQueue::cacheChainLength()};
    ASSERT_TRUE(writer.writePublish(baselineBuf, baseline).hasValue());
    folly::IOBufQueue buf{folly::IOBufQueue::cacheChainLength()};
    ASSERT_TRUE(writer.writePublish(buf, publish).hasValue());
    auto bytes = buf.move();
    auto baselineBytes = baselineBuf.move();
    EXPECT_EQ(bytes->coalesce(), baselineBytes->coalesce());

    folly::io::Cursor cursor(bytes.get());
    ASSERT_TRUE(decodeMoQVarint(cursor).has_value());
    auto length = cursor.readBE<uint16_t>();
    auto parsed = parser.parsePublish(cursor, length);
    ASSERT_TRUE(parsed.hasValue());
    EXPECT_EQ(parsed->requestID, baseline.requestID);
    EXPECT_EQ(parsed->fullTrackName, baseline.fullTrackName);
    EXPECT_EQ(parsed->trackAlias, baseline.trackAlias);
    EXPECT_EQ(parsed->forward, baseline.forward);
    EXPECT_EQ(parsed->largest, baseline.largest);
    EXPECT_EQ(parsed->extensions, baseline.extensions);
    EXPECT_EQ(parsed->groupOrder, GroupOrder::OldestFirst);
    EXPECT_FALSE(getFirstIntParam(
        parsed->params, TrackRequestParamKey::SUBSCRIBER_PRIORITY));
    EXPECT_FALSE(getFirstIntParam(
        parsed->params, TrackRequestParamKey::OBJECT_DELIVERY_TIMEOUT));
    EXPECT_FALSE(getFirstIntParam(
        parsed->params, TrackRequestParamKey::SUBGROUP_DELIVERY_TIMEOUT));
    EXPECT_FALSE(
        getFirstIntParam(parsed->params, TrackRequestParamKey::GROUP_ORDER));
  }
}
// Draft 18 dropped FORWARD from SUBSCRIBE_NAMESPACE (split into
// SUBSCRIBE_TRACKS). Receivers MUST treat its presence in a draft-18
// SUBSCRIBE_NAMESPACE as PROTOCOL_VIOLATION (§10.2.12, §10.2.1).
TEST_F(ParametersIsParamAllowedTest, ForwardForbiddenOnSubscribeNamespaceV18) {
  Parameters paramsV18(FrameType::SUBSCRIBE_NAMESPACE);
  paramsV18.setMajorVersion(18);
  EXPECT_FALSE(paramsV18.isParamAllowed(TrackRequestParamKey::FORWARD));

  // SUBSCRIBE_TRACKS still accepts FORWARD on draft 18.
  Parameters tracksV18(FrameType::SUBSCRIBE_TRACKS);
  tracksV18.setMajorVersion(18);
  EXPECT_TRUE(tracksV18.isParamAllowed(TrackRequestParamKey::FORWARD));

  // Pre-18 (draft 17), FORWARD on SUBSCRIBE_NAMESPACE is still allowed.
  Parameters paramsV17(FrameType::SUBSCRIBE_NAMESPACE);
  paramsV17.setMajorVersion(17);
  EXPECT_TRUE(paramsV17.isParamAllowed(TrackRequestParamKey::FORWARD));
}

// Draft-18-only parameter keys (SUBGROUP_DELIVERY_TIMEOUT 0x06, FILL_TIMEOUT
// 0x0A, TRACK_NAMESPACE_PREFIX 0x34) reuse no earlier key value, so below
// draft 18 they must be unknown -- which makes parseParams hard-reject them
// with PROTOCOL_VIOLATION, preserving pre-18 behavior. At v18 they are known.
TEST_F(ParametersIsParamAllowedTest, V18OnlyParamKeysUnknownBeforeV18) {
  for (auto key :
       {TrackRequestParamKey::SUBGROUP_DELIVERY_TIMEOUT,
        TrackRequestParamKey::FILL_TIMEOUT,
        TrackRequestParamKey::TRACK_NAMESPACE_PREFIX}) {
    auto rawKey = folly::to_underlying(key);
    EXPECT_FALSE(Parameters::isKnownParamKey(rawKey, 17));
    EXPECT_TRUE(Parameters::isKnownParamKey(rawKey, 18));
  }
}

TEST_F(ParametersIsParamAllowedTest, IncludePropertiesIsDraft22Only) {
  const auto rawKey =
      folly::to_underlying(TrackRequestParamKey::INCLUDE_PROPERTIES);
  EXPECT_FALSE(Parameters::isKnownParamKey(rawKey, 21));
  EXPECT_TRUE(Parameters::isKnownParamKey(rawKey, 22));

  for (auto frameType :
       {FrameType::SUBSCRIBE,
        FrameType::TRACK_STATUS,
        FrameType::FETCH,
        FrameType::SUBSCRIBE_TRACKS}) {
    Parameters params(frameType);
    params.setMajorVersion(22);
    EXPECT_TRUE(
        params.isParamAllowed(TrackRequestParamKey::INCLUDE_PROPERTIES));
  }

  Parameters publishParams(FrameType::PUBLISH);
  publishParams.setMajorVersion(22);
  EXPECT_FALSE(
      publishParams.isParamAllowed(TrackRequestParamKey::INCLUDE_PROPERTIES));
}

TEST(MoQFramerV22Test, IncludePropertiesFalseRoundTripsOnAllowedRequests) {
  MoQFrameWriter writer;
  MoQFrameParser parser;
  writer.initializeVersion(kVersionDraft22);
  parser.initializeVersion(kVersionDraft22);

  const FullTrackName ftn{TrackNamespace({"ns"}), "track"};

  SubscribeRequest subscribe = SubscribeRequest::make(ftn);
  subscribe.requestID = RequestID(1);
  subscribe.includeProperties = false;
  folly::IOBufQueue subscribeBuf{folly::IOBufQueue::cacheChainLength()};
  ASSERT_TRUE(writer.writeSubscribeRequest(subscribeBuf, subscribe).hasValue());
  auto subscribeBytes = subscribeBuf.move();
  folly::io::Cursor subscribeCursor(subscribeBytes.get());
  ASSERT_EQ(
      readVarintFrom(subscribeCursor),
      folly::to_underlying(FrameType::SUBSCRIBE));
  auto subscribeLength = subscribeCursor.readBE<uint16_t>();
  auto parsedSubscribe =
      parser.parseSubscribeRequest(subscribeCursor, subscribeLength);
  ASSERT_TRUE(parsedSubscribe.hasValue());
  EXPECT_FALSE(parsedSubscribe->includeProperties);

  TrackStatus trackStatus = SubscribeRequest::make(ftn);
  trackStatus.requestID = RequestID(3);
  trackStatus.includeProperties = false;
  folly::IOBufQueue trackStatusBuf{folly::IOBufQueue::cacheChainLength()};
  ASSERT_TRUE(writer.writeTrackStatus(trackStatusBuf, trackStatus).hasValue());
  auto trackStatusBytes = trackStatusBuf.move();
  folly::io::Cursor trackStatusCursor(trackStatusBytes.get());
  ASSERT_EQ(
      readVarintFrom(trackStatusCursor),
      folly::to_underlying(FrameType::TRACK_STATUS));
  auto trackStatusLength = trackStatusCursor.readBE<uint16_t>();
  auto parsedTrackStatus =
      parser.parseTrackStatus(trackStatusCursor, trackStatusLength);
  ASSERT_TRUE(parsedTrackStatus.hasValue());
  EXPECT_FALSE(parsedTrackStatus->includeProperties);

  Fetch fetch(
      RequestID(5), ftn, AbsoluteLocation{0, 0}, AbsoluteLocation{1, 0});
  fetch.includeProperties = false;
  folly::IOBufQueue fetchBuf{folly::IOBufQueue::cacheChainLength()};
  ASSERT_TRUE(writer.writeFetch(fetchBuf, fetch).hasValue());
  auto fetchBytes = fetchBuf.move();
  folly::io::Cursor fetchCursor(fetchBytes.get());
  ASSERT_EQ(
      readVarintFrom(fetchCursor), folly::to_underlying(FrameType::FETCH));
  auto fetchLength = fetchCursor.readBE<uint16_t>();
  auto parsedFetch = parser.parseFetch(fetchCursor, fetchLength);
  ASSERT_TRUE(parsedFetch.hasValue());
  EXPECT_FALSE(parsedFetch->includeProperties);

  SubscribeTracks subscribeTracks;
  subscribeTracks.requestID = RequestID(7);
  subscribeTracks.trackNamespacePrefix = TrackNamespace({"ns"});
  subscribeTracks.includeProperties = false;
  folly::IOBufQueue subscribeTracksBuf{folly::IOBufQueue::cacheChainLength()};
  ASSERT_TRUE(writer.writeSubscribeTracks(subscribeTracksBuf, subscribeTracks)
                  .hasValue());
  auto subscribeTracksBytes = subscribeTracksBuf.move();
  folly::io::Cursor subscribeTracksCursor(subscribeTracksBytes.get());
  auto subscribeTracksFrameType = decodeMoQVarint(subscribeTracksCursor);
  ASSERT_TRUE(subscribeTracksFrameType.has_value());
  EXPECT_EQ(
      subscribeTracksFrameType->first,
      folly::to_underlying(FrameType::SUBSCRIBE_TRACKS));
  auto subscribeTracksLength = subscribeTracksCursor.readBE<uint16_t>();
  auto parsedSubscribeTracks =
      parser.parseSubscribeTracks(subscribeTracksCursor, subscribeTracksLength);
  ASSERT_TRUE(parsedSubscribeTracks.hasValue());
  EXPECT_FALSE(parsedSubscribeTracks->includeProperties);
}

TEST(MoQFramerV22Test, IncludePropertiesIsIgnoredByWriterBeforeDraft22) {
  MoQFrameWriter writer;
  MoQFrameParser parser;
  writer.initializeVersion(kVersionDraft21);
  parser.initializeVersion(kVersionDraft21);

  auto subscribe =
      SubscribeRequest::make(FullTrackName{TrackNamespace({"ns"}), "track"});
  subscribe.includeProperties = false;
  folly::IOBufQueue buf{folly::IOBufQueue::cacheChainLength()};
  ASSERT_TRUE(writer.writeSubscribeRequest(buf, subscribe).hasValue());

  auto bytes = buf.move();
  folly::io::Cursor cursor(bytes.get());
  ASSERT_EQ(readVarintFrom(cursor), folly::to_underlying(FrameType::SUBSCRIBE));
  auto length = cursor.readBE<uint16_t>();
  auto parsed = parser.parseSubscribeRequest(cursor, length);
  ASSERT_TRUE(parsed.hasValue());
  EXPECT_TRUE(parsed->includeProperties);
}

TEST(MoQFramerV22Test, IncludePropertiesInvalidValueIsRejectedByWriters) {
  MoQFrameWriter writer;
  writer.initializeVersion(kVersionDraft22);

  auto addInvalidIncludeProperties = [](TrackRequestParameters& params) {
    params.setMajorVersion(22);
    return params.insertParam(Parameter(
        folly::to_underlying(TrackRequestParamKey::INCLUDE_PROPERTIES),
        uint64_t(2)));
  };

  auto subscribe =
      SubscribeRequest::make(FullTrackName{TrackNamespace({"ns"}), "track"});
  ASSERT_TRUE(addInvalidIncludeProperties(subscribe.params).hasValue());
  folly::IOBufQueue subscribeBuf{folly::IOBufQueue::cacheChainLength()};
  EXPECT_TRUE(writer.writeSubscribeRequest(subscribeBuf, subscribe).hasError());

  Fetch fetch(
      RequestID(1),
      FullTrackName{TrackNamespace({"ns"}), "track"},
      AbsoluteLocation{0, 0},
      AbsoluteLocation{1, 0});
  ASSERT_TRUE(addInvalidIncludeProperties(fetch.params).hasValue());
  folly::IOBufQueue fetchBuf{folly::IOBufQueue::cacheChainLength()};
  EXPECT_TRUE(writer.writeFetch(fetchBuf, fetch).hasError());

  SubscribeTracks subscribeTracks;
  subscribeTracks.requestID = RequestID(3);
  subscribeTracks.trackNamespacePrefix = TrackNamespace({"ns"});
  ASSERT_TRUE(addInvalidIncludeProperties(subscribeTracks.params).hasValue());
  folly::IOBufQueue subscribeTracksBuf{folly::IOBufQueue::cacheChainLength()};
  EXPECT_TRUE(writer.writeSubscribeTracks(subscribeTracksBuf, subscribeTracks)
                  .hasError());
}

TEST(MoQFramerV22Test, IncludePropertiesInvalidValueIsRejectedForParsing) {
  MoQFrameWriter writer;
  writer.initializeVersion(kVersionDraft22);
  auto subscribe =
      SubscribeRequest::make(FullTrackName{TrackNamespace({"ns"}), "track"});
  subscribe.includeProperties = false;
  folly::IOBufQueue buf{folly::IOBufQueue::cacheChainLength()};
  ASSERT_TRUE(writer.writeSubscribeRequest(buf, subscribe).hasValue());

  auto bytes = buf.move();
  bytes->coalesce();
  ASSERT_GT(bytes->length(), 0);
  // INCLUDE_PROPERTIES is the highest-numbered parameter and therefore the
  // final byte in this request. Change its valid uint8 value from 0 to 2.
  bytes->writableData()[bytes->length() - 1] = 2;

  MoQFrameParser parser;
  parser.initializeVersion(kVersionDraft22);
  folly::io::Cursor cursor(bytes.get());
  ASSERT_EQ(readVarintFrom(cursor), folly::to_underlying(FrameType::SUBSCRIBE));
  auto length = cursor.readBE<uint16_t>();
  auto parsed = parser.parseSubscribeRequest(cursor, length);
  ASSERT_TRUE(parsed.hasError());
  EXPECT_EQ(parsed.error(), ErrorCode::PROTOCOL_VIOLATION);
}

TEST(MoQFramerV22Test, Draft21ParserRejectsIncludeProperties) {
  MoQFrameWriter writer;
  writer.initializeVersion(kVersionDraft22);
  auto subscribe =
      SubscribeRequest::make(FullTrackName{TrackNamespace({"ns"}), "track"});
  subscribe.includeProperties = false;
  folly::IOBufQueue buf{folly::IOBufQueue::cacheChainLength()};
  ASSERT_TRUE(writer.writeSubscribeRequest(buf, subscribe).hasValue());

  MoQFrameParser parser;
  parser.initializeVersion(kVersionDraft21);
  auto bytes = buf.move();
  folly::io::Cursor cursor(bytes.get());
  ASSERT_EQ(readVarintFrom(cursor), folly::to_underlying(FrameType::SUBSCRIBE));
  auto length = cursor.readBE<uint16_t>();
  auto parsed = parser.parseSubscribeRequest(cursor, length);
  ASSERT_TRUE(parsed.hasError());
  EXPECT_EQ(parsed.error(), ErrorCode::PROTOCOL_VIOLATION);
}

// Keys present in every supported draft -- including the key values that are
// reinterpreted in v18 (0x02 DELIVERY_TIMEOUT/OBJECT_DELIVERY_TIMEOUT, 0x04
// MAX_CACHE_DURATION/RENDEZVOUS_TIMEOUT) -- stay known across versions.
TEST_F(ParametersIsParamAllowedTest, StableParamKeysKnownAcrossVersions) {
  for (auto key :
       {TrackRequestParamKey::DELIVERY_TIMEOUT,
        TrackRequestParamKey::MAX_CACHE_DURATION,
        TrackRequestParamKey::SUBSCRIBER_PRIORITY}) {
    auto rawKey = folly::to_underlying(key);
    EXPECT_TRUE(Parameters::isKnownParamKey(rawKey, 17));
    EXPECT_TRUE(Parameters::isKnownParamKey(rawKey, 18));
  }
}

class ParameterValidationFlowTest : public ::testing::Test {
 protected:
  void SetUp() override {
    writer_.initializeVersion(kVersionDraft16);
    parser_.initializeVersion(kVersionDraft16);
  }

  size_t frameLength(folly::io::Cursor& cursor) {
    size_t res = cursor.readBE<uint16_t>();
    return res;
  }

  MoQFrameWriter writer_;
  MoQFrameParser parser_;
};

TEST_F(ParameterValidationFlowTest, SubscribeRequestMakeSkipsInvalidParam) {
  // EXPIRES is NOT allowed for SUBSCRIBE
  // Pass as vector - make will validate and skip invalid params
  std::vector<Parameter> inputParams{
      Parameter(folly::to_underlying(TrackRequestParamKey::EXPIRES), 1000)};

  auto req = SubscribeRequest::make(
      FullTrackName({TrackNamespace({"ns"}), "track"}),
      kDefaultPriority,
      std::nullopt,
      true,
      LocationType::LargestGroup,
      std::nullopt,
      0,
      inputParams);

  // The invalid param should have been skipped
  EXPECT_EQ(req.params.size(), 0);
}

TEST_F(ParameterValidationFlowTest, FetchConstructorSkipsInvalidParam) {
  // DELIVERY_TIMEOUT is NOT allowed for FETCH
  // Fetch constructor validates and skips invalid params
  std::vector<Parameter> inputParams{Parameter(
      folly::to_underlying(TrackRequestParamKey::DELIVERY_TIMEOUT), 5000)};

  Fetch fetch(
      RequestID(1),
      FullTrackName({TrackNamespace({"ns"}), "track"}),
      AbsoluteLocation{0, 0},
      AbsoluteLocation{10, 10},
      kDefaultPriority,
      GroupOrder::OldestFirst,
      inputParams);

  // The invalid param should have been skipped
  EXPECT_EQ(fetch.params.size(), 0);
}

TEST_F(ParameterValidationFlowTest, ParseParamsIgnoresInvalidParam) {
  // Create a SubscribeRequest with a VALID param first
  std::vector<Parameter> validParams{Parameter(
      folly::to_underlying(TrackRequestParamKey::DELIVERY_TIMEOUT), 5000)};

  auto req = SubscribeRequest::make(
      FullTrackName({TrackNamespace({"ns"}), "track"}),
      kDefaultPriority,
      std::nullopt,
      true,
      LocationType::LargestGroup,
      std::nullopt,
      0,
      validParams);

  // Serialize
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  auto writeRes = writer_.writeSubscribeRequest(writeBuf, req);
  EXPECT_TRUE(writeRes.hasValue());

  // Now manually append an invalid param (EXPIRES) to the serialized buffer
  // For testing the receive path, we create a separate SubscribeRequest
  // that bypasses write-time validation by using a Parameters without
  // frameType

  // Create a SubscribeRequest struct directly (not via make()) so we can
  // add params that bypass validation
  SubscribeRequest reqWithInvalidParam{
      RequestID(0),
      FullTrackName({TrackNamespace({"ns2"}), "track2"}),
      kDefaultPriority,
      GroupOrder::OldestFirst,
      true,
      LocationFilter::relativeStart(1),
      std::nullopt};

  // Add valid param using insertParam
  reqWithInvalidParam.params.insertParam(Parameter(
      folly::to_underlying(TrackRequestParamKey::DELIVERY_TIMEOUT), 5000));
  // Try to insert EXPIRES which is invalid for SUBSCRIBE - it will be
  // rejected
  auto insertResult = reqWithInvalidParam.params.insertParam(
      Parameter(folly::to_underlying(TrackRequestParamKey::EXPIRES), 1000));
  // The insertion of invalid param should fail
  EXPECT_TRUE(insertResult.hasError());

  // Verify only the valid param is present
  EXPECT_EQ(reqWithInvalidParam.params.size(), 1);

  // Serialize the request
  folly::IOBufQueue writeBuf2{folly::IOBufQueue::cacheChainLength()};
  auto writeRes2 =
      writer_.writeSubscribeRequest(writeBuf2, reqWithInvalidParam);
  EXPECT_TRUE(writeRes2.hasValue());

  // Parse and verify DELIVERY_TIMEOUT is present
  auto serialized = writeBuf2.move();
  folly::io::Cursor cursor(serialized.get());

  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::SUBSCRIBE));

  auto parseRes = parser_.parseSubscribeRequest(cursor, frameLength(cursor));
  EXPECT_TRUE(parseRes.hasValue());

  // DELIVERY_TIMEOUT should be present (valid for SUBSCRIBE)
  // EXPIRES should not be present (was rejected during insertion)
  bool foundDeliveryTimeout = false;
  bool foundExpires = false;
  for (const auto& param : parseRes->params) {
    if (param.key ==
        folly::to_underlying(TrackRequestParamKey::DELIVERY_TIMEOUT)) {
      foundDeliveryTimeout = true;
    }
    if (param.key == folly::to_underlying(TrackRequestParamKey::EXPIRES)) {
      foundExpires = true;
    }
  }
  EXPECT_TRUE(foundDeliveryTimeout);
  EXPECT_FALSE(foundExpires);
}

TEST_F(ParameterValidationFlowTest, SubscribeOkRejectsInvalidParam) {
  // This tests the same code path as MoQForwarder::Subscriber::setParam()
  // DELIVERY_TIMEOUT is NOT allowed for SUBSCRIBE_OK (only for PUBLISH_OK,
  // SUBSCRIBE, SUBSCRIBE_UPDATE)
  SubscribeOk subscribeOk;
  subscribeOk.requestID = RequestID(1);
  subscribeOk.trackAlias = TrackAlias(1);
  subscribeOk.expires = std::chrono::milliseconds(1000);
  subscribeOk.groupOrder = GroupOrder::OldestFirst;
  subscribeOk.largest = std::nullopt;

  // Try to insert a param that's not allowed for SUBSCRIBE_OK
  auto result = subscribeOk.params.insertParam(Parameter(
      folly::to_underlying(TrackRequestParamKey::DELIVERY_TIMEOUT), 5000));

  // The insertion should fail
  EXPECT_TRUE(result.hasError());
  EXPECT_EQ(result.error(), ErrorCode::INVALID_REQUEST_ID);
  EXPECT_EQ(subscribeOk.params.size(), 0);

  // Try to insert a param that IS allowed for SUBSCRIBE_OK (EXPIRES)
  auto result2 = subscribeOk.params.insertParam(
      Parameter(folly::to_underlying(TrackRequestParamKey::EXPIRES), 1000));

  // This should succeed
  EXPECT_TRUE(result2.hasValue());
  EXPECT_EQ(subscribeOk.params.size(), 1);
}

class UnknownParamTest : public ::testing::Test {
 protected:
  // Build a minimal SUBSCRIBE payload with one unknown parameter.
  // The param key is delta-encoded.
  folly::IOBufQueue buildSubscribeWithUnknownParam(uint64_t /*version*/) {
    folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
    size_t size = 0;
    bool error = false;

    // Request ID = 0
    writeVarint(writeBuf, 0, size, error);

    // Full Track Name: 1 namespace tuple with "ns", track name "track"
    // Namespace count
    writeVarint(writeBuf, 1, size, error);
    // Namespace entry "ns" - length-prefixed
    writeVarint(writeBuf, 2, size, error);
    writeBuf.append("ns", 2);
    size += 2;
    // Track name "t" - length-prefixed
    writeVarint(writeBuf, 1, size, error);
    writeBuf.append("t", 1);
    size += 1;

    // Number of params = 1 (the unknown param)
    writeVarint(writeBuf, 1, size, error);

    // Unknown even param key = 9998 (not in kParamAllowlist)
    // Delta-encoded from 0, so the key itself.
    uint64_t unknownKey = 9998;
    writeVarint(writeBuf, unknownKey, size, error);
    // Even key -> int param: value varint
    writeVarint(writeBuf, 42, size, error);

    // Prepend frame header: frame type + 2-byte BE length
    folly::IOBufQueue headerBuf{folly::IOBufQueue::cacheChainLength()};
    size_t headerSize = 0;
    writeVarint(
        headerBuf,
        folly::to_underlying(FrameType::SUBSCRIBE),
        headerSize,
        error);
    // 2-byte big-endian length
    uint16_t sizeVal = folly::Endian::big(static_cast<uint16_t>(size));
    headerBuf.append(&sizeVal, 2);

    headerBuf.append(writeBuf.move());
    return headerBuf;
  }
};

TEST_F(UnknownParamTest, UnknownParamRejectedInV16) {
  auto buf = buildSubscribeWithUnknownParam(kVersionDraft16);
  auto data = buf.move();
  folly::io::Cursor cursor(data.get());

  MoQFrameParser parser;
  parser.initializeVersion(kVersionDraft16);

  // Skip frame type
  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  ASSERT_TRUE(frameType.has_value());
  EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::SUBSCRIBE));

  // Read length
  auto length = static_cast<size_t>(cursor.readBE<uint16_t>());

  auto result = parser.parseSubscribeRequest(cursor, length);
  EXPECT_FALSE(result.hasValue());
  EXPECT_EQ(result.error(), ErrorCode::PROTOCOL_VIOLATION);
}

namespace {
folly::Expected<SubscribeRequest, ErrorCode> roundtripSubscribeWithRendezvous(
    uint64_t version,
    uint64_t timeoutMs) {
  MoQFrameWriter writer;
  writer.initializeVersion(version);
  MoQFrameParser parser;
  parser.initializeVersion(version);

  SubscribeRequest req;
  req.requestID = RequestID(1);
  req.fullTrackName = FullTrackName({TrackNamespace({"ns"}), "track"});
  req.filter = LocationFilter::nextObject();
  // Insert key 0x04 directly so the test exercises the parser path that
  // distinguishes RENDEZVOUS_TIMEOUT from MAX_CACHE_DURATION by version.
  req.params.setMajorVersion(getDraftMajorVersion(version));
  CHECK(req.params
            .insertParam(Parameter(
                folly::to_underlying(TrackRequestParamKey::RENDEZVOUS_TIMEOUT),
                timeoutMs))
            .hasValue());

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  auto writeRes = writer.writeSubscribeRequest(writeBuf, req);
  if (!writeRes) {
    return folly::makeUnexpected(ErrorCode::INTERNAL_ERROR);
  }

  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  CHECK(frameType.has_value());
  CHECK_EQ(frameType->first, folly::to_underlying(FrameType::SUBSCRIBE));
  auto bodyLen = static_cast<size_t>(cursor.readBE<uint16_t>());
  return parser.parseSubscribeRequest(cursor, bodyLen);
}
} // namespace

// v18 SUBSCRIBE with key 0x04 must surface as an integer param on the parsed
// SubscribeRequest so the relay can consume RENDEZVOUS_TIMEOUT.
TEST(RendezvousTimeoutParamTest, V18SubscribeExposesParam) {
  auto parsed = roundtripSubscribeWithRendezvous(kVersionDraft18, 1500);
  ASSERT_TRUE(parsed.hasValue());
  auto val = getFirstIntParam(
      parsed->params, TrackRequestParamKey::RENDEZVOUS_TIMEOUT);
  ASSERT_TRUE(val.has_value());
  EXPECT_EQ(*val, 1500u);
}

// v18 non-SUBSCRIBE frames must not accept key 0x04 — insertParam rejects.
TEST(RendezvousTimeoutParamTest, V18NonSubscribeInsertRejected) {
  Parameters fetchParams(FrameType::FETCH);
  fetchParams.setMajorVersion(18);
  auto res = fetchParams.insertParam(Parameter(
      folly::to_underlying(TrackRequestParamKey::RENDEZVOUS_TIMEOUT), 1000));
  EXPECT_TRUE(res.hasError());
  EXPECT_EQ(fetchParams.size(), 0);
}

namespace {
// Hand-build a SUBSCRIBE wire frame carrying a single integer parameter
// (`key`, `value`). `key` MUST be even (parser treats odd keys as
// length-prefixed). Bypasses Parameters::insertParam validation so the test
// can produce frames whose params would be rejected at construction time.
folly::IOBufQueue
buildSubscribeWithIntParam(uint64_t /*version*/, uint64_t key, uint64_t value) {
  folly::IOBufQueue body{folly::IOBufQueue::cacheChainLength()};
  size_t size = 0;
  bool error = false;

  writeVarint(body, 0, size, error); // Request ID = 0
  writeVarint(body, 1, size, error); // Namespace count = 1
  writeVarint(body, 2, size, error); // "ns"
  body.append("ns", 2);
  size += 2;
  writeVarint(body, 1, size, error); // track name "t"
  body.append("t", 1);
  size += 1;

  writeVarint(body, 1, size, error); // numParams = 1
  // Keys are delta-encoded from the previous key (initially 0), so the first
  // param's delta equals the absolute key.
  writeVarint(body, key, size, error);
  writeVarint(body, value, size, error);

  folly::IOBufQueue framed{folly::IOBufQueue::cacheChainLength()};
  size_t headerSize = 0;
  writeVarint(
      framed, folly::to_underlying(FrameType::SUBSCRIBE), headerSize, error);
  uint16_t sizeVal = folly::Endian::big(static_cast<uint16_t>(size));
  framed.append(&sizeVal, 2);
  framed.append(body.move());
  return framed;
}

folly::Expected<SubscribeRequest, ErrorCode> parseFramedSubscribe(
    uint64_t version,
    folly::IOBufQueue framed) {
  MoQFrameParser parser;
  parser.initializeVersion(version);
  auto serialized = framed.move();
  folly::io::Cursor cursor(serialized.get());
  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  CHECK(frameType.has_value());
  CHECK_EQ(frameType->first, folly::to_underlying(FrameType::SUBSCRIBE));
  auto bodyLen = static_cast<size_t>(cursor.readBE<uint16_t>());
  return parser.parseSubscribeRequest(cursor, bodyLen);
}
} // namespace

// Draft 18 §10.2.1 (Parameter Scope): a known parameter that appears on a
// message type its definition does not list MUST cause PROTOCOL_VIOLATION.
// PUBLISHER_PRIORITY is extensions-only (rejected by isParamAllowed
// for SUBSCRIBE) and is not request-specific, so it exercises the
// insertParam path that the new strict-scope check guards.
TEST(ParamScopeTest, V18SubscribeWithDisallowedKnownParamIsProtocolViolation) {
  auto framed = buildSubscribeWithIntParam(
      kVersionDraft18,
      folly::to_underlying(TrackRequestParamKey::PUBLISHER_PRIORITY),
      42);
  auto res = parseFramedSubscribe(kVersionDraft18, std::move(framed));
  ASSERT_FALSE(res.hasValue());
  EXPECT_EQ(res.error(), ErrorCode::PROTOCOL_VIOLATION);
}

// Pre-v18 drafts predate §10.2.1's strict requirement: receivers should
// silently ignore out-of-scope params for compatibility with peers that
// produced them. Verify v17 keeps that behavior so this commit doesn't
// regress older deployments.
TEST(ParamScopeTest, PreV18SubscribeWithDisallowedKnownParamSilentlyIgnored) {
  auto framed = buildSubscribeWithIntParam(
      kVersionDraft17,
      folly::to_underlying(TrackRequestParamKey::PUBLISHER_PRIORITY),
      42);
  auto res = parseFramedSubscribe(kVersionDraft17, std::move(framed));
  ASSERT_TRUE(res.hasValue());
  // Param was dropped during parse, not retained on SubscribeRequest.
  auto val =
      getFirstIntParam(res->params, TrackRequestParamKey::PUBLISHER_PRIORITY);
  EXPECT_FALSE(val.has_value());
}

// RENDEZVOUS_TIMEOUT is valid only on SUBSCRIBE in v18. The receive path
// for any other message type must also yield PROTOCOL_VIOLATION — this
// covers the wire-receive analogue of V18NonSubscribeInsertRejected, which
// only exercised the insertParam API.
TEST(ParamScopeTest, V18FetchWithRendezvousTimeoutIsProtocolViolation) {
  // Build a FETCH whose params contain RENDEZVOUS_TIMEOUT by going through
  // the writer with no majorVersion on the Parameters object (so
  // insertParam's v18-scope check is bypassed and the writer just serializes
  // the requested key/value pair). The receiver, initialized to v18, must
  // then reject the frame per §10.2.1.
  MoQFrameWriter writer;
  writer.initializeVersion(kVersionDraft18);
  Fetch fetch;
  fetch.requestID = RequestID(1);
  fetch.fullTrackName = FullTrackName({TrackNamespace({"ns"}), "track"});
  fetch.priority = kDefaultPriority;
  fetch.groupOrder = GroupOrder::OldestFirst;
  fetch.args = StandaloneFetch(AbsoluteLocation{0, 0}, AbsoluteLocation{1, 0});
  // Do NOT call setMajorVersion — leaves MAX_CACHE_DURATION's allow-all set
  // active so insertParam succeeds for FETCH.
  CHECK(fetch.params
            .insertParam(Parameter(
                folly::to_underlying(TrackRequestParamKey::RENDEZVOUS_TIMEOUT),
                1000))
            .hasValue());

  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  auto writeRes = writer.writeFetch(writeBuf, fetch);
  ASSERT_TRUE(writeRes.hasValue());

  MoQFrameParser parser;
  parser.initializeVersion(kVersionDraft18);
  auto serialized = writeBuf.move();
  folly::io::Cursor cursor(serialized.get());
  auto frameType = quic::follyutils::decodeQuicInteger(cursor);
  ASSERT_TRUE(frameType.has_value());
  EXPECT_EQ(frameType->first, folly::to_underlying(FrameType::FETCH));
  auto bodyLen = static_cast<size_t>(cursor.readBE<uint16_t>());
  auto parsed = parser.parseFetch(cursor, bodyLen);
  ASSERT_FALSE(parsed.hasValue());
  EXPECT_EQ(parsed.error(), ErrorCode::PROTOCOL_VIOLATION);
}

// Tests for v16-specific track property param restrictions
TEST_F(ParametersIsParamAllowedTest, TrackPropertyParamRejectedInV16) {
  // MAX_CACHE_DURATION and PUBLISHER_PRIORITY are extensions-only in v16
  Parameters params(FrameType::SUBSCRIBE_OK);
  params.setMajorVersion(16);

  EXPECT_FALSE(params.isParamAllowed(TrackRequestParamKey::MAX_CACHE_DURATION));
  EXPECT_FALSE(params.isParamAllowed(TrackRequestParamKey::PUBLISHER_PRIORITY));
}

TEST_F(ParametersIsParamAllowedTest, DeliveryTimeoutAllowedInV16Subscribe) {
  Parameters params(FrameType::SUBSCRIBE);
  params.setMajorVersion(16);

  EXPECT_TRUE(params.isParamAllowed(TrackRequestParamKey::DELIVERY_TIMEOUT));
}

// In draft 18+, key 0x04 is RENDEZVOUS_TIMEOUT (only valid on SUBSCRIBE).
// In draft 16/17 it remains MAX_CACHE_DURATION which is extensions-only.
TEST_F(ParametersIsParamAllowedTest, RendezvousTimeoutAllowedInV18Subscribe) {
  Parameters subV18(FrameType::SUBSCRIBE);
  subV18.setMajorVersion(18);
  EXPECT_TRUE(subV18.isParamAllowed(TrackRequestParamKey::RENDEZVOUS_TIMEOUT));
}

TEST_F(
    ParametersIsParamAllowedTest,
    RendezvousTimeoutDisallowedInV18NonSubscribe) {
  for (auto frame :
       {FrameType::FETCH,
        FrameType::SUBSCRIBE_OK,
        FrameType::PUBLISH,
        FrameType::PUBLISH_OK}) {
    Parameters params(frame);
    params.setMajorVersion(18);
    EXPECT_FALSE(
        params.isParamAllowed(TrackRequestParamKey::RENDEZVOUS_TIMEOUT))
        << "frame=" << folly::to_underlying(frame);
  }
}

TEST_F(
    ParametersIsParamAllowedTest,
    MaxCacheDurationParamStillDisallowedInV17) {
  // In v16/v17 MAX_CACHE_DURATION is extensions-only — not a param.
  Parameters subV17(FrameType::SUBSCRIBE);
  subV17.setMajorVersion(17);
  EXPECT_FALSE(subV17.isParamAllowed(TrackRequestParamKey::MAX_CACHE_DURATION));
}

TEST_F(ParametersIsParamAllowedTest, IsRendezvousTimeoutParamHelper) {
  const auto key =
      folly::to_underlying(TrackRequestParamKey::RENDEZVOUS_TIMEOUT);
  EXPECT_TRUE(isRendezvousTimeoutParam(key, 18));
  EXPECT_TRUE(isRendezvousTimeoutParam(key, 20));
  EXPECT_FALSE(isRendezvousTimeoutParam(key, 17));
  EXPECT_FALSE(isRendezvousTimeoutParam(key, 16));
  // Other keys are never rendezvous timeout.
  EXPECT_FALSE(isRendezvousTimeoutParam(
      folly::to_underlying(TrackRequestParamKey::DELIVERY_TIMEOUT), 18));
}

TEST_F(ParametersIsParamAllowedTest, DeliveryTimeoutAllowedInV16PublishOk) {
  // DELIVERY_TIMEOUT is allowed in PUBLISH_OK
  Parameters params(FrameType::PUBLISH_OK);
  params.setMajorVersion(16);

  EXPECT_TRUE(params.isParamAllowed(TrackRequestParamKey::DELIVERY_TIMEOUT));
}

TEST_F(ParametersIsParamAllowedTest, GroupOrderStillAllowedInV16PublishOk) {
  Parameters params(FrameType::PUBLISH_OK);
  params.setMajorVersion(16);

  EXPECT_TRUE(params.isParamAllowed(TrackRequestParamKey::GROUP_ORDER));
}

// Verify that a parse underflow doesn't corrupt delta-encoded object ID
// state.
TEST_P(MoQFramerTest, SubgroupObjectUnderflowDoesNotCorruptDeltaState) {
  auto streamType =
      getSubgroupStreamType(GetParam(), SubgroupIDFormat::Zero, false, false);
  auto sgOptions = getSubgroupOptions(GetParam(), streamType);
  ObjectHeader obj(1, 0, 0, 128, ObjectStatus::NORMAL, noExtensions(), 4);
  folly::IOBufQueue writeBuf{folly::IOBufQueue::cacheChainLength()};
  writer_.writeSubgroupHeader(
      writeBuf,
      TrackAlias(1),
      obj,
      SubgroupOptions{.subgroupIDFormat = SubgroupIDFormat::Zero});
  writer_.writeStreamObject(
      writeBuf, streamType, obj, folly::IOBuf::copyBuffer("AAAA"));
  obj.id = 1;
  writer_.writeStreamObject(
      writeBuf, streamType, obj, folly::IOBuf::copyBuffer("BBBB"));
  auto serialized = writeBuf.move();

  folly::io::Cursor cursor(serialized.get());
  parseStreamType(cursor);
  auto hdr =
      parser_.parseSubgroupHeader(cursor, cursor.totalLength(), sgOptions);
  ASSERT_TRUE(hdr.hasValue());

  // Parse object 0 successfully
  auto r0 = parser_.parseSubgroupObjectHeader(
      cursor, cursor.totalLength(), hdr->value.objectHeader, sgOptions);
  ASSERT_TRUE(r0.hasValue());
  EXPECT_EQ(r0->value.id, 0);
  cursor.skip(*r0->value.length);

  // Trigger underflow on object 1 by passing only 1 byte (ID varint only)
  auto obj1Offset = cursor.getCurrentPosition();
  {
    folly::io::Cursor truncCursor(serialized.get());
    truncCursor.skip(obj1Offset);
    auto uf = parser_.parseSubgroupObjectHeader(
        truncCursor, 1, hdr->value.objectHeader, sgOptions);
    EXPECT_EQ(uf.error(), ErrorCode::PARSE_UNDERFLOW);
  }

  // Re-parse object 1 with full data — ID must still be 1, not 2
  auto r1 = parser_.parseSubgroupObjectHeader(
      cursor, cursor.totalLength(), hdr->value.objectHeader, sgOptions);
  ASSERT_TRUE(r1.hasValue());
  EXPECT_EQ(r1->value.id, 1);
}
