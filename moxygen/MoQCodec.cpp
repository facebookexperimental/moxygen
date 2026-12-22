/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "moxygen/MoQCodec.h"
#include "moxygen/MoQCheck.h"

#include <folly/logging/xlog.h>

#include <iomanip>

namespace moxygen {

namespace {
using FrameDirection = MoQFrameObserver::Direction;
using DataStream = MoQFrameObserver::DataStream;
} // namespace

void MoQCodec::onIngressStart(std::unique_ptr<folly::IOBuf> data) {
  ingress_.append(std::move(data));
}

folly::Expected<folly::Unit, ErrorCode> MoQControlCodec::parseFrameHeaderType(
    folly::io::Cursor& cursor,
    size_t& remainingLength) {
  auto type = moqFrameParser_.decodeVarint(cursor);
  if (!type) {
    XLOG(DBG6) << __func__ << " underflow";
    return folly::makeUnexpected(ErrorCode::PARSE_UNDERFLOW);
  }
  curFrameType_ = FrameType(type->first);
  remainingLength -= type->second;
  if (!checkFrameAllowed(curFrameType_)) {
    XLOG(DBG4) << "Frame not allowed: 0x" << std::setfill('0')
               << std::setw(sizeof(uint64_t) * 2) << std::hex
               << (uint64_t)curFrameType_ << " on streamID=" << streamId_;
    return folly::makeUnexpected(ErrorCode::PROTOCOL_VIOLATION);
  }
  if (callback_) {
    callback_->onFrame(curFrameType_);
  }
  parseState_ = ParseState::FRAME_LENGTH;
  return folly::unit;
}

folly::Expected<folly::Unit, ErrorCode> MoQControlCodec::parseFrameLength(
    folly::io::Cursor& cursor,
    size_t& remainingLength) {
  uint64_t length = 0;
  size_t bytesParsed = 0;

  if (remainingLength < 2) {
    XLOG(DBG6) << __func__ << " underflow";
    return folly::makeUnexpected(ErrorCode::PARSE_UNDERFLOW);
  }
  // Parse the length as a 16 bit integer
  length = cursor.readBE<uint16_t>();
  bytesParsed = 2;
  curFrameLength_ = length;
  remainingLength -= bytesParsed;
  parseState_ = ParseState::FRAME_PAYLOAD;
  return folly::unit;
}

MoQCodec::ParseResult MoQControlCodec::onIngress(
    std::unique_ptr<folly::IOBuf> data,
    bool eom) {
  onIngressStart(std::move(data));
  size_t remainingLength = ingress_.chainLength();
  folly::io::Cursor cursor(ingress_.front());
  while (!connError_ && remainingLength > 0) {
    switch (parseState_) {
      case ParseState::FRAME_HEADER_TYPE: {
        auto res = parseFrameHeaderType(cursor, remainingLength);
        if (res.hasError()) {
          connError_ = res.error();
          break;
        }
        [[fallthrough]];
      }
      case ParseState::FRAME_LENGTH: {
        auto res = parseFrameLength(cursor, remainingLength);
        if (res.hasError()) {
          connError_ = res.error();
          break;
        }
        [[fallthrough]];
      }
      case ParseState::FRAME_PAYLOAD: {
        if (remainingLength < curFrameLength_) {
          XLOG(DBG6) << __func__ << " underflow";
          connError_ = ErrorCode::PARSE_UNDERFLOW;
          break;
        }
        auto res = parseFrame(cursor);
        if (res.hasError()) {
          XLOG(DBG6) << __func__ << " " << uint32_t(res.error());
          if (res.error() == ErrorCode::PARSE_UNDERFLOW) {
            XLOG(ERR) << "Frame underflow -> parse error";
            connError_ = ErrorCode::PROTOCOL_VIOLATION;
          } else {
            connError_ = res.error();
          }
          break;
        }
        parseState_ = ParseState::FRAME_HEADER_TYPE;
        remainingLength -= curFrameLength_;
        break;
      }
    }
  }
  onIngressEnd(remainingLength, eom, callback_);

  if (connError_) {
    return ParseResult::ERROR_TERMINATE;
  }
  return ParseResult::CONTINUE;
}

void MoQCodec::onIngressEnd(
    size_t remainingLength,
    bool eom,
    Callback* callback) {
  if (connError_) {
    if (connError_.value() == ErrorCode::PARSE_UNDERFLOW && !eom) {
      ingress_.trimStart(ingress_.chainLength() - remainingLength);
      connError_.reset();
      return;
    } else if (callback) {
      XLOG(ERR) << "Conn error=" << uint32_t(*connError_);
      callback->onConnectionError(*connError_);
    }
  }
  // we parsed everything, or connection error
  ingress_.move();
}

MoQCodec::ParseResult MoQObjectStreamCodec::onIngress(
    std::unique_ptr<folly::IOBuf> data,
    bool endOfStream) {
  onIngressStart(std::move(data));
  folly::IOBuf empty;
  folly::io::Cursor cursor(ingress_.empty() ? &empty : ingress_.front());
  size_t totalBytesConsumed = 0;

  auto trimStart = [&]() {
    if (totalBytesConsumed > 0) {
      ingress_.trimStart(totalBytesConsumed);
      totalBytesConsumed = 0;
    }
  };

  auto splitAndResetCursor = [&](size_t size) {
    std::unique_ptr<folly::IOBuf> payload;
    if (size == ingress_.chainLength()) {
      payload = ingress_.move();
      cursor = folly::io::Cursor(&empty);
    } else {
      if (size > 0) {
        payload = ingress_.split(size);
      }
      // Reset cursor after split (or after trimStart if size == 0)
      cursor = folly::io::Cursor(ingress_.front());
    }
    return payload;
  };

  auto availableForObject = [&](uint64_t objectLength) {
    return std::min(
        ingress_.chainLength(),
        static_cast<size_t>(std::min(
            objectLength,
            static_cast<uint64_t>(std::numeric_limits<size_t>::max()))));
  };

  bool objectBlocked = false;
  while (!connError_ && ingress_.chainLength() > totalBytesConsumed) {
    switch (parseState_) {
      case ParseState::STREAM_HEADER_TYPE: {
        auto type = moqFrameParser_.decodeVarint(cursor);
        if (!type) {
          XLOG(DBG6) << __func__ << " underflow";
          connError_ = ErrorCode::PARSE_UNDERFLOW;
          break;
        }
        totalBytesConsumed += type->second;
        auto version = moqFrameParser_.getVersion();
        streamType_ = StreamType(type->first);
        if (streamType_ == StreamType::FETCH_HEADER) {
          parseState_ = ParseState::FETCH_HEADER;
        } else if (isPaddingStreamType(version, type->first)) {
          parseState_ = ParseState::PADDING_STREAM;
          if (frameObserver_) {
            frameObserver_->onPaddingStream(
                FrameDirection::Received, DataStream{streamId_});
          }
        } else if (isValidSubgroupType(version, type->first)) {
          parseState_ = ParseState::OBJECT_STREAM;
          subgroupOptions_ = getSubgroupOptions(version, streamType_);
          streamType_ = StreamType::SUBGROUP_HEADER_SG;
        } else {
          XLOG(ERR) << "Invalid stream type: 0x" << std::setfill('0')
                    << std::setw(sizeof(uint64_t) * 2) << std::hex
                    << (uint64_t)type->first << " on streamID=" << streamId_;
          connError_.emplace(ErrorCode::PROTOCOL_VIOLATION);
          break;
        }
        break;
      }
      case ParseState::PADDING_STREAM: {
        size_t remainingLength = ingress_.chainLength() - totalBytesConsumed;
        auto res = parsePaddingData(cursor, remainingLength);
        if (res.hasError()) {
          XLOG(DBG4) << __func__ << " " << uint32_t(res.error());
          connError_ = res.error();
          break;
        }
        totalBytesConsumed = ingress_.chainLength();
        if (endOfStream) {
          parseState_ = ParseState::STREAM_FIN_DELIVERED;
        }
        break;
      }
      case ParseState::FETCH_HEADER: {
        size_t remainingLength = ingress_.chainLength() - totalBytesConsumed;
        auto res = moqFrameParser_.parseFetchHeader(cursor, remainingLength);
        auto* header = res.get_pointer();
        if (!header) {
          XLOG(DBG4) << __func__ << " " << uint32_t(res.error());
          connError_ = res.error();
          break;
        }
        totalBytesConsumed += header->bytesConsumed;
        auto requestID = header->value;
        if (frameObserver_) {
          frameObserver_->onFetchHeader(
              FrameDirection::Received, DataStream{streamId_}, requestID.value);
        }
        if (callback_) {
          auto result = callback_->onFetchHeader(requestID);
          if (result == ParseResult::ERROR_TERMINATE) {
            XLOG(DBG4) << __func__ << " fetch callback returned terminate";
            return result;
          }
        }
        parseState_ = ParseState::MULTI_OBJECT_HEADER;
        break;
      }
      case ParseState::OBJECT_STREAM: {
        size_t remainingLength = ingress_.chainLength() - totalBytesConsumed;
        auto res = moqFrameParser_.parseSubgroupHeader(
            cursor, remainingLength, subgroupOptions_);
        auto* header = res.get_pointer();
        if (!header) {
          XLOG(DBG6) << __func__ << " " << uint32_t(res.error());
          connError_ = res.error();
          break;
        }
        totalBytesConsumed += header->bytesConsumed;
        curObjectHeader_ = header->value.objectHeader;
        trackAlias_ = header->value.trackAlias;
        parseState_ = ParseState::MULTI_OBJECT_HEADER;
        MOQ_CHECK(streamType_ == StreamType::SUBGROUP_HEADER_SG);
        if (frameObserver_) {
          frameObserver_->onSubgroupHeader(
              FrameDirection::Received,
              DataStream{streamId_},
              trackAlias_,
              curObjectHeader_.group,
              curObjectHeader_.subgroup,
              curObjectHeader_.priority,
              subgroupOptions_);
        }
        if (callback_) {
          auto result = callback_->onSubgroup(
              header->value.trackAlias,
              curObjectHeader_.group,
              curObjectHeader_.subgroup,
              curObjectHeader_.priority,
              subgroupOptions_);
          if (result == ParseResult::BLOCKED) {
            ingress_.trimStart(ingress_.chainLength() - cursor.totalLength());
            return ParseResult::BLOCKED;
          } else if (result == ParseResult::ERROR_TERMINATE) {
            XLOG(DBG) << "subgroup callback returned ERROR_TERIMNATE";
            return result;
          }
        }
        break;
      }
      case ParseState::MULTI_OBJECT_HEADER: {
        size_t remainingLength = ingress_.chainLength() - totalBytesConsumed;
        if (streamType_ == StreamType::FETCH_HEADER) {
          auto fetchRes = moqFrameParser_.parseFetchObjectHeader(
              cursor, remainingLength, curObjectHeader_);
          auto* fetchObject = fetchRes.get_pointer();
          if (!fetchObject) {
            XLOG(DBG4) << __func__ << " " << uint32_t(fetchRes.error());
            connError_ = fetchRes.error();
            break;
          }
          totalBytesConsumed += fetchObject->bytesConsumed;

          // Handle the variant result
          if (std::holds_alternative<MoQFrameParser::EndOfRangeMarker>(
                  fetchObject->value)) {
            // End of Range marker received
            auto& marker =
                std::get<MoQFrameParser::EndOfRangeMarker>(fetchObject->value);
            if (frameObserver_) {
              frameObserver_->onFetchEndOfRange(
                  FrameDirection::Received,
                  DataStream{streamId_},
                  marker.groupId,
                  marker.objectId,
                  marker.isUnknownOrNonexistent ? FetchRangeEnd::Unknown
                                                : FetchRangeEnd::NonExistent);
            }
            if (callback_) {
              auto result = callback_->onEndOfRange(
                  marker.groupId,
                  marker.objectId,
                  marker.isUnknownOrNonexistent);
              if (result == ParseResult::ERROR_TERMINATE) {
                XLOG(DBG) << "onEndOfRange callback returned ERROR_TERMINATE";
                return result;
              }
            }
            // Stay in MULTI_OBJECT_HEADER to parse next object
            break;
          }

          // Normal object header
          curObjectHeader_ = std::get<ObjectHeader>(fetchObject->value);
        } else {
          XDCHECK(streamType_ == StreamType::SUBGROUP_HEADER_SG);
          auto subgroupRes = moqFrameParser_.parseSubgroupObjectHeader(
              cursor, remainingLength, curObjectHeader_, subgroupOptions_);
          auto* subgroupObject = subgroupRes.get_pointer();
          if (!subgroupObject) {
            XLOG(DBG4) << __func__ << " " << uint32_t(subgroupRes.error());
            connError_ = subgroupRes.error();
            break;
          }
          totalBytesConsumed += subgroupObject->bytesConsumed;
          curObjectHeader_ = subgroupObject->value;
        }
        if (frameObserver_) {
          if (streamType_ == StreamType::FETCH_HEADER) {
            frameObserver_->onFetchObject(
                FrameDirection::Received,
                DataStream{streamId_},
                curObjectHeader_);
          } else {
            frameObserver_->onSubgroupObject(
                FrameDirection::Received,
                DataStream{streamId_},
                trackAlias_,
                curObjectHeader_);
          }
        }
        if (curObjectHeader_.status == ObjectStatus::NORMAL) {
          XLOG(DBG2) << "Parsing object with length, need="
                     << *curObjectHeader_.length
                     << " have=" << ingress_.chainLength() - totalBytesConsumed;
          trimStart();

          std::unique_ptr<folly::IOBuf> payload;
          auto chunkLen = availableForObject(*curObjectHeader_.length);
          payload = splitAndResetCursor(chunkLen);
          auto endOfObject = chunkLen == *curObjectHeader_.length;
          if (endOfStream && !endOfObject) {
            XLOG(ERR) << "End of stream before end of object";
            connError_ = ErrorCode::PROTOCOL_VIOLATION;
            XLOG(DBG4) << __func__ << " " << uint32_t(*connError_);
            break;
          }
          if (callback_) {
            auto result = callback_->onObjectBegin(
                curObjectHeader_.group,
                curObjectHeader_.subgroup,
                curObjectHeader_.id,
                curObjectHeader_.priority,
                std::move(curObjectHeader_.extensions),
                *curObjectHeader_.length,
                std::move(payload),
                endOfObject,
                endOfStream && ingress_.chainLength() == 0,
                curObjectHeader_.forwardingPreferenceIsDatagram);
            if (result == ParseResult::BLOCKED) {
              objectBlocked = true;
            } else if (result == ParseResult::ERROR_TERMINATE) {
              XLOG(DBG) << "onObjectBegin callback returned ERROR_TERMINATE";
              return result;
            }
          }
          *curObjectHeader_.length -= chunkLen;
          if (endOfObject) {
            if (endOfStream && ingress_.chainLength() == 0) {
              parseState_ = ParseState::STREAM_FIN_DELIVERED;
            } else {
              parseState_ = ParseState::MULTI_OBJECT_HEADER;
            }
            break;
          } else {
            parseState_ = ParseState::OBJECT_PAYLOAD;
          }
        } else {
          if (callback_) {
            auto result = callback_->onObjectStatus(
                curObjectHeader_.group,
                curObjectHeader_.subgroup,
                curObjectHeader_.id,
                curObjectHeader_.priority,
                curObjectHeader_.status);
            if (result == ParseResult::BLOCKED) {
              objectBlocked = true;
            } else if (result == ParseResult::ERROR_TERMINATE) {
              XLOG(DBG) << "onObjectStatus callback returned ERROR_TERMINATE";
              return result;
            }
          }
          if (curObjectHeader_.status == ObjectStatus::END_OF_TRACK ||
              (streamType_ == StreamType::SUBGROUP_HEADER_SG &&
               curObjectHeader_.status == ObjectStatus::END_OF_GROUP)) {
            parseState_ = ParseState::STREAM_FIN_DELIVERED;
          } else {
            parseState_ = ParseState::MULTI_OBJECT_HEADER;
          }
          break;
        }
        [[fallthrough]];
      }
      case ParseState::OBJECT_PAYLOAD: {
        trimStart();

        std::unique_ptr<folly::IOBuf> payload;
        MOQ_CHECK(curObjectHeader_.length);
        XLOG(DBG2) << "Parsing object with length, need="
                   << *curObjectHeader_.length;
        auto chunkLen = availableForObject(*curObjectHeader_.length);
        payload = splitAndResetCursor(chunkLen);
        *curObjectHeader_.length -= chunkLen;
        if (endOfStream && *curObjectHeader_.length != 0) {
          XLOG(ERR) << "End of stream before end of object remaining length="
                    << *curObjectHeader_.length;
          connError_ = ErrorCode::PROTOCOL_VIOLATION;
          break;
        }
        bool endOfObject = (*curObjectHeader_.length == 0);
        if (callback_ && (payload || endOfObject)) {
          auto result =
              callback_->onObjectPayload(std::move(payload), endOfObject);
          if (result == ParseResult::BLOCKED) {
            objectBlocked = true;
          } else if (result == ParseResult::ERROR_TERMINATE) {
            XLOG(DBG) << "onObjectPayload callback returned ERROR_TERMINATE";
            return result;
          }
        }
        if (endOfObject) {
          parseState_ = ParseState::MULTI_OBJECT_HEADER;
        }
        break;
      }
      case ParseState::STREAM_FIN_DELIVERED: {
        XLOG(DBG2) << "Bytes=" << ingress_.chainLength()
                   << " remaining in STREAM_FIN_DELIVERED";
        connError_ = ErrorCode::PROTOCOL_VIOLATION;
        break;
      }
    }
    if (objectBlocked) {
      break;
    }
  }
  if (objectBlocked) {
    trimStart();
    return ParseResult::BLOCKED;
  }
  trimStart();
  size_t remainingLength = ingress_.chainLength();
  if (endOfStream && parseState_ == ParseState::PADDING_STREAM && !connError_) {
    parseState_ = ParseState::STREAM_FIN_DELIVERED;
  }
  if (endOfStream && parseState_ != ParseState::STREAM_FIN_DELIVERED &&
      !connError_ && callback_) {
    callback_->onEndOfStream();
  }
  onIngressEnd(remainingLength, endOfStream, callback_);

  if (connError_) {
    return ParseResult::ERROR_TERMINATE;
  }
  return ParseResult::CONTINUE;
}

folly::Expected<folly::Unit, ErrorCode> MoQControlCodec::parseSetupFrame(
    folly::io::Cursor& cursor) {
  if (curFrameType_ != FrameType::CLIENT_SETUP &&
      curFrameType_ != FrameType::SERVER_SETUP &&
      curFrameType_ != FrameType::SETUP) {
    XLOG(ERR) << "Invalid message before setup type=" << curFrameType_;
    return folly::makeUnexpected(ErrorCode::PROTOCOL_VIOLATION);
  }
  const bool isServer = dir_ == Direction::SERVER;
  // CLIENT_SETUP and SERVER_SETUP name their sender; SETUP is always the peer.
  const bool fromClient = curFrameType_ == FrameType::SETUP
      ? isServer
      : curFrameType_ == FrameType::CLIENT_SETUP;
  if (fromClient != isServer) {
    return folly::makeUnexpected(ErrorCode::PROTOCOL_VIOLATION);
  }
  seenSetup_ = true;
  auto res = fromClient
      ? moqFrameParser_.parseClientSetup(cursor, curFrameLength_)
      : moqFrameParser_.parseServerSetup(cursor, curFrameLength_);
  auto* setup = res.get_pointer();
  if (!setup) {
    return folly::makeUnexpected(res.error());
  }
  if (fromClient) {
    notifyReceived(&MoQFrameObserver::onClientSetup, *setup);
    if (callback_) {
      callback_->onClientSetup(std::move(*setup));
    }
  } else {
    notifyReceived(&MoQFrameObserver::onServerSetup, *setup);
    if (callback_) {
      callback_->onServerSetup(std::move(*setup));
    }
  }
  return folly::unit;
}

folly::Expected<folly::Unit, ErrorCode> MoQControlCodec::parseFrame(
    folly::io::Cursor& cursor) {
  XLOG(DBG4) << "parsing frame type=" << folly::to_underlying(curFrameType_);
  if (!seenSetup_) {
    return parseSetupFrame(cursor);
  }
  switch (curFrameType_) {
    case FrameType::CLIENT_SETUP:
    case FrameType::SERVER_SETUP:
    case FrameType::SETUP:
      XLOG(ERR) << "Duplicate setup frame";
      return folly::makeUnexpected(ErrorCode::PROTOCOL_VIOLATION);
    case FrameType::SUBSCRIBE: {
      auto res = moqFrameParser_.parseSubscribeRequest(cursor, curFrameLength_);
      auto* msg = res.get_pointer();
      if (!msg) {
        return folly::makeUnexpected(res.error());
      }
      setStreamRequestID(msg->requestID);
      notifyReceived(&MoQFrameObserver::onSubscribe, *msg);
      if (callback_) {
        callback_->onSubscribe(std::move(*msg));
      }
      break;
    }
    case FrameType::REQUEST_UPDATE: {
      auto res = moqFrameParser_.parseRequestUpdate(cursor, curFrameLength_);
      auto* msg = res.get_pointer();
      if (!msg) {
        return folly::makeUnexpected(res.error());
      }
      if (auto rid = getStreamRequestID()) {
        // Stream is bound to the existing request; update has its own id.
        msg->existingRequestID = *rid;
      }
      notifyReceived(&MoQFrameObserver::onRequestUpdate, *msg);
      if (callback_) {
        callback_->onRequestUpdate(std::move(*msg));
      }
      break;
    }
    case FrameType::SUBSCRIBE_OK: {
      auto res = moqFrameParser_.parseSubscribeOk(cursor, curFrameLength_);
      auto* msg = res.get_pointer();
      if (!msg) {
        return folly::makeUnexpected(res.error());
      }
      // d18+: requestID is implicit; recover from the bidi-stream context.
      if (auto rid = takeNextResponseRequestID()) {
        msg->requestID = *rid;
      }
      notifyReceived(&MoQFrameObserver::onSubscribeOk, *msg);
      if (callback_) {
        callback_->onSubscribeOk(std::move(*msg));
      }
      break;
    }
    case FrameType::FETCH_ERROR:
    case FrameType::NAMESPACE:
    case FrameType::SUBSCRIBE_NAMESPACE_ERROR:
    case FrameType::PUBLISH_ERROR: {
      auto res = moqFrameParser_.parseNamespace(cursor, curFrameLength_);
      auto* msg = res.get_pointer();
      if (!msg) {
        return folly::makeUnexpected(res.error());
      }
      notifyReceived(&MoQFrameObserver::onNamespace, *msg);
      if (callback_) {
        callback_->onNamespace(std::move(*msg));
      }
      break;
    }
    // case FrameType::SUBSCRIBE_ERROR:
    case FrameType::REQUEST_ERROR: {
      auto res = moqFrameParser_.parseRequestError(
          cursor, curFrameLength_, curFrameType_);
      auto* msg = res.get_pointer();
      if (!msg) {
        return folly::makeUnexpected(res.error());
      }
      // Draft 18+: requestID is implicit. Terminal uses stream id; FIFO
      // for post-terminal handled by takeNextResponseRequestID(). On older
      // drafts the wire carries it — never overwrite what was parsed.
      if (useBidiRequestStreams(moqFrameParser_.getVersion())) {
        if (auto rid = takeNextResponseRequestID()) {
          msg->requestID = *rid;
        }
      }
      notifyReceived(&MoQFrameObserver::onRequestError, *msg);
      if (callback_) {
        callback_->onRequestError(std::move(*msg), curFrameType_);
      }
      break;
    }
    case FrameType::UNSUBSCRIBE: {
      auto res = moqFrameParser_.parseUnsubscribe(cursor, curFrameLength_);
      auto* msg = res.get_pointer();
      if (!msg) {
        return folly::makeUnexpected(res.error());
      }
      notifyReceived(&MoQFrameObserver::onUnsubscribe, *msg);
      if (callback_) {
        callback_->onUnsubscribe(std::move(*msg));
      }
      break;
    }
    case FrameType::PUBLISH_DONE: {
      auto res = moqFrameParser_.parsePublishDone(cursor, curFrameLength_);
      auto* msg = res.get_pointer();
      if (!msg) {
        return folly::makeUnexpected(res.error());
      }
      // d18+: peek the stream identity (PUBLISH_DONE follows the terminal).
      if (auto rid = getStreamRequestID()) {
        msg->requestID = *rid;
      }
      notifyReceived(&MoQFrameObserver::onPublishDone, *msg);
      if (callback_) {
        callback_->onPublishDone(std::move(*msg));
      }
      break;
    }
    case FrameType::PUBLISH: {
      auto res = moqFrameParser_.parsePublish(cursor, curFrameLength_);
      auto* msg = res.get_pointer();
      if (!msg) {
        return folly::makeUnexpected(res.error());
      }
      setStreamRequestID(msg->requestID);
      notifyReceived(&MoQFrameObserver::onPublish, *msg);
      if (callback_) {
        callback_->onPublish(std::move(*msg));
      }
      break;
    }
    case FrameType::PUBLISH_OK: {
      if (getDraftMajorVersion(moqFrameParser_.getVersion()) >= 18) {
        XLOG(ERR) << "Received deprecated PUBLISH_OK frame in version="
                  << getDraftMajorVersion(moqFrameParser_.getVersion());
        return folly::makeUnexpected(ErrorCode::PROTOCOL_VIOLATION);
      }

      auto res = moqFrameParser_.parsePublishOk(cursor, curFrameLength_);
      auto* msg = res.get_pointer();
      if (!msg) {
        return folly::makeUnexpected(res.error());
      }
      notifyReceived(&MoQFrameObserver::onPublishOk, *msg);
      if (callback_) {
        callback_->onPublishOk(std::move(*msg));
      }
      break;
    }
    case FrameType::MAX_REQUEST_ID: {
      auto res = moqFrameParser_.parseMaxRequestID(cursor, curFrameLength_);
      auto* msg = res.get_pointer();
      if (!msg) {
        return folly::makeUnexpected(res.error());
      }
      notifyReceived(&MoQFrameObserver::onMaxRequestID, *msg);
      if (callback_) {
        callback_->onMaxRequestID(std::move(*msg));
      }
      break;
    }
    case FrameType::REQUESTS_BLOCKED: {
      auto res = moqFrameParser_.parseRequestsBlocked(cursor, curFrameLength_);
      auto* msg = res.get_pointer();
      if (!msg) {
        return folly::makeUnexpected(res.error());
      }
      notifyReceived(&MoQFrameObserver::onRequestsBlocked, *msg);
      if (callback_) {
        callback_->onRequestsBlocked(*msg);
      }
      break;
    }
    case FrameType::FETCH: {
      auto res = moqFrameParser_.parseFetch(cursor, curFrameLength_);
      auto* msg = res.get_pointer();
      if (!msg) {
        return folly::makeUnexpected(res.error());
      }
      setStreamRequestID(msg->requestID);
      notifyReceived(&MoQFrameObserver::onFetch, *msg);
      if (callback_) {
        callback_->onFetch(std::move(*msg));
      }
      break;
    }
    case FrameType::FETCH_CANCEL: {
      auto res = moqFrameParser_.parseFetchCancel(cursor, curFrameLength_);
      auto* msg = res.get_pointer();
      if (!msg) {
        return folly::makeUnexpected(res.error());
      }
      notifyReceived(&MoQFrameObserver::onFetchCancel, *msg);
      if (callback_) {
        callback_->onFetchCancel(std::move(*msg));
      }
      break;
    }
    case FrameType::FETCH_OK: {
      auto res = moqFrameParser_.parseFetchOk(cursor, curFrameLength_);
      auto* msg = res.get_pointer();
      if (!msg) {
        return folly::makeUnexpected(res.error());
      }
      // d18+: requestID is implicit; recover from the bidi-stream context.
      if (auto rid = takeNextResponseRequestID()) {
        msg->requestID = *rid;
      }
      notifyReceived(&MoQFrameObserver::onFetchOk, *msg);
      if (callback_) {
        callback_->onFetchOk(std::move(*msg));
      }
      break;
    }
    case FrameType::PUBLISH_NAMESPACE: {
      auto res = moqFrameParser_.parsePublishNamespace(cursor, curFrameLength_);
      auto* msg = res.get_pointer();
      if (!msg) {
        return folly::makeUnexpected(res.error());
      }
      setStreamRequestID(msg->requestID);
      notifyReceived(&MoQFrameObserver::onPublishNamespace, *msg);
      if (callback_) {
        callback_->onPublishNamespace(std::move(*msg));
      }
      break;
    }
    case FrameType::SUBSCRIBE_NAMESPACE_OK:
    case FrameType::UNSUBSCRIBE_NAMESPACE:
      XLOG(ERR) << "Old frame type=" << folly::to_underlying(curFrameType_);
      return folly::makeUnexpected(ErrorCode::PROTOCOL_VIOLATION);
    // case FrameType::PUBLISH_NAMESPACE_OK:
    case FrameType::REQUEST_OK: {
      auto res = moqFrameParser_.parseRequestOk(
          cursor, curFrameLength_, curFrameType_);
      auto* msg = res.get_pointer();
      if (!msg) {
        return folly::makeUnexpected(res.error());
      }
      // Draft 18+: requestID is implicit. Terminal uses stream id;
      // post-terminal pops the FIFO. On older drafts the wire carries it —
      // never overwrite what was parsed.
      if (useBidiRequestStreams(moqFrameParser_.getVersion())) {
        if (auto rid = takeNextResponseRequestID()) {
          msg->requestID = *rid;
        }
      }
      notifyReceived(&MoQFrameObserver::onRequestOk, *msg);
      if (callback_) {
        callback_->onRequestOk(std::move(*msg), curFrameType_);
      }
      break;
    }
    case FrameType::PUBLISH_NAMESPACE_DONE: {
      auto res =
          moqFrameParser_.parsePublishNamespaceDone(cursor, curFrameLength_);
      auto* msg = res.get_pointer();
      if (!msg) {
        return folly::makeUnexpected(res.error());
      }
      notifyReceived(&MoQFrameObserver::onPublishNamespaceDone, *msg);
      if (callback_) {
        callback_->onPublishNamespaceDone(std::move(*msg));
      }
      break;
    }
    case FrameType::PUBLISH_NAMESPACE_CANCEL: {
      auto res =
          moqFrameParser_.parsePublishNamespaceCancel(cursor, curFrameLength_);
      auto* msg = res.get_pointer();
      if (!msg) {
        return folly::makeUnexpected(res.error());
      }
      notifyReceived(&MoQFrameObserver::onPublishNamespaceCancel, *msg);
      if (callback_) {
        callback_->onPublishNamespaceCancel(std::move(*msg));
      }
      break;
    }
    case FrameType::SUBSCRIBE_TRACKS: {
      auto res = moqFrameParser_.parseSubscribeTracks(cursor, curFrameLength_);
      auto* msg = res.get_pointer();
      if (!msg) {
        return folly::makeUnexpected(res.error());
      }
      setStreamRequestID(msg->requestID);
      notifyReceived(&MoQFrameObserver::onSubscribeTracks, *msg);
      if (callback_) {
        callback_->onSubscribeTracks(std::move(*msg));
      }
      break;
    }
    case FrameType::SUBSCRIBE_NAMESPACE:
    case FrameType::LEGACY_SUBSCRIBE_NAMESPACE: {
      // Both wire types decode into the same SubscribeNamespace struct; the
      // version-correctness check happens in checkFrameAllowed.
      auto res =
          moqFrameParser_.parseSubscribeNamespace(cursor, curFrameLength_);
      auto* msg = res.get_pointer();
      if (!msg) {
        return folly::makeUnexpected(res.error());
      }
      setStreamRequestID(msg->requestID);
      notifyReceived(&MoQFrameObserver::onSubscribeNamespace, *msg);
      if (callback_) {
        callback_->onSubscribeNamespace(std::move(*msg));
      }
      break;
    }
    case FrameType::TRACK_STATUS: {
      auto res = moqFrameParser_.parseTrackStatus(cursor, curFrameLength_);
      auto* msg = res.get_pointer();
      if (!msg) {
        return folly::makeUnexpected(res.error());
      }
      setStreamRequestID(msg->requestID);
      notifyReceived(&MoQFrameObserver::onTrackStatus, *msg);
      if (callback_) {
        callback_->onTrackStatus(std::move(*msg));
      }
      break;
    }
    case FrameType::NAMESPACE_DONE: {
      auto res = moqFrameParser_.parseNamespaceDone(cursor, curFrameLength_);
      auto* msg = res.get_pointer();
      if (!msg) {
        return folly::makeUnexpected(res.error());
      }
      notifyReceived(&MoQFrameObserver::onNamespaceDone, *msg);
      if (callback_) {
        callback_->onNamespaceDone(std::move(*msg));
      }
      break;
    }
    case FrameType::TRACK_STATUS_ERROR: {
      if (getDraftMajorVersion(moqFrameParser_.getVersion()) >= 18) {
        // In draft 18+, wire type 0xF is PUBLISH_BLOCKED
        auto res = moqFrameParser_.parsePublishBlocked(cursor, curFrameLength_);
        auto* msg = res.get_pointer();
        if (!msg) {
          return folly::makeUnexpected(res.error());
        }
        notifyReceived(&MoQFrameObserver::onPublishBlocked, *msg);
        if (callback_) {
          callback_->onPublishBlocked(std::move(*msg));
        }
        break;
      }
      auto res = moqFrameParser_.parseTrackStatusError(cursor, curFrameLength_);
      auto* msg = res.get_pointer();
      if (!msg) {
        return folly::makeUnexpected(res.error());
      }
      notifyReceived(&MoQFrameObserver::onRequestError, *msg);
      if (callback_) {
        callback_->onTrackStatusError(std::move(*msg));
      }
      break;
    }
    case FrameType::GOAWAY: {
      auto streamReqID = getStreamRequestID();
      // Per-request migration (request-stream GOAWAY) is draft-18+ only and is
      // identified by the stream carrying a RequestID; otherwise this is the
      // session-level (control-stream) GOAWAY.
      const bool onRequestStream = streamReqID.has_value() &&
          getDraftMajorVersion(moqFrameParser_.getVersion()) >= 18;
      auto res = moqFrameParser_.parseGoaway(
          cursor, curFrameLength_, /*onRequestStream=*/onRequestStream);
      auto* msg = res.get_pointer();
      if (!msg) {
        return folly::makeUnexpected(res.error());
      }
      notifyReceived(&MoQFrameObserver::onGoaway, *msg);
      if (callback_) {
        if (onRequestStream) {
          callback_->onRequestStreamGoaway(*streamReqID, std::move(*msg));
        } else {
          callback_->onGoaway(std::move(*msg));
        }
      }
      break;
    }
  }
  return folly::unit;
}

} // namespace moxygen
