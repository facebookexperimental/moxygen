/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <folly/Expected.h>
#include <cstdint>
#include <string>
#include <vector>

namespace moxygen {
class MoQTokenCache {
 public:
  explicit MoQTokenCache(uint64_t maxSize = 0) : maxSize_(maxSize) {}

  enum class ErrorCode {
    DUPLICATE_ALIAS = 0,
    LIMIT_EXCEEDED = 1,
    UNKNOWN_TOKEN = 2,
    UNKNOWN_ALIAS = 3,
  };

  // Evicts most recently inserted/used rather than LRU order to handle
  // optimisitic inserts during CLIENT_SETUP that are resolved after
  // SERVER_SETUP.
  folly::Expected<folly::Unit, ErrorCode> setMaxSize(
      uint64_t maxSize,
      bool evict = false) {
    if (maxSize < totalSize_) {
      if (evict) {
        while (totalSize_ > maxSize) {
          evictMRU();
        }
      } else {
        return folly::makeUnexpected(ErrorCode::LIMIT_EXCEEDED);
      }
    }
    maxSize_ = maxSize;
    return folly::unit;
  }

  using Alias = uint64_t;
  using TokenValue = std::string;
  // For encoder -- alias is set automatically
  folly::Expected<Alias, ErrorCode> registerToken(
      uint64_t tokenType,
      TokenValue tokenValue);

  // for decoder -- alias is set by caller
  folly::Expected<folly::Unit, ErrorCode>
  registerToken(Alias alias, uint64_t tokenType, TokenValue tokenValue);

  folly::Expected<Alias, ErrorCode> getAliasForToken(
      uint64_t tokenType,
      const TokenValue& tokenValue);

  folly::Expected<folly::Unit, ErrorCode> deleteToken(Alias alias);
  struct TokenTypeAndValue {
    uint64_t tokenType;
    TokenValue tokenValue;
  };
  folly::Expected<TokenTypeAndValue, ErrorCode> getTokenForAlias(Alias alias);
  Alias evictLRU();
  Alias evictMRU();

  uint64_t getTotalSize() const {
    return totalSize_;
  }

  bool canRegister(uint64_t tokenType, const TokenValue& tokenValue) const {
    // Check if adding this token would exceed the max size
    return (totalSize_ + cachedSize(tokenValue)) <= maxSize_;
  }

  size_t maxTokenSize() const {
    return maxSize_ < kTokenOverhead ? 0 : maxSize_ - kTokenOverhead;
  }

  static size_t cachedSize(const TokenValue& token) {
    return token.size() + kTokenOverhead;
  }

  constexpr static uint64_t kTokenOverhead = 16;

 private:
  struct CachedToken {
    Alias alias;
    uint64_t tokenType;
    TokenValue tokenValue;
  };
  using Tokens = std::vector<CachedToken>;

  Tokens::iterator findAlias(Alias alias);
  Alias eraseToken(Tokens::iterator it);

  // Least recently used first. Lookups are linear scans; every entry costs at
  // least kTokenOverhead, and the session caps the caches at 4 KB (<= 256
  // entries).
  Tokens tokens_;
  uint64_t maxSize_;
  uint64_t nextAlias_ = 0;
  uint64_t totalSize_ = 0;
};
} // namespace moxygen
