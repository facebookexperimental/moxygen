/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <moxygen/MoQCheck.h>
#include <moxygen/MoQTokenCache.h>

#include <folly/logging/xlog.h>

#include <algorithm>

namespace moxygen {
folly::Expected<MoQTokenCache::Alias, MoQTokenCache::ErrorCode>
MoQTokenCache::registerToken(uint64_t tokenType, TokenValue tokenValue) {
  // Generate a new alias
  Alias alias = nextAlias_;

  // Call the second registerToken function
  auto res = registerToken(alias, tokenType, std::move(tokenValue));
  if (res.hasError()) {
    return folly::makeUnexpected(res.error());
  }

  // Increment the next alias
  nextAlias_++;
  return alias;
}

// for decoder -- alias is set by caller
folly::Expected<folly::Unit, MoQTokenCache::ErrorCode>
MoQTokenCache::registerToken(
    Alias alias,
    uint64_t tokenType,
    TokenValue tokenValue) {
  if (findAlias(alias) != tokens_.end()) {
    return folly::makeUnexpected(ErrorCode::DUPLICATE_ALIAS);
  }
  // Check if the cache size limit is exceeded
  auto tokenSize = cachedSize(tokenValue);
  if (totalSize_ + tokenSize > maxSize_) {
    return folly::makeUnexpected(ErrorCode::LIMIT_EXCEEDED);
  }
  totalSize_ += tokenSize;

  XLOG(DBG4) << "Inserting alias: " << alias;
  tokens_.push_back(CachedToken{alias, tokenType, std::move(tokenValue)});
  return folly::unit;
}

folly::Expected<MoQTokenCache::Alias, MoQTokenCache::ErrorCode>
MoQTokenCache::getAliasForToken(
    uint64_t tokenType,
    const TokenValue& tokenValue) {
  for (const auto& cachedToken : tokens_) {
    if (cachedToken.tokenType == tokenType &&
        cachedToken.tokenValue == tokenValue) {
      return cachedToken.alias;
    }
  }
  return folly::makeUnexpected(ErrorCode::UNKNOWN_TOKEN);
}

folly::Expected<folly::Unit, MoQTokenCache::ErrorCode>
MoQTokenCache::deleteToken(Alias alias) {
  auto it = findAlias(alias);
  if (it == tokens_.end()) {
    return folly::makeUnexpected(ErrorCode::UNKNOWN_ALIAS);
  }
  eraseToken(it);
  return folly::Unit();
}

folly::Expected<MoQTokenCache::TokenTypeAndValue, MoQTokenCache::ErrorCode>
MoQTokenCache::getTokenForAlias(Alias alias) {
  auto it = findAlias(alias);
  if (it == tokens_.end()) {
    return folly::makeUnexpected(ErrorCode::UNKNOWN_ALIAS);
  }

  // Move to the most recently used end
  auto cachedToken = std::move(*it);
  tokens_.erase(it);
  tokens_.push_back(std::move(cachedToken));
  const auto& mru = tokens_.back();
  return TokenTypeAndValue{mru.tokenType, mru.tokenValue};
}

MoQTokenCache::Tokens::iterator MoQTokenCache::findAlias(Alias alias) {
  return std::find_if(
      tokens_.begin(), tokens_.end(), [alias](const CachedToken& token) {
        return token.alias == alias;
      });
}

MoQTokenCache::Alias MoQTokenCache::eraseToken(Tokens::iterator it) {
  auto alias = it->alias;
  auto size = cachedSize(it->tokenValue);
  MOQ_CHECK(totalSize_ >= size);
  XLOG(DBG4) << "Removing alias: " << alias;
  totalSize_ -= size;
  tokens_.erase(it);
  return alias;
}

MoQTokenCache::Alias MoQTokenCache::evictLRU() {
  MOQ_CHECK(!tokens_.empty());
  return eraseToken(tokens_.begin());
}

MoQTokenCache::Alias MoQTokenCache::evictMRU() {
  MOQ_CHECK(!tokens_.empty());
  return eraseToken(std::prev(tokens_.end()));
}

} // namespace moxygen
