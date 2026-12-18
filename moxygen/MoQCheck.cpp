/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <moxygen/MoQCheck.h>

#include <folly/logging/LogStreamProcessor.h>
#include <folly/logging/LoggerDB.h>

namespace moxygen::detail {

std::ostream& checkFailureStream(
    const char* file,
    unsigned int line,
    const char* function,
    const char* check) noexcept {
  auto* processor = new folly::LogStreamProcessor(
      folly::LoggerDB::get().getCategory(
          folly::getXlogCategoryNameForFile(file)),
      folly::LogLevel::FATAL,
      file,
      line,
      function,
      folly::LogStreamProcessor::APPEND);
  return processor->stream() << check;
}

} // namespace moxygen::detail
