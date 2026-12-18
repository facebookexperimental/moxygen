/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <folly/CppAttributes.h>
#include <folly/logging/xlog.h>
#include <iosfwd>

namespace moxygen::detail {
// Stream of a FATAL LogStreamProcessor in the category XLOG derives from
// `file`, already holding `check`. LogStreamVoidify<true> logs it and aborts,
// so the processor is never freed.
[[FOLLY_ATTR_GNU_COLD]] std::ostream& checkFailureStream(
    const char* file,
    unsigned int line,
    const char* function,
    const char* check) noexcept;
} // namespace moxygen::detail

// XCHECK(cond) with the same FATAL message, file:line and function. A passing
// check only tests `cond`; the failure path builds its LogStreamProcessor out
// of line instead of at every call site. The category is the one XLOG derives
// from the file name: unlike XCHECK, MOQ_CHECK ignores XLOG_SET_CATEGORY_NAME.
// Add context by streaming: MOQ_CHECK(cond) << "msg". Streamed values must not
// throw: an exception leaves the failed check without logging or aborting.
#define MOQ_CHECK(cond)                          \
  (cond) ? (void)0                               \
         : ::folly::LogStreamVoidify<true>{} &   \
          ::moxygen::detail::checkFailureStream( \
               XLOG_FILENAME, __LINE__, __func__, "Check failed: " #cond " ")
