/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <folly/logging/xlog.h>

// XCHECK(cond) with identical FATAL output. XCHECK passes "Check failed: ..."
// to LogStreamProcessor as a char array, instantiating a constructor per
// message length; streaming it keeps every check on the one non-template
// constructor. Add context by streaming: MOQ_CHECK(cond) << "msg";
#define MOQ_CHECK(cond) \
  XLOG_IF(FATAL, FOLLY_UNLIKELY(!(cond))) << "Check failed: " #cond " "
