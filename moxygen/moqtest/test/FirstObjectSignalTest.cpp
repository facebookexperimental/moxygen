/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <folly/portability/GTest.h>
#include "moxygen/moqtest/Utils.h"

namespace {

using moxygen::BeginSubgroupOptions;
using moxygen::firstObjectSignalMissing;

BeginSubgroupOptions withFirstObjectSignal(bool beginsWithFirstObject) {
  BeginSubgroupOptions options;
  options.beginsWithFirstObject = beginsWithFirstObject;
  return options;
}

// A run whose publisher speaks a draft older than 18 sets the expectation
// off: no relay can mark such a publisher's streams, so an unmarked subgroup
// is not missing its signal, whatever the client's own negotiated draft.
TEST(FirstObjectSignal, NotExpectedNeverMissing) {
  const auto unmarked = withFirstObjectSignal(false);
  EXPECT_FALSE(firstObjectSignalMissing(18, false, unmarked));
  EXPECT_FALSE(firstObjectSignalMissing(22, false, unmarked));
}

// By default the client requires the signal wherever its negotiated draft
// carries it, from 18 on, and never before.
TEST(FirstObjectSignal, ExpectedFromDraft18) {
  const auto unmarked = withFirstObjectSignal(false);
  const auto marked = withFirstObjectSignal(true);
  EXPECT_TRUE(firstObjectSignalMissing(18, true, unmarked));
  EXPECT_TRUE(firstObjectSignalMissing(22, true, unmarked));
  EXPECT_FALSE(firstObjectSignalMissing(18, true, marked));
  EXPECT_FALSE(firstObjectSignalMissing(16, true, unmarked));
}

} // namespace
