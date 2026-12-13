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
  EXPECT_FALSE(firstObjectSignalMissing(
      18, false, unmarked, /*group=*/0, /*seededGroup=*/std::nullopt));
  EXPECT_FALSE(firstObjectSignalMissing(
      22, false, unmarked, /*group=*/0, /*seededGroup=*/std::nullopt));
}

// By default the client requires the signal wherever its negotiated draft
// carries it, from 18 on, and never before.
TEST(FirstObjectSignal, ExpectedFromDraft18) {
  const auto unmarked = withFirstObjectSignal(false);
  const auto marked = withFirstObjectSignal(true);
  EXPECT_TRUE(firstObjectSignalMissing(
      18, true, unmarked, /*group=*/0, /*seededGroup=*/std::nullopt));
  EXPECT_TRUE(firstObjectSignalMissing(
      22, true, unmarked, /*group=*/0, /*seededGroup=*/std::nullopt));
  EXPECT_FALSE(firstObjectSignalMissing(
      18, true, marked, /*group=*/0, /*seededGroup=*/std::nullopt));
  EXPECT_FALSE(firstObjectSignalMissing(
      16, true, unmarked, /*group=*/0, /*seededGroup=*/std::nullopt));
}

// A join can start partway through the group where its subscription took
// its first object, and a relay then opens each of that group's subgroups at
// the first object it forwards, so none of them is missing its signal.
TEST(FirstObjectSignal, SeededGroupMayOpenPartway) {
  const auto unmarked = withFirstObjectSignal(false);
  EXPECT_FALSE(firstObjectSignalMissing(18, true, unmarked, 5, 5));
  EXPECT_FALSE(firstObjectSignalMissing(22, true, unmarked, 5, 5));
}

// Every group after the seeded one is checked, and so is every group of a
// run that has no seeded group.
TEST(FirstObjectSignal, CheckedOutsideTheSeededGroup) {
  const auto unmarked = withFirstObjectSignal(false);
  const auto marked = withFirstObjectSignal(true);
  EXPECT_TRUE(firstObjectSignalMissing(18, true, unmarked, 6, 5));
  EXPECT_TRUE(firstObjectSignalMissing(18, true, unmarked, 5, std::nullopt));
  EXPECT_FALSE(firstObjectSignalMissing(18, false, unmarked, 6, 5));
  EXPECT_FALSE(firstObjectSignalMissing(18, true, marked, 6, 5));
}

} // namespace
