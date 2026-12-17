/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <cstddef>
#include <cstdint>

namespace moxygen::lane_manager {

// Properties and object extensions that tell a client which lane a virtual
// track is playing, sent when LaneManagerAbrOptions::describeLanes is set.
// These are experimental vendor types outside the MOQT registry. Both are
// odd, so each value is a length-prefixed byte string.

// UTF-8 lane track name. As a SUBSCRIBE_OK track property: the lane the track
// starts on. As an object extension: the lane the object comes from, on the
// first object of every subgroup.
constexpr uint64_t kLaneNameExtensionType = 0xFACE0101;

// SUBSCRIBE_OK track property: a UTF-8 JSON array with one object per lane,
// lowest first, using the catalog's track fields "name", "codec", "bitrate"
// (peak), "avgBitrate", "width", "height" and "samplerate"; unknown fields are
// left out.
constexpr uint64_t kSwitchingSetExtensionType = 0xFACE0103;

// Values longer than this are not sent, since MOQT parsers reject longer
// byte-valued extensions.
constexpr size_t kMaxLanePropertyBytes = 1024;

} // namespace moxygen::lane_manager
