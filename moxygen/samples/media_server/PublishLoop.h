/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <moxygen/relay/MoQSubscriptionForwarder.h>
#include <moxygen/samples/media_server/MoQMediaSource.h>

#include <folly/CancellationToken.h>
#include <folly/Executor.h>
#include <folly/coro/Task.h>

#include <chrono>
#include <memory>

namespace moxygen::media_server {

// When the publish loop releases `object` from a subgroup it opened at
// `subgroupOpenedAt`; see MediaObject::publishAt.
std::chrono::steady_clock::time_point objectReleaseTime(
    std::chrono::steady_clock::time_point subgroupOpenedAt,
    const MediaObject& object);

// Drains source->objects() into the forwarder, translating grouping per
// spec().mode (SubgroupPerGroup: source-assigned subgroup streams within each
// group; StreamPerObject: one stream per object) and handling BLOCKED
// backpressure.
// Runs on the publisher event base; one instance per track serving stack.
//
// Terminal behavior:
//  - source generator completes (a finite/ended track) ->
//  publishDone(TRACK_ENDED).
//  - the ambient cancellation token is cancelled (the stack was torn down
//    because its last subscriber left) -> unwind WITHOUT publishDone; the
//    forwarder is being dropped anyway.
folly::coro::movable_task<void> runPublishLoop(
    std::shared_ptr<SegmentSource> source,
    std::shared_ptr<MoQSubscriptionForwarder> forwarder,
    folly::Executor* executor,
    folly::CancellationToken cancellationToken,
    bool waitForSubscriber = false);

} // namespace moxygen::media_server
