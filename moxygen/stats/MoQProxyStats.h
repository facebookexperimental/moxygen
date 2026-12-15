/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <cstdint>

namespace moxygen {

// Called on the proxy's executor. An implementation shared by proxies on
// different executors must support concurrent callbacks.
class MoQProxyStatsCallback {
 public:
  virtual ~MoQProxyStatsCallback() = default;

  // From sending an upstream SUBSCRIBE to the start of its first data object.
  virtual void recordUpstreamTimeToFirstSubscribeObject(
      uint64_t durationMs) = 0;
  // From sending an upstream FETCH to the start of its first data object.
  virtual void recordUpstreamTimeToFirstFetchObject(uint64_t durationMs) = 0;

  // Once for each track that acts on an upstream GOAWAY.
  virtual void onUpstreamGoaway() = 0;
  // Once per received GOAWAY on a session the proxy watches, before its tracks.
  virtual void onUpstreamSessionGoaway() = 0;
  // Once per received upstream request-stream GOAWAY, including late ones.
  virtual void onUpstreamRequestStreamGoaway() = 0;
  virtual void onUpstreamLost() = 0;

  virtual void onLostSwitchStarted() = 0;
  virtual void onLostSwitchCompleted(uint64_t durationMs) = 0;
  virtual void onLostSwitchFailed() = 0;
  virtual void onLostSwitchStopped() = 0;
  virtual void onGracefulSwitchStarted() = 0;
  virtual void onGracefulSwitchCompleted(uint64_t durationMs) = 0;
  virtual void onGracefulSwitchFailed() = 0;
  virtual void onGracefulSwitchStopped() = 0;

  virtual void onHandoffBehind() = 0;
  virtual void onHandoffEqual() = 0;
  virtual void onHandoffAhead() = 0;
  virtual void onLostCutoff(uint64_t unfinishedGroups) = 0;
  virtual void onTailCutoff(uint64_t unfinishedGroups) = 0;
  virtual void onStreamRefused() = 0;
  virtual void onDatagramRefused() = 0;
  virtual void onLateReplacementGap(uint64_t groups) = 0;
  virtual void onLostGap(uint64_t groups) = 0;
  virtual void onMidSubgroupGap() = 0;
  virtual void recordLostResumeTime(uint64_t durationMs) = 0;

  // How each viewer's joining FETCH was served, as in MoQProxyJoinStats. They
  // ignore the event unless overridden.
  // Replayed from the track's cache at once, or after waiting for objects
  // still arriving.
  virtual void onJoinImmediateHit() {}
  virtual void onJoinHitAfterWait() {}
  // Sent upstream as a joining FETCH while the track's upstream subscription
  // was still opening.
  virtual void onJoinPassthrough() {}
  // Sent upstream as a FETCH of the history the cache could not replay: none
  // of it was local, the wait for it ran out, or the replay plan could not be
  // charged.
  virtual void onJoinFallbackMiss() {}
  virtual void onJoinFallbackWaitExpired() {}
  virtual void onJoinFallbackPlanRejected() {}
  virtual void onJoinReplayStallReset() {}
  virtual void recordJoinCompletionWait(uint64_t /* durationMs */) {}
};

} // namespace moxygen
