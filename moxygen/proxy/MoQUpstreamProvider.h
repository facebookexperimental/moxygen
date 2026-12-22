/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <folly/Expected.h>
#include <folly/coro/Task.h>
#include <memory>
#include <string>

#include "moxygen/MoQTypes.h"

namespace moxygen {

class MoQSession;

struct MoQUpstreamProviderError {
  std::string message;
};

using MoQUpstreamSessionResult =
    folly::Expected<std::shared_ptr<MoQSession>, MoQUpstreamProviderError>;

class MoQUpstreamProvider {
 public:
  virtual ~MoQUpstreamProvider();

  // Don't keep returning a session that hasReceivedGoaway(), isDraining() or
  // isClosed() while another can be connected. With no other provider, a
  // graceful switch, which passes over the session it is leaving, cannot hand
  // over, and on draft 18 and later, where a session that received a GOAWAY
  // refuses new requests, every new track fails with GOING_AWAY until that
  // session closes. Connect a fresh session instead; the switch adopts it.
  //
  // A proxy watches a returned session's GOAWAYs through the session's
  // subscribe handler, so leave that unset. Proxies that can get the same
  // session must share one MoQUpstreamGoaways. Complete promptly once the
  // task is cancelled: a proxy track waits for it before it gives up on an
  // upstream, so its viewers wait too.
  virtual folly::coro::movable_task<MoQUpstreamSessionResult> getSession(
      const FullTrackName& fullTrackName,
      const TrackRequestParameters& params,
      bool hasFallbackProvider /* used for logging/stats */) = 0;
};

} // namespace moxygen
