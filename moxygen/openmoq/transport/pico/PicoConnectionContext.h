/*
 * Copyright (c) OpenMOQ contributors.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <h3zero_common.h>
#include <moxygen/openmoq/transport/pico/PicoH3WebTransport.h>
#include <moxygen/openmoq/transport/pico/PicoQuicStatsCallback.h>
#include <moxygen/openmoq/transport/pico/PicoQuicWebTransport.h>
#include <pico_webtransport.h>
#include <picoquic.h>
#include <memory>

namespace moxygen {

class MoQSession;

// Per-connection callback context stored via picoquic_set_callback() once the
// connection is ready. The magic field lets callers distinguish this struct
// from their owner pointer during the pre-ready phase.
struct PicoConnectionContext {
  static constexpr uint32_t kMagic = 0xC0EC0001;
  uint32_t magic{kMagic};

  std::shared_ptr<PicoQuicWebTransport> webTransport;
  // Keepalive: holds the session alive until this ctx is deleted on close.
  std::shared_ptr<MoQSession> moqSession;

  // Optional stats callback. Set by MoQPicoServerBase::onNewConnectionImpl
  // when a PicoQuicStatsCallback is registered. Null if no stats are wired.
  // Lifetime: the callback object outlives this context (owned by the server).
  PicoQuicStatsCallback* statsCallback{nullptr};

  // Previous path quality snapshot for computing deltas. Zero-initialized;
  // updated by picoCallback on each picoquic_callback_path_quality_changed.
  picoquic_path_quality_t prevPathQuality{};

  ~PicoConnectionContext() {
    if (statsCallback) {
      statsCallback->onConnectionClosed();
    }
  }
};

// Handles the post-connection section of a picoquic callback. Routes close
// events through webTransport (which notifies the session and clears state),
// then frees ctx. All other events are forwarded to webTransport directly.
inline int dispatchConnectionEvent(
    PicoConnectionContext* ctx,
    picoquic_cnx_t* cnx,
    uint64_t stream_id,
    uint8_t* bytes,
    size_t length,
    picoquic_call_back_event_t fin_or_event,
    void* v_stream_ctx) {
  if (!ctx->webTransport) {
    return -1;
  }
  int ret = ctx->webTransport->handlePicoEvent(
      cnx,
      stream_id,
      bytes,
      length,
      static_cast<int>(fin_or_event),
      v_stream_ctx);
  switch (fin_or_event) {
    case picoquic_callback_close:
    case picoquic_callback_application_close:
    case picoquic_callback_stateless_reset:
      ctx->magic = 0xDEADBEEF;
      delete ctx; // onConnectionClosed fires in ~PicoConnectionContext
      return 0;
    default:
      return ret;
  }
}

// Per-session callback context for H3 WebTransport, stored in
// streamCtx->path_callback_ctx once a WT session is established. Mirrors
// PicoConnectionContext for the QUIC path: magic distinguishes this struct
// from any other pointer during teardown.
struct PicoH3SessionContext {
  static constexpr uint32_t kMagic = 0xC0EC0002;
  uint32_t magic{kMagic};
  std::shared_ptr<PicoH3WebTransport> webTransport;
  std::shared_ptr<MoQSession> moqSession; // keepalive

  // Owned by the server, which outlives this context.
  PicoQuicStatsCallback* statsCallback{nullptr};

  ~PicoH3SessionContext() {
    if (statsCallback) {
      statsCallback->onConnectionClosed();
    }
  }
};

// h3zero binds a peer stream to its session once it parses the stream header,
// before any callback, so PicoH3WebTransport does not track every bound stream.
inline void unbindSessionStreams(
    h3zero_callback_ctx_t* h3Ctx,
    PicoH3SessionContext* sessionCtx) {
  for (auto* node = picosplay_first(&h3Ctx->h3_stream_tree); node;
       node = picosplay_next(node)) {
    auto* stream =
        static_cast<h3zero_stream_ctx_t*>(picohttp_stream_node_value(node));
    if (stream->path_callback_ctx == sessionCtx) {
      stream->path_callback = nullptr;
      stream->path_callback_ctx = nullptr;
    }
  }
}

// Dispatches an H3 WebTransport event to the appropriate PicoH3WebTransport.
// streamCtx->path_callback_ctx must hold a valid PicoH3SessionContext.
// When handleWtEvent returns kDeleteCtx (last stream freed after deregister),
// deletes the session context and returns 0 to h3zero.
inline int dispatchH3Event(
    picoquic_cnx_t* cnx,
    uint8_t* bytes,
    size_t length,
    int event,
    h3zero_stream_ctx_t* streamCtx) {
  if (!streamCtx) {
    return 0;
  }
  auto* sessionCtx =
      static_cast<PicoH3SessionContext*>(streamCtx->path_callback_ctx);
  if (!sessionCtx || sessionCtx->magic != PicoH3SessionContext::kMagic) {
    return 0;
  }
  int ret = sessionCtx->webTransport->handleWtEvent(
      cnx, bytes, length, event, streamCtx);
  if (ret == PicoH3WebTransport::kDeleteCtx) {
    unbindSessionStreams(sessionCtx->webTransport->h3Ctx(), sessionCtx);
    sessionCtx->magic = 0xDEADBEEF;
    delete sessionCtx;
    // h3zero has already taken the stream being freed out of its table.
    streamCtx->path_callback = nullptr;
    streamCtx->path_callback_ctx = nullptr;
    return 0;
  }
  return ret;
}

} // namespace moxygen
