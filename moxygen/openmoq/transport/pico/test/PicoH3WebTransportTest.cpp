/*
 * Copyright (c) OpenMOQ contributors.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "moxygen/openmoq/transport/pico/PicoH3WebTransport.h"

#include <folly/portability/GTest.h>
#include <h3zero_common.h>
#include <picoquic.h>
#include <picoquic_utils.h>

using namespace testing;

namespace moxygen::test {

namespace {

int forwardToTransport(
    picoquic_cnx_t* cnx,
    uint8_t* bytes,
    size_t length,
    picohttp_call_back_event_t event,
    h3zero_stream_ctx_t* streamCtx,
    void* ctx) {
  return static_cast<PicoH3WebTransport*>(ctx)->handleWtEvent(
      cnx, bytes, length, static_cast<int>(event), streamCtx);
}

} // namespace

class PicoH3WebTransportTest : public Test {
 protected:
  void SetUp() override {
    quic_ = picoquic_create(
        /*max_nb_connections=*/4,
        /*cert_file_name=*/nullptr,
        /*key_file_name=*/nullptr,
        /*cert_root_file_name=*/nullptr,
        /*default_alpn=*/"h3",
        /*default_callback_fn=*/nullptr,
        /*default_callback_ctx=*/nullptr,
        /*cnx_id_callback=*/nullptr,
        /*cnx_id_callback_data=*/nullptr,
        /*reset_seed=*/nullptr,
        picoquic_current_time(),
        /*p_simulated_time=*/nullptr,
        /*ticket_file_name=*/nullptr,
        /*ticket_encryption_key=*/nullptr,
        /*ticket_encryption_key_length=*/0);
    ASSERT_NE(quic_, nullptr);

    folly::SocketAddress peer("127.0.0.1", 4433);
    sockaddr_storage storage;
    peer.getAddress(&storage);
    cnx_ = picoquic_create_cnx(
        quic_,
        picoquic_null_connection_id,
        picoquic_null_connection_id,
        reinterpret_cast<const sockaddr*>(&storage),
        picoquic_current_time(),
        /*preferred_version=*/0,
        /*sni=*/"test",
        /*alpn=*/"h3",
        /*client_mode=*/1);
    ASSERT_NE(cnx_, nullptr);

    h3Ctx_ = h3zero_callback_create_context(nullptr);
    ASSERT_NE(h3Ctx_, nullptr);
    controlStream_ = h3zero_find_or_create_stream(
        cnx_, kControlStreamId, h3Ctx_, /*should_create=*/1, /*is_h3=*/1);
    ASSERT_NE(controlStream_, nullptr);

    wt_ = std::make_shared<PicoH3WebTransport>(
        cnx_,
        h3Ctx_,
        controlStream_,
        folly::SocketAddress("127.0.0.1", 4433),
        peer);
    controlStream_->path_callback = forwardToTransport;
    controlStream_->path_callback_ctx = wt_.get();
    ASSERT_EQ(
        h3zero_declare_stream_prefix(
            h3Ctx_, kControlStreamId, forwardToTransport, wt_.get()),
        0);
  }

  void TearDown() override {
    if (h3Ctx_) {
      h3zero_callback_delete_context(cnx_, h3Ctx_);
    }
    wt_.reset();
    if (quic_) {
      picoquic_free(quic_);
    }
  }

  static constexpr uint64_t kControlStreamId = 0;

  picoquic_quic_t* quic_{nullptr};
  picoquic_cnx_t* cnx_{nullptr};
  h3zero_callback_ctx_t* h3Ctx_{nullptr};
  h3zero_stream_ctx_t* controlStream_{nullptr};
  std::shared_ptr<PicoH3WebTransport> wt_;
};

// A new stream on the session gets the prefix's context, which the server
// deletes once the session's last stream is freed.
TEST_F(PicoH3WebTransportTest, FreeingControlStreamRemovesStreamPrefix) {
  h3zero_delete_stream(cnx_, h3Ctx_, controlStream_);
  EXPECT_EQ(h3zero_find_stream_prefix(h3Ctx_, kControlStreamId), nullptr);
}

} // namespace moxygen::test
