/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <fizz/server/FizzServerContext.h>
#include <folly/Expected.h>
#include <folly/Optional.h>
#include <folly/ScopeGuard.h>
#include <folly/io/Cursor.h>
#include <folly/io/IOBufQueue.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/AsyncTransport.h>
#include <folly/io/async/EventBase.h>
#include <folly/io/async/ScopedEventBaseThread.h>
#include <folly/net/NetOps.h>
#include <folly/portability/GTest.h>
#include <folly/synchronization/Baton.h>
#include <proxygen/httpserver/samples/hq/FizzContext.h>
#include <proxygen/lib/transport/qmux/QmuxFramer.h>
#include <quic/QuicConstants.h>
#include <quic/folly_utils/Utils.h>
#include <quic/state/TransportSettings.h>
#include <moxygen/MoQQmuxServer.h>
#include <moxygen/MoQVersions.h>
#include <moxygen/QmuxUtils.h>

#include <array>
#include <cerrno>
#include <cstdint>
#include <memory>
#include <string>
#include <system_error>
#include <thread>
#include <utility>

using namespace std::chrono_literals;

namespace moxygen::test {
namespace {

// MoQServerBase::onNewSession is pure-virtual. No Fizz handshake or QMux
// parameter exchange completes in these tests, so the override never runs — it
// just satisfies the abstract-class requirement.
class NopMoQQmuxServer : public MoQQmuxServer {
 public:
  using MoQQmuxServer::MoQQmuxServer;
  void onNewSession(std::shared_ptr<MoQSession> /*session*/) override {}
};

std::shared_ptr<const fizz::server::FizzServerContext> makeTestFizzContext() {
  return quic::samples::createFizzServerContextWithInsecureDefault(
      getDefaultMoqtProtocols(
          /*includeExperimental=*/true, /*useStandard=*/false),
      fizz::server::ClientAuthMode::None,
      /*certificateFilePath=*/"",
      /*keyFilePath=*/"");
}

class ConnectCallback : public folly::AsyncSocket::ConnectCallback {
 public:
  void connectSuccess() noexcept override {
    success = true;
    baton.post();
  }
  void connectErr(const folly::AsyncSocketException& ex) noexcept override {
    error = ex.what();
    baton.post();
  }
  folly::Baton<> baton;
  bool success{false};
  std::string error;
};

// Posts `baton` on EOF or read error. Records if any data was received so the
// test can assert that an idle handshake didn't unexpectedly produce bytes.
class EofReadCallback : public folly::AsyncTransport::ReadCallback {
 public:
  void getReadBuffer(void** bufReturn, size_t* lenReturn) override {
    *bufReturn = buf;
    *lenReturn = sizeof(buf);
  }
  void readDataAvailable(size_t /*len*/) noexcept override {
    dataReceived = true;
    baton.post();
  }
  void readEOF() noexcept override {
    baton.post();
  }
  void readErr(const folly::AsyncSocketException& /*ex*/) noexcept override {
    baton.post();
  }
  folly::Baton<> baton;
  bool dataReceived{false};
  char buf[1024];
};

// Listens on a loopback TCP port without SO_REUSEPORT, so a reuseport listener
// cannot bind the same port.
class TakenTcpPort {
 public:
  TakenTcpPort() : fd_(folly::netops::socket(AF_INET, SOCK_STREAM, 0)) {
    sockaddr_storage storage{};
    const auto len = folly::SocketAddress("127.0.0.1", 0).getAddress(&storage);
    CHECK_EQ(
        folly::netops::bind(fd_, reinterpret_cast<sockaddr*>(&storage), len),
        0);
    CHECK_EQ(folly::netops::listen(fd_, 1), 0);
    addr_.setFromLocalAddress(fd_);
  }
  ~TakenTcpPort() {
    folly::netops::close(fd_);
  }
  const folly::SocketAddress& address() const {
    return addr_;
  }

 private:
  folly::NetworkSocket fd_;
  folly::SocketAddress addr_;
};

// Run `server.stop()` on a helper thread with a test-failure deadline. If
// stop() truly hangs we leak the thread rather than abort the test process.
void expectStopReturnsWithin(
    MoQQmuxServer& server,
    std::chrono::milliseconds deadline) {
  auto done = std::make_shared<folly::Baton<>>();
  std::thread stopThread([&server, done] {
    server.stop();
    done->post();
  });
  if (done->try_wait_for(deadline)) {
    stopThread.join();
  } else {
    ADD_FAILURE() << "server->stop() did not return within " << deadline.count()
                  << "ms";
    stopThread.detach();
  }
}

// Reads `fd` until it holds the first whole QMux record or `timeout` passes,
// and parses that record's first frame, which must be QX_TRANSPORT_PARAMETERS.
folly::Expected<proxygen::qmux::QxTransportParams, std::string> readFirstParams(
    folly::NetworkSocket fd,
    std::chrono::milliseconds timeout) {
  const auto deadline = std::chrono::steady_clock::now() + timeout;
  folly::IOBufQueue received{folly::IOBufQueue::cacheChainLength()};
  while (true) {
    if (!received.empty()) {
      folly::io::Cursor cursor(received.front());
      const uint64_t available = received.chainLength();
      auto recordSize = quic::follyutils::decodeQuicInteger(cursor, available);
      if (recordSize.has_value() &&
          available - recordSize->second >= recordSize->first) {
        uint64_t remaining = recordSize->first;
        auto frameType = quic::follyutils::decodeQuicInteger(cursor, remaining);
        if (!frameType.has_value()) {
          return folly::makeUnexpected(
              std::string("the first record holds no frame type"));
        }
        if (frameType->first !=
            proxygen::qmux::qval(
                proxygen::QmuxFrameType::QX_TRANSPORT_PARAMS)) {
          return folly::makeUnexpected(
              "the first frame has type " + std::to_string(frameType->first) +
              ", not QX_TRANSPORT_PARAMETERS");
        }
        remaining -= frameType->second;
        auto payloadLength =
            quic::follyutils::decodeQuicInteger(cursor, remaining);
        if (!payloadLength.has_value()) {
          return folly::makeUnexpected(
              std::string("the first frame holds no payload length"));
        }
        auto params =
            proxygen::qmux::parseTransportParams(cursor, payloadLength->first);
        if (params.hasError()) {
          return folly::makeUnexpected(
              std::string("the transport parameters do not parse"));
        }
        return std::move(params.value());
      }
    }
    const auto left = std::chrono::duration_cast<std::chrono::milliseconds>(
        deadline - std::chrono::steady_clock::now());
    if (left.count() <= 0) {
      return folly::makeUnexpected(
          "no whole QMux record within " + std::to_string(timeout.count()) +
          "ms; " + std::to_string(received.chainLength()) + " bytes read");
    }
    folly::netops::PollDescriptor ready{fd, POLLIN, 0};
    const int polled =
        folly::netops::poll(&ready, 1, static_cast<int>(left.count()));
    if (polled < 0 && errno != EINTR) {
      return folly::makeUnexpected(
          "poll failed with errno " + std::to_string(errno));
    }
    if (polled <= 0) {
      continue;
    }
    std::array<char, 4096> buf{};
    const auto got = folly::netops::recv(fd, buf.data(), buf.size(), 0);
    if (got == 0) {
      return folly::makeUnexpected(
          "the server's end closed after " +
          std::to_string(received.chainLength()) + " bytes");
    }
    if (got < 0) {
      if (errno == EINTR || errno == EAGAIN) {
        continue;
      }
      return folly::makeUnexpected(
          "recv failed with errno " + std::to_string(errno));
    }
    received.append(buf.data(), static_cast<size_t>(got));
  }
}

// Feeds a server with `config` one end of a connected socket pair through its
// externally-fed path, and returns the transport parameters it writes first.
// The server writes its parameters before it reads anything from the peer.
folly::Expected<proxygen::qmux::QxTransportParams, std::string> firstParamsSent(
    MoQQmuxServer::Config config) {
  folly::ScopedEventBaseThread workerThread("test-worker");
  auto* workerEvb = workerThread.getEventBase();
  auto server = std::make_unique<NopMoQQmuxServer>(
      "/test", makeTestFizzContext(), std::move(config));
  server->initExternallyFed({workerEvb});
  SCOPE_EXIT {
    expectStopReturnsWithin(*server, 5s);
  };

  std::array<folly::NetworkSocket, 2> fds;
  if (folly::netops::socketpair(AF_UNIX, SOCK_STREAM, 0, fds.data()) != 0) {
    return folly::makeUnexpected(
        "socketpair failed with errno " + std::to_string(errno));
  }
  const auto peer = fds[1];
  SCOPE_EXIT {
    folly::netops::close(peer);
  };

  bool dispatched = false;
  workerEvb->runInEventBaseThreadAndWait([&] {
    dispatched = server->dispatchExternallyFedSession(
        folly::AsyncSocket::newSocket(workerEvb, fds[0]), "moqt-16");
  });
  if (!dispatched) {
    return folly::makeUnexpected(
        std::string("dispatchExternallyFedSession refused the session"));
  }
  return readFirstParams(peer, 5s);
}

std::string describe(const folly::Optional<uint64_t>& value) {
  return value.has_value() ? std::to_string(*value) : "absent";
}

} // namespace

// A TCP peer that completes the SYN/SYN-ACK handshake but never sends any TLS
// bytes must not park the server's handleAccept indefinitely.
// config_.handshakeTimeout has to bound the wait.
TEST(MoQQmuxServerTest, IdleConnectionHandshakeTimesOut) {
  MoQQmuxServer::Config config;
  config.handshakeTimeout = 100ms;

  auto server = std::make_unique<NopMoQQmuxServer>(
      "/test", makeTestFizzContext(), std::move(config));
  server->start(folly::SocketAddress("127.0.0.1", 0));
  auto serverAddr = server->getAddress();

  folly::ScopedEventBaseThread clientThread("test-client");
  auto* clientEvb = clientThread.getEventBase();

  folly::AsyncSocket::UniquePtr clientSocket;
  ConnectCallback connectCb;
  clientEvb->runInEventBaseThreadAndWait([&] {
    clientSocket.reset(new folly::AsyncSocket(clientEvb));
    clientSocket->connect(&connectCb, serverAddr);
  });
  ASSERT_TRUE(connectCb.baton.try_wait_for(5s))
      << "TCP connect to test server hung";
  ASSERT_TRUE(connectCb.success) << "TCP connect failed: " << connectCb.error;

  EofReadCallback readCb;
  clientEvb->runInEventBaseThreadAndWait(
      [&] { clientSocket->setReadCB(&readCb); });

  // The server's Fizz handshake should time out after ~100ms and close the
  // connection. The 5s wait is a test-failure deadline, not a polling delay —
  // a regression to an unbounded wait would fail loudly here instead of
  // hanging.
  EXPECT_TRUE(readCb.baton.try_wait_for(5s))
      << "Server did not close idle TLS handshake within deadline";
  EXPECT_FALSE(readCb.dataReceived)
      << "Server unexpectedly sent bytes on an idle handshake";

  clientEvb->runInEventBaseThreadAndWait([&] {
    if (clientSocket) {
      clientSocket->setReadCB(nullptr);
      clientSocket.reset();
    }
  });

  // handleAccept already finished above; stop() should just clean up workers.
  expectStopReturnsWithin(*server, 5s);
}

// A stop() initiated while handleAccept is parked in the Fizz handshake must
// drain quickly via the cancellation bridge, not wait for handshakeTimeout.
TEST(MoQQmuxServerTest, StopDrainsParkedHandshake) {
  MoQQmuxServer::Config config;
  // Long handshakeTimeout so a 5s test deadline conclusively measures the
  // cancellation/drain path, not incidental timeout firing.
  config.handshakeTimeout = 60s;

  auto server = std::make_unique<NopMoQQmuxServer>(
      "/test", makeTestFizzContext(), std::move(config));
  server->start(folly::SocketAddress("127.0.0.1", 0));
  auto serverAddr = server->getAddress();

  folly::ScopedEventBaseThread clientThread("test-client");
  auto* clientEvb = clientThread.getEventBase();

  folly::AsyncSocket::UniquePtr clientSocket;
  ConnectCallback connectCb;
  clientEvb->runInEventBaseThreadAndWait([&] {
    clientSocket.reset(new folly::AsyncSocket(clientEvb));
    clientSocket->connect(&connectCb, serverAddr);
  });
  ASSERT_TRUE(connectCb.baton.try_wait_for(5s))
      << "TCP connect to test server hung";
  ASSERT_TRUE(connectCb.success) << "TCP connect failed: " << connectCb.error;

  // Do NOT send any TLS bytes. The server's first-loop EB round-trip in
  // stop() is a FIFO barrier: any queued connectionAccepted callback runs
  // before the socket close, so handleAccept is in flight when the second
  // loop drains. stop() must drive the cancellation bridge to wake the Fizz
  // wait; otherwise we'd block ~60s on the handshakeTimeout.
  expectStopReturnsWithin(*server, 5s);

  clientEvb->runInEventBaseThreadAndWait([&] {
    if (clientSocket) {
      clientSocket.reset();
    }
  });
}

// A bind failure must reach the caller as an exception, with the internally
// spawned workers torn down, rather than terminating on a worker thread.
TEST(MoQQmuxServerTest, StartThrowsWhenPortIsTaken) {
  TakenTcpPort taken;
  MoQQmuxServer::Config config;
  config.serverThreads = 2;
  auto server = std::make_shared<NopMoQQmuxServer>(
      "/test", makeTestFizzContext(), std::move(config));

  EXPECT_THROW(server->start(taken.address()), std::system_error);
  EXPECT_TRUE(server->getWorkerEvbs().empty());
}

// A MoQ track may send its objects in datagrams, so the server's default
// parameters declare max_datagram_frame_size and otherwise keep the
// transport's defaults.
TEST(MoQQmuxServerTest, DefaultParamsDeclareMaxDatagramFrameSize) {
  const auto sent = firstParamsSent(MoQQmuxServer::Config{});
  ASSERT_TRUE(sent.hasValue()) << sent.error();
  const auto defaults =
      qmuxParamsFromTransportSettings(quic::TransportSettings{});
  EXPECT_EQ(sent->maxIdleTimeout, defaults.maxIdleTimeout);
  EXPECT_EQ(sent->initialMaxData, defaults.initialMaxData);
  EXPECT_EQ(
      sent->initialMaxStreamDataBidiLocal,
      defaults.initialMaxStreamDataBidiLocal);
  EXPECT_EQ(
      sent->initialMaxStreamDataBidiRemote,
      defaults.initialMaxStreamDataBidiRemote);
  EXPECT_EQ(sent->initialMaxStreamDataUni, defaults.initialMaxStreamDataUni);
  EXPECT_EQ(sent->initialMaxStreamsBidi, defaults.initialMaxStreamsBidi);
  EXPECT_EQ(sent->initialMaxStreamsUni, defaults.initialMaxStreamsUni);
  EXPECT_EQ(sent->maxRecordSize, defaults.maxRecordSize);
  EXPECT_EQ(
      sent->maxDatagramFrameSize,
      folly::Optional<uint64_t>(quic::kMaxDatagramFrameSize))
      << "max_datagram_frame_size sent: "
      << describe(sent->maxDatagramFrameSize);
}

// A caller's own parameters are sent as given: the server adds no
// max_datagram_frame_size to parameters that leave it out, and sends the
// caller's value when they set it.
TEST(MoQQmuxServerTest, CallerParamsAreSentAsGiven) {
  MoQQmuxServer::Config without;
  without.selfTransportParams =
      qmuxParamsFromTransportSettings(quic::TransportSettings{});
  const auto sentWithout = firstParamsSent(std::move(without));
  ASSERT_TRUE(sentWithout.hasValue()) << sentWithout.error();
  EXPECT_FALSE(sentWithout->maxDatagramFrameSize.has_value())
      << "max_datagram_frame_size sent: "
      << describe(sentWithout->maxDatagramFrameSize);

  MoQQmuxServer::Config with;
  with.selfTransportParams =
      qmuxParamsFromTransportSettings(quic::TransportSettings{});
  with.selfTransportParams.maxDatagramFrameSize = 1200;
  const auto sentWith = firstParamsSent(std::move(with));
  ASSERT_TRUE(sentWith.hasValue()) << sentWith.error();
  EXPECT_EQ(sentWith->maxDatagramFrameSize, folly::Optional<uint64_t>(1200))
      << "max_datagram_frame_size sent: "
      << describe(sentWith->maxDatagramFrameSize);
}

} // namespace moxygen::test
