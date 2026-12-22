/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <fizz/server/FizzServerContext.h>
#include <folly/Singleton.h>
#include <folly/SocketAddress.h>
#include <folly/Try.h>
#include <folly/coro/BlockingWait.h>
#include <folly/coro/Task.h>
#include <folly/coro/Timeout.h>
#include <folly/io/async/ScopedEventBaseThread.h>
#include <folly/net/NetOps.h>
#include <folly/portability/GTest.h>
#include <proxygen/httpserver/samples/hq/FizzContext.h>
#include <moxygen/MoQServer.h>
#include <moxygen/MoQVersions.h>
#include <moxygen/tools/moqperf/MoQPerfClient.h>
#include <moxygen/util/InsecureVerifierDangerousDoNotUseInProduction.h>

#include <atomic>
#include <chrono>
#include <memory>
#include <string>
#include <thread>
#include <vector>

using namespace std::chrono_literals;

namespace moxygen::test {

namespace {

// Runs connect() as moqperf's main does: inside a coroutine on the client's
// event base. The client is a parameter, so this frame owns it until the
// setup ends; a lambda's captures would die with the lambda.
folly::coro::movable_task<folly::Try<void>> connectWithinTenSeconds(
    std::shared_ptr<MoQPerfClient> client) {
  co_return co_await folly::coro::co_awaitTry(
      folly::coro::timeout(client->connect(), 10s));
}

std::string describe(const folly::Try<void>& result) {
  return result.hasException() ? result.exception().what().toStdString()
                               : "connect returned";
}

// MoQServer's legacy offer: h3 and the client's default moqt protocols.
std::vector<std::string> serverAlpns() {
  std::vector<std::string> alpns = {"h3"};
  auto moqt = getDefaultMoqtProtocols(false);
  alpns.insert(alpns.end(), moqt.begin(), moqt.end());
  return alpns;
}

// Serves the insecure default certificate and counts the sessions it sets up.
class CountingServer : public MoQServer {
 public:
  CountingServer()
      : MoQServer(
            quic::samples::createFizzServerContextWithInsecureDefault(
                serverAlpns(),
                fizz::server::ClientAuthMode::None,
                "",
                ""),
            "/moqperf") {}

  void onNewSession(std::shared_ptr<MoQSession> /*session*/) override {
    sessions_.fetch_add(1);
  }

  [[nodiscard]] int sessions() const {
    return sessions_.load();
  }

 private:
  std::atomic<int> sessions_{0};
};

} // namespace

class MoQPerfClientTest : public ::testing::Test {
 protected:
  void SetUp() override {
    folly::SingletonVault::singleton()->registrationComplete();
  }

  void TearDown() override {
    stopServer();
  }

  folly::EventBase* evb() {
    return clientEvbThread_.getEventBase();
  }

  void startServer() {
    server_ = std::make_shared<CountingServer>();
    server_->start(folly::SocketAddress("::", 0));
    server_->waitUntilInitialized();
    auto fds = server_->getAllListeningSocketFDs();
    ASSERT_FALSE(fds.empty());
    folly::SocketAddress bound;
    bound.setFromLocalAddress(folly::NetworkSocket::fromFd(fds[0]));
    serverPort_ = bound.getPort();
  }

  void stopServer() {
    if (server_) {
      server_->stop();
      server_.reset();
    }
  }

  // A UDP port on [::1] that nothing listens on: bound, read, then closed.
  static void closedLoopbackPort(uint16_t& port) {
    sockaddr_storage storage{};
    const auto len = folly::SocketAddress("::1", 0).getAddress(&storage);
    auto fd = folly::netops::socket(AF_INET6, SOCK_DGRAM, 0);
    ASSERT_NE(fd, folly::NetworkSocket());
    const auto bound = folly::netops::bind(
        fd, reinterpret_cast<const sockaddr*>(&storage), len);
    folly::SocketAddress local;
    if (bound == 0) {
      local.setFromLocalAddress(fd);
    }
    folly::netops::close(fd);
    ASSERT_EQ(bound, 0);
    port = local.getPort();
    ASSERT_NE(port, 0);
  }

  folly::Try<void> runConnect(std::shared_ptr<MoQPerfClient> client) {
    return folly::coro::blockingWait(
        folly::coro::co_withExecutor(
            evb(), connectWithinTenSeconds(std::move(client))));
  }

  // A client that set up drains its session, which is what lets go of the
  // client. The test then releases its own reference and expects the client
  // destroyed within 5 s, before it stops the server.
  void finish(
      std::shared_ptr<MoQPerfClient>& client,
      const folly::Try<void>& result) {
    if (!result.hasException()) {
      evb()->runInEventBaseThreadAndWait([&client] { client->drain(); });
    }
    std::weak_ptr<MoQPerfClient> weak = client;
    client.reset();
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    while (!weak.expired() && std::chrono::steady_clock::now() < deadline) {
      // NOLINTNEXTLINE(facebook-hte-BadCall-sleep_for)
      std::this_thread::sleep_for(10ms);
    }
    EXPECT_TRUE(weak.expired()) << "the client outlived its release by 5 s";
    stopServer();
  }

  folly::ScopedEventBaseThread clientEvbThread_;
  std::shared_ptr<CountingServer> server_;
  uint16_t serverPort_{0};
};

TEST_F(MoQPerfClientTest, ConnectToAClosedPortReturnsAnError) {
  uint16_t port = 0;
  ASSERT_NO_FATAL_FAILURE(closedLoopbackPort(port));
  auto client = std::make_shared<MoQPerfClient>(
      folly::SocketAddress("::1", port), evb(), 1000ms, 1000ms);

  auto result = runConnect(client);

  EXPECT_TRUE(result.hasException()) << describe(result);
  finish(client, result);
}

TEST_F(MoQPerfClientTest, InsecureVerifierReachesSetup) {
  ASSERT_NO_FATAL_FAILURE(startServer());
  auto client = std::make_shared<MoQPerfClient>(
      folly::SocketAddress("::1", serverPort_),
      evb(),
      5000ms,
      5000ms,
      std::make_shared<
          moxygen::test::InsecureVerifierDangerousDoNotUseInProduction>());

  auto result = runConnect(client);

  EXPECT_FALSE(result.hasException()) << describe(result);
  EXPECT_EQ(server_->sessions(), 1);
  finish(client, result);
}

TEST_F(MoQPerfClientTest, DefaultVerifierRefusesTheTestCertificate) {
  ASSERT_NO_FATAL_FAILURE(startServer());
  auto client = std::make_shared<MoQPerfClient>(
      folly::SocketAddress("::1", serverPort_), evb(), 5000ms, 5000ms);

  auto result = runConnect(client);

  EXPECT_TRUE(result.hasException()) << describe(result);
  EXPECT_NE(
      describe(result).find("certificate verification failed"),
      std::string::npos)
      << describe(result);
  finish(client, result);
}

} // namespace moxygen::test
