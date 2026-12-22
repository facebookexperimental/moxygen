/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <fizz/backend/openssl/certificate/CertUtils.h>
#include <fizz/client/CertManager.h>
#include <fizz/client/FizzClientContext.h>
#include <fizz/protocol/DefaultCertificateVerifier.h>
#include <fizz/protocol/test/CertUtil.h>
#include <folly/CancellationToken.h>
#include <folly/FileUtil.h>
#include <folly/ScopeGuard.h>
#include <folly/Singleton.h>
#include <folly/Synchronized.h>
#include <folly/coro/Baton.h>
#include <folly/coro/BlockingWait.h>
#include <folly/coro/Sleep.h>
#include <folly/coro/Task.h>
#include <folly/coro/Timeout.h>
#include <folly/io/async/EventBase.h>
#include <folly/io/async/ScopedEventBaseThread.h>
#include <folly/portability/GTest.h>
#include <folly/ssl/OpenSSLCertUtils.h>
#include <folly/ssl/OpenSSLKeyUtils.h>
#include <folly/testing/TestUtil.h>
#include <proxygen/httpserver/samples/hq/FizzContext.h>
#include <proxygen/lib/http/HQConnector.h>
#include <proxygen/lib/http/HeaderConstants.h>
#include <proxygen/lib/http/session/HQUpstreamSession.h>
#include <proxygen/lib/http/webtransport/HTTPWebTransport.h>
#include <moxygen/MoQClient.h>
#include <moxygen/MoQConsumers.h>
#include <moxygen/MoQRelaySession.h>
#include <moxygen/MoQServer.h>
#include <moxygen/MoQSession.h>
#include <moxygen/MoQVersions.h>
#include <moxygen/MoQWebTransportClient.h>
#include <moxygen/ObjectReceiver.h>
#include <moxygen/Publisher.h>
#include <moxygen/StreamingObjectReceiver.h>
#include <moxygen/Subscriber.h>
#include <moxygen/events/MoQFollyExecutorImpl.h>
#include <moxygen/proxy/MoQWtSessionFactory.h>
#include <moxygen/util/InsecureVerifierDangerousDoNotUseInProduction.h>

#include <algorithm>
#include <atomic>
#include <iterator>
#include <map>
#include <set>

using namespace std::chrono_literals;

namespace moxygen::test {

namespace {

const std::string kTestEndpoint = "/test";
const std::string kTestPayload = "hello-moq";
const size_t kDefaultObjectCount = 3;
const size_t kStreamingLargePayloadSize = 512 * 1024;
const FullTrackName kIntegrationTestTrackName{
    TrackNamespace({{"integration-test"}}),
    "test-track"};
const FullTrackName kSecondTrackName{
    TrackNamespace({{"integration-test"}}),
    "second-track"};

std::unique_ptr<folly::IOBuf> makePayload(const std::string& data) {
  return folly::IOBuf::copyBuffer(data);
}

std::string payloadToString(const Payload& payload) {
  if (!payload) {
    return "";
  }
  // Coalesce handles chained IOBufs from multi-frame object delivery
  auto coalesced = payload->clone();
  coalesced->coalesce();
  return std::string(
      reinterpret_cast<const char*>(coalesced->data()), coalesced->length());
}

struct ReceivedObject {
  uint64_t group;
  uint64_t subgroup;
  uint64_t id;
  std::string payload;
};

class TestObjectCallback : public ObjectReceiverCallback {
 public:
  FlowControlState onObject(
      std::optional<TrackAlias> /*trackAlias*/,
      const ObjectHeader& objHeader,
      Payload payload) override {
    std::lock_guard<std::mutex> lock(mutex_);
    objects_.push_back(
        ReceivedObject{
            objHeader.group,
            objHeader.subgroup,
            objHeader.id,
            payloadToString(payload)});
    objectBaton_.post();
    return FlowControlState::UNBLOCKED;
  }

  void onObjectStatus(
      std::optional<TrackAlias> /*trackAlias*/,
      const ObjectHeader& objHeader) override {
    std::lock_guard<std::mutex> lock(mutex_);
    lastObjectStatus_ = objHeader.status;
    objectStatusBaton_.post();
  }

  void onEndOfStream() override {
    endOfStream_ = true;
  }

  void onError(ResetStreamErrorCode error) override {
    std::lock_guard<std::mutex> lock(mutex_);
    error_ = error;
  }

  void onPublishDone(PublishDone done) override {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      publishDone_ = std::move(done);
    }
    publishDoneBaton_.post();
  }

  void onAllDataReceived() override {
    allDataReceived_ = true;
    allDataReceivedBaton_.post();
  }

  std::vector<ReceivedObject> getObjects() {
    std::lock_guard<std::mutex> lock(mutex_);
    return objects_;
  }

  folly::coro::movable_task<void> waitForObjects(size_t count) {
    while (true) {
      objectBaton_.reset();
      {
        std::lock_guard<std::mutex> lock(mutex_);
        if (objects_.size() >= count) {
          co_return;
        }
      }
      co_await objectBaton_;
    }
  }

  folly::coro::movable_task<void> waitForPublishDone() {
    co_await publishDoneBaton_;
  }

  folly::coro::movable_task<void> waitForAllDataReceived() {
    co_await allDataReceivedBaton_;
  }

  folly::coro::movable_task<void> waitForObjectStatus() {
    co_await objectStatusBaton_;
  }

  std::optional<ObjectStatus> getLastObjectStatus() {
    std::lock_guard<std::mutex> lock(mutex_);
    return lastObjectStatus_;
  }

  std::optional<PublishDone> getPublishDone() {
    std::lock_guard<std::mutex> lock(mutex_);
    return publishDone_;
  }

  bool isAllDataReceived() const {
    return allDataReceived_.load();
  }

 private:
  std::mutex mutex_;
  std::optional<PublishDone> publishDone_;
  std::optional<ResetStreamErrorCode> error_;
  std::vector<ReceivedObject> objects_;
  std::optional<ObjectStatus> lastObjectStatus_;
  std::atomic<bool> endOfStream_{false};
  std::atomic<bool> allDataReceived_{false};
  folly::coro::Baton objectBaton_;
  folly::coro::Baton publishDoneBaton_;
  folly::coro::Baton allDataReceivedBaton_;
  folly::coro::Baton objectStatusBaton_;
};

struct StreamedObject {
  uint64_t group{0};
  uint64_t subgroup{0};
  uint64_t id{0};
  std::string payload;
  size_t chunks{0};
  bool endOfObject{false};
  bool endOfSubgroup{false};
  std::optional<ResetStreamErrorCode> error;
};

class TestStreamingCallback
    : public StreamingObjectReceiverCallback,
      public std::enable_shared_from_this<TestStreamingCallback> {
 public:
  folly::
      Expected<std::shared_ptr<StreamingObjectPayloadConsumer>, MoQPublishError>
      onObjectBegin(StreamingObjectContext context) override {
    std::lock_guard<std::mutex> lock(mutex_);
    objects_.push_back(
        StreamedObject{
            context.header.group, context.header.subgroup, context.header.id});
    return std::make_shared<Consumer>(shared_from_this(), objects_.size() - 1);
  }

  void onObjectStatus(StreamingObjectContext context) override {
    std::lock_guard<std::mutex> lock(mutex_);
    statuses_.push_back(context.header);
  }

  void onEndOfStream(StreamingSubgroupContext context) override {
    std::lock_guard<std::mutex> lock(mutex_);
    endOfStreams_.emplace_back(context.groupID, context.subgroupID);
  }

  void onError(StreamingSubgroupContext /*context*/, ResetStreamErrorCode error)
      override {
    std::lock_guard<std::mutex> lock(mutex_);
    streamErrors_.push_back(error);
  }

  void onPublishDone(PublishDone /*done*/) override {}

  void onAllDataReceived() override {
    allDataReceivedBaton_.post();
  }

  folly::coro::movable_task<void> waitForAllDataReceived() {
    co_await allDataReceivedBaton_;
  }

  void rejectPayloadsInGroup(uint64_t group) {
    std::lock_guard<std::mutex> lock(mutex_);
    rejectedGroup_ = group;
  }

  std::vector<StreamedObject> getObjects() {
    std::lock_guard<std::mutex> lock(mutex_);
    return objects_;
  }

  std::vector<ObjectHeader> getStatuses() {
    std::lock_guard<std::mutex> lock(mutex_);
    return statuses_;
  }

  std::vector<std::pair<uint64_t, uint64_t>> getEndOfStreams() {
    std::lock_guard<std::mutex> lock(mutex_);
    return endOfStreams_;
  }

  std::vector<ResetStreamErrorCode> getStreamErrors() {
    std::lock_guard<std::mutex> lock(mutex_);
    return streamErrors_;
  }

 private:
  class Consumer : public StreamingObjectPayloadConsumer {
   public:
    Consumer(std::shared_ptr<TestStreamingCallback> owner, size_t index)
        : owner_(std::move(owner)), index_(index) {}

    folly::Expected<folly::Unit, MoQPublishError> onPayload(
        Payload payload,
        StreamingObjectPayloadMetadata metadata) override {
      std::lock_guard<std::mutex> lock(owner_->mutex_);
      auto& object = owner_->objects_[index_];
      if (owner_->rejectedGroup_ == object.group) {
        return folly::makeUnexpected(MoQPublishError(
            MoQPublishError::TOO_FAR_BEHIND, "Rejected by the test"));
      }
      object.payload += payloadToString(payload);
      ++object.chunks;
      object.endOfObject = metadata.endOfObject;
      object.endOfSubgroup = metadata.endOfSubgroup;
      return folly::unit;
    }

    void onError(ResetStreamErrorCode error) override {
      std::lock_guard<std::mutex> lock(owner_->mutex_);
      owner_->objects_[index_].error = error;
    }

   private:
    std::shared_ptr<TestStreamingCallback> owner_;
    size_t index_;
  };

  std::mutex mutex_;
  std::vector<StreamedObject> objects_;
  std::vector<ObjectHeader> statuses_;
  std::vector<std::pair<uint64_t, uint64_t>> endOfStreams_;
  std::vector<ResetStreamErrorCode> streamErrors_;
  std::optional<uint64_t> rejectedGroup_;
  folly::coro::Baton allDataReceivedBaton_;
};

class TestSubscriptionHandle : public Publisher::SubscriptionHandle {
 public:
  explicit TestSubscriptionHandle(SubscribeOk ok)
      : Publisher::SubscriptionHandle(std::move(ok)) {}

  void unsubscribe(
      moxygen::ResetStreamErrorCode /*code*/ =
          moxygen::ResetStreamErrorCode::CANCELLED) override {
    cancelSource_.requestCancellation();
  }

  folly::coro::movable_task<RequestUpdateResult> requestUpdate(
      RequestUpdate reqUpdate) override {
    co_return folly::makeUnexpected(
        RequestError{
            reqUpdate.requestID,
            RequestErrorCode::NOT_SUPPORTED,
            "not implemented"});
  }

 private:
  folly::CancellationSource cancelSource_;
};

class TestFetchHandle : public Publisher::FetchHandle {
 public:
  explicit TestFetchHandle(FetchOk ok)
      : Publisher::FetchHandle(std::move(ok)) {}

  void fetchCancel(
      moxygen::ResetStreamErrorCode /*code*/ =
          moxygen::ResetStreamErrorCode::CANCELLED) override {
    cancelSource_.requestCancellation();
  }

  folly::coro::movable_task<RequestUpdateResult> requestUpdate(
      RequestUpdate reqUpdate) override {
    co_return folly::makeUnexpected(
        RequestError{
            reqUpdate.requestID,
            RequestErrorCode::NOT_SUPPORTED,
            "not implemented"});
  }

 private:
  folly::CancellationSource cancelSource_;
};

void sendPublishDone(
    std::shared_ptr<TrackConsumer>& cb,
    RequestID reqID,
    const std::string& reason = "done") {
  PublishDone pubDone;
  pubDone.requestID = reqID;
  pubDone.statusCode = PublishDoneStatusCode::TRACK_ENDED;
  pubDone.reasonPhrase = reason;
  cb->publishDone(std::move(pubDone));
}

// Helper to create a subscribe handler that accepts the subscribe, then
// defers data sending to the next EventBase loop iteration. This is needed
// because trackAlias_ is set by subscribeOkSent() synchronously on the same
// EventBase thread right after this handler's coroutine returns. Using
// runInEventBaseThread schedules the send callback for the next iteration,
// which is guaranteed to execute after subscribeOkSent() completes.
using DataSender =
    std::function<void(std::shared_ptr<TrackConsumer>, RequestID)>;

namespace {
std::atomic<uint64_t> nextTrackAlias{1};
} // namespace

folly::coro::movable_task<Publisher::SubscribeResult> acceptAndSendDelayed(
    SubscribeRequest sub,
    std::shared_ptr<TrackConsumer> callback,
    DataSender sendFn) {
  SubscribeOk ok;
  ok.requestID = sub.requestID;
  ok.trackAlias = TrackAlias(nextTrackAlias.fetch_add(1));
  ok.expires = 0ms;
  ok.groupOrder = GroupOrder::OldestFirst;

  auto handle = std::make_shared<TestSubscriptionHandle>(ok);

  auto evb = folly::EventBaseManager::get()->getEventBase();
  auto requestID = sub.requestID;
  evb->runInLoop(
      [callback = std::move(callback),
       requestID,
       sendFn = std::move(sendFn)]() { sendFn(callback, requestID); });

  co_return handle;
}

// Server-side Publisher that handles subscribe and fetch requests.
// Uses configurable lambdas; defaults send kDefaultObjectCount objects
// via a single subgroup followed by PublishDone.
class TestPublisher : public Publisher {
 public:
  using SubscribeHandler = std::function<folly::coro::movable_task<
      SubscribeResult>(SubscribeRequest, std::shared_ptr<TrackConsumer>)>;
  using FetchHandler = std::function<folly::coro::movable_task<FetchResult>(
      Fetch,
      std::shared_ptr<FetchConsumer>)>;

  void setSubscribeHandler(SubscribeHandler handler) {
    subscribeHandler_ = std::move(handler);
  }

  void setFetchHandler(FetchHandler handler) {
    fetchHandler_ = std::move(handler);
  }

  folly::coro::movable_task<SubscribeResult> subscribe(
      SubscribeRequest sub,
      std::shared_ptr<TrackConsumer> callback) override {
    if (subscribeHandler_) {
      co_return co_await subscribeHandler_(std::move(sub), std::move(callback));
    }
    co_return co_await defaultSubscribe(std::move(sub), std::move(callback));
  }

  folly::coro::movable_task<FetchResult> fetch(
      Fetch fetch,
      std::shared_ptr<FetchConsumer> fetchCallback) override {
    if (fetchHandler_) {
      co_return co_await fetchHandler_(
          std::move(fetch), std::move(fetchCallback));
    }
    co_return co_await defaultFetch(std::move(fetch), std::move(fetchCallback));
  }

 private:
  folly::coro::movable_task<SubscribeResult> defaultSubscribe(
      SubscribeRequest sub,
      std::shared_ptr<TrackConsumer> callback) {
    co_return co_await acceptAndSendDelayed(
        std::move(sub),
        std::move(callback),
        [](std::shared_ptr<TrackConsumer> cb, RequestID reqID) {
          auto sgResult = cb->beginSubgroup(0, 0, kDefaultPriority);
          if (!sgResult.hasError()) {
            auto sg = sgResult.value();
            for (uint64_t i = 0; i < kDefaultObjectCount; ++i) {
              sg->object(i, makePayload(kTestPayload + std::to_string(i)));
            }
            sg->endOfSubgroup();
          }

          sendPublishDone(cb, reqID);
        });
  }

  folly::coro::movable_task<FetchResult> defaultFetch(
      Fetch fetch,
      std::shared_ptr<FetchConsumer> fetchCallback) {
    FetchOk ok;
    ok.requestID = fetch.requestID;
    ok.groupOrder = GroupOrder::OldestFirst;
    ok.endOfTrack = 0;
    ok.endLocation = AbsoluteLocation{0, kDefaultObjectCount - 1};

    auto handle = std::make_shared<TestFetchHandle>(ok);

    for (uint64_t i = 0; i < kDefaultObjectCount; ++i) {
      auto payload = makePayload(kTestPayload + std::to_string(i));
      fetchCallback->object(0, 0, i, std::move(payload));
    }
    fetchCallback->endOfFetch();

    co_return handle;
  }

  SubscribeHandler subscribeHandler_;
  FetchHandler fetchHandler_;
};

// Server-side Subscriber that handles client publish requests.
// Collects received objects via an ObjectReceiver + TestObjectCallback
// for verification in client-publish tests.
class TestSubscriber : public Subscriber {
 public:
  PublishResult publish(
      PublishRequest pub,
      std::shared_ptr<SubscriptionHandle> /*handle*/) override {
    return defaultPublish(std::move(pub));
  }

  std::shared_ptr<TestObjectCallback> getReceiverCallback() {
    return receiverCallback_;
  }

 private:
  PublishResult defaultPublish(const PublishRequest& pub) {
    receiverCallback_ = std::make_shared<TestObjectCallback>();
    receiver_ = std::make_shared<ObjectReceiver>(
        ObjectReceiver::SUBSCRIBE, receiverCallback_);

    PublishOk publishOk;
    publishOk.requestID = pub.requestID;
    publishOk.forward = true;
    publishOk.subscriberPriority = kDefaultPriority;
    publishOk.groupOrder = std::nullopt;
    publishOk.filter = LocationFilter::nextObject();

    auto replyTask =
        folly::coro::makeTask<folly::Expected<PublishOk, PublishError>>(
            std::move(publishOk));

    return PublishConsumerAndReplyTask{
        std::static_pointer_cast<TrackConsumer>(receiver_),
        std::move(replyTask)};
  }

  std::shared_ptr<ObjectReceiver> receiver_;
  std::shared_ptr<TestObjectCallback> receiverCallback_;
};

class RecordingQuicObserver : public quic::QuicSocket::ManagedObserver {
 public:
  void attached(quic::QuicSocketLite* socket) noexcept override {
    attachedOnEvb = socket->getEventBase()->isInEventBaseThread();
  }

  bool attachedOnEvb{false};
};

class H3ConnectCallback : public proxygen::HQConnector::Callback {
 public:
  void connectSuccess(proxygen::HQUpstreamSession* session) override {
    session_.first.setValue(session);
  }
  void connectError(const quic::QuicErrorCode& code) override {
    session_.first.setException(std::runtime_error(quic::toString(code)));
  }

  folly::coro::Future<proxygen::HQUpstreamSession*> session() {
    return std::move(session_.second);
  }

 private:
  std::pair<
      folly::coro::Promise<proxygen::HQUpstreamSession*>,
      folly::coro::Future<proxygen::HQUpstreamSession*>>
      session_{
          folly::coro::makePromiseContract<proxygen::HQUpstreamSession*>()};
};

// Must outlive the transaction; tests drop the connection before destroying it.
class ConnectResponseHandler : public proxygen::HTTPTransactionHandler {
 public:
  void setTransaction(proxygen::HTTPTransaction*) noexcept override {}
  void detachTransaction() noexcept override {}
  void onHeadersComplete(
      std::unique_ptr<proxygen::HTTPMessage> resp) noexcept override {
    status_.first.setValue(resp->getStatusCode());
  }
  void onBody(std::unique_ptr<folly::IOBuf>) noexcept override {}
  void onTrailers(std::unique_ptr<proxygen::HTTPHeaders>) noexcept override {}
  void onEOM() noexcept override {}
  void onError(const proxygen::HTTPException& ex) noexcept override {
    if (!status_.first.isFulfilled()) {
      status_.first.setException(std::runtime_error(ex.what()));
    }
  }
  void onEgressPaused() noexcept override {}
  void onEgressResumed() noexcept override {}

  folly::coro::Future<uint16_t> status() {
    return std::move(status_.second);
  }

 private:
  std::pair<folly::coro::Promise<uint16_t>, folly::coro::Future<uint16_t>>
      status_{folly::coro::makePromiseContract<uint16_t>()};
};

proxygen::HTTPMessage makeWebTransportConnect(
    const std::vector<std::string>& wtProtocols) {
  proxygen::HTTPMessage req;
  req.setHTTPVersion(1, 1);
  req.setSecure(true);
  req.getHeaders().set(proxygen::HTTP_HEADER_HOST, "localhost");
  req.getHeaders().add(
      proxygen::headers::kSecWebTransportHttp3Draft02,
      proxygen::headers::kSecWebTransportHttp3Draft02Value);
  req.setURL(kTestEndpoint);
  req.setMethod(proxygen::HTTPMethod::CONNECT);
  req.setUpgradeProtocol(std::string{proxygen::headers::kWebTransport});
  if (!wtProtocols.empty()) {
    proxygen::HTTPWebTransport::setWTAvailableProtocols(req, wtProtocols);
  }
  return req;
}

// Accepts any client certificate and records the identity of each.
class RecordingClientCertVerifier : public fizz::InsecureCertificateVerifier {
 public:
  RecordingClientCertVerifier()
      : fizz::InsecureCertificateVerifier(fizz::VerificationContext::Server) {}

  fizz::Status verify(
      std::shared_ptr<const fizz::Cert>& ret,
      fizz::Error& err,
      const std::vector<std::shared_ptr<const fizz::PeerCert>>& certs)
      const override {
    if (!certs.empty()) {
      identities.wlock()->push_back(certs.front()->getIdentity());
      presented.post();
    }
    return fizz::InsecureCertificateVerifier::verify(ret, err, certs);
  }

  mutable folly::Synchronized<std::vector<std::string>> identities;
  mutable folly::coro::Baton presented;
};

class TestServer : public MoQServer {
 public:
  // With a `clientVerifier`, clients must present a certificate it accepts.
  TestServer(
      std::shared_ptr<TestPublisher> publisher,
      std::shared_ptr<TestSubscriber> subscriber,
      bool rejectSetup = false,
      const std::string& certPath = "",
      const std::string& keyPath = "",
      MoQServer::Options options = {},
      std::shared_ptr<fizz::CertificateVerifier> clientVerifier = nullptr)
      : MoQServer(
            [&]() -> std::shared_ptr<const fizz::server::FizzServerContext> {
              std::vector<std::string> alpns = {"h3"};
              auto moqt = getDefaultMoqtProtocols(true);
              alpns.insert(alpns.end(), moqt.begin(), moqt.end());
              alpns.emplace_back(kAlpnMoqtDraft18Latest);
              auto context = certPath.empty()
                  ? quic::samples::createFizzServerContextWithInsecureDefault(
                        alpns, fizz::server::ClientAuthMode::None, "", "")
                  : quic::samples::createFizzServerContext(
                        alpns,
                        fizz::server::ClientAuthMode::None,
                        certPath,
                        keyPath);
              if (!clientVerifier) {
                return context;
              }
              auto requiring =
                  std::make_shared<fizz::server::FizzServerContext>(*context);
              requiring->setClientAuthMode(
                  fizz::server::ClientAuthMode::Required);
              requiring->setClientCertVerifier(std::move(clientVerifier));
              return requiring;
            }(),
            kTestEndpoint,
            std::move(options)),
        publisher_(std::move(publisher)),
        subscriber_(std::move(subscriber)),
        rejectSetup_(rejectSetup) {}

  void onNewSession(std::shared_ptr<MoQSession> clientSession) override {
    EXPECT_TRUE(transportReadySessions_.withRLock([&](const auto& sessions) {
      return std::any_of(
          sessions.begin(), sessions.end(), [&](const auto& session) {
            return session.lock() == clientSession;
          });
    }));
    sessionsCreated++;
    if (publisher_) {
      clientSession->setPublishHandler(publisher_);
    }
    if (subscriber_) {
      clientSession->setSubscribeHandler(subscriber_);
    }
  }

  folly::Try<Setup> onClientSetup(
      Setup setup,
      const std::shared_ptr<MoQSession>& session) override {
    if (rejectSetup_) {
      return folly::makeTryWith(
          []() -> Setup { throw std::runtime_error("rejected by server"); });
    }
    return MoQServer::onClientSetup(std::move(setup), session);
  }

  // Session path seen by each onSessionTransportReady call.
  folly::Synchronized<std::vector<std::string>> transportReadyPaths;
  std::atomic<size_t> observersAdded{0};
  std::atomic<int> sessionsCreated{0};

  size_t liveSessions() {
    return transportReadySessions_.withRLock([](const auto& sessions) {
      return static_cast<size_t>(std::count_if(
          sessions.begin(), sessions.end(), [](const auto& session) {
            return !session.expired();
          }));
    });
  }

 protected:
  void onSessionTransportReady(
      const std::shared_ptr<MoQSession>& session,
      QuicTransportObservers& observers) override {
    if (observers.findObservers<RecordingQuicObserver>().empty()) {
      auto observer = std::make_shared<RecordingQuicObserver>();
      EXPECT_TRUE(observers.addObserver(observer));
      EXPECT_TRUE(observer->attachedOnEvb);
      ++observersAdded;
    }
    EXPECT_EQ(observers.findObservers<RecordingQuicObserver>().size(), 1);
    transportReadyPaths.wlock()->push_back(session->getPath());
    transportReadySessions_.wlock()->push_back(session);
  }

 private:
  folly::Synchronized<std::vector<std::weak_ptr<MoQSession>>>
      transportReadySessions_;
  std::shared_ptr<TestPublisher> publisher_;
  std::shared_ptr<TestSubscriber> subscriber_;
  bool rejectSetup_{false};
};

class RelaySessionTestServer : public TestServer {
 public:
  using TestServer::TestServer;

  void onNewSession(std::shared_ptr<MoQSession> clientSession) override {
    TestServer::onNewSession(clientSession);
    *session_.wlock() = clientSession;
  }

  std::shared_ptr<MoQSession> session() {
    return session_.rlock()->lock();
  }

 protected:
  std::shared_ptr<MoQSession> createSession(
      folly::MaybeManagedPtr<proxygen::WebTransport> wt,
      uint64_t negotiatedVersion,
      std::shared_ptr<MoQExecutor> executor) override {
    return std::make_shared<MoQRelaySession>(
        std::move(wt), negotiatedVersion, *this, std::move(executor));
  }

 private:
  folly::Synchronized<std::weak_ptr<MoQSession>> session_;
};

class UnansweredPublishNamespaceSubscriber : public Subscriber {
 public:
  explicit UnansweredPublishNamespaceSubscriber(size_t expected)
      : expected_(expected) {}

  folly::coro::movable_task<PublishNamespaceResult> publishNamespace(
      PublishNamespace pubNs,
      std::shared_ptr<PublishNamespaceCallback>) override {
    if (++received_ == expected_) {
      allReceived_.post();
    }
    co_await folly::coro::sleep(30s);
    co_return folly::makeUnexpected(
        PublishNamespaceError{
            pubNs.requestID,
            PublishNamespaceErrorCode::INTERNAL_ERROR,
            "unanswered"});
  }

  folly::coro::Baton& allReceived() {
    return allReceived_;
  }

 private:
  size_t expected_;
  size_t received_{0};
  folly::coro::Baton allReceived_;
};

// Helper to build a SubscribeOk for client-side publish tests.
// trackAlias must be unique within the session to avoid collisions.
std::shared_ptr<TestSubscriptionHandle> makeClientPublishHandle(
    TrackAlias alias = TrackAlias(1)) {
  SubscribeOk subOk;
  subOk.requestID = RequestID(0);
  subOk.trackAlias = alias;
  subOk.expires = 0ms;
  subOk.groupOrder = GroupOrder::OldestFirst;
  return std::make_shared<TestSubscriptionHandle>(std::move(subOk));
}

// Helper to build a SubscribeRequest
SubscribeRequest makeSubscribe() {
  SubscribeRequest sub;
  sub.fullTrackName = kIntegrationTestTrackName;
  sub.priority = kDefaultPriority;
  sub.groupOrder = GroupOrder::OldestFirst;
  sub.forward = true;
  sub.filter = LocationFilter::nextObject();
  return sub;
}

} // namespace

class MoQIntegrationTest : public ::testing::TestWithParam<uint64_t> {
 public:
  void SetUp() override {
    folly::SingletonVault::singleton()->registrationComplete();

    publisher_ = std::make_shared<TestPublisher>();
    subscriber_ = std::make_shared<TestSubscriber>();

    server_ = std::make_shared<TestServer>(
        publisher_, subscriber_, false, "", "", serverOptions());
    server_->start(folly::SocketAddress("::", 0));
    server_->waitUntilInitialized();

    auto fds = server_->getAllListeningSocketFDs();
    ASSERT_FALSE(fds.empty());
    folly::SocketAddress boundAddr;
    boundAddr.setFromLocalAddress(folly::NetworkSocket::fromFd(fds[0]));
    serverPort_ = boundAddr.getPort();
  }

  void TearDown() override {
    try {
      if (client_ && client_->moqSession_) {
        clientEvbThread_.getEventBase()->runInEventBaseThreadAndWait([this] {
          client_->moqSession_->close(SessionCloseErrorCode::NO_ERROR);
        });
      }
    } catch (...) {
      // Session may be in a bad state after test failure; ignore close errors.
    }
    client_.reset();
    if (server_) {
      server_->stop();
      server_.reset();
    }
  }

 protected:
  virtual MoQServer::Options serverOptions() const {
    return {};
  }

  // Run a test coroutine on the client's EventBase thread with a timeout.
  void runTest(folly::coro::movable_task<void> testBody) {
    auto result = folly::coro::blockingWait(
        folly::coro::co_withExecutor(
            clientEvbThread_.getEventBaseKeepAlive(),
            folly::coro::co_invoke(
                [body = std::move(testBody)]() mutable
                    -> folly::coro::movable_task<std::string> {
                  auto res = co_await folly::coro::co_awaitTry(
                      folly::coro::timeout(std::move(body), 10s));
                  if (res.hasException<folly::FutureTimeout>()) {
                    co_return "Test timed out after 10 seconds";
                  }
                  if (res.hasException()) {
                    co_return res.exception().what().toStdString();
                  }
                  co_return "";
                })));
    EXPECT_TRUE(result.empty()) << result;
  }

  // Subscribe to the test track and return the callback for assertions.
  // Fails the test and returns nullptr if the subscribe is rejected.
  folly::coro::movable_task<std::shared_ptr<TestObjectCallback>>
  subscribeAndReceive() {
    auto callback = std::make_shared<TestObjectCallback>();
    auto receiver =
        std::make_shared<ObjectReceiver>(ObjectReceiver::SUBSCRIBE, callback);

    auto result =
        co_await client_->moqSession_->subscribe(makeSubscribe(), receiver);
    EXPECT_FALSE(result.hasError());
    if (result.hasError()) {
      co_return nullptr;
    }
    co_return callback;
  }

  folly::coro::movable_task<void> connectClient(bool webTransport = false) {
    co_return co_await connectClientWithVerifier(
        std::make_shared<InsecureVerifierDangerousDoNotUseInProduction>(),
        "localhost",
        webTransport);
  }

  folly::coro::movable_task<void> connectClientWithVerifier(
      std::shared_ptr<fizz::CertificateVerifier> verifier,
      std::string hostname = "localhost",
      bool webTransport = false) {
    auto evb = clientEvbThread_.getEventBase();
    auto exec = std::make_shared<MoQFollyExecutorImpl>(evb);

    auto url = proxygen::URL(
        fmt::format("https://{}:{}{}", hostname, serverPort_, kTestEndpoint));

    if (webTransport) {
      client_ = std::make_unique<MoQWebTransportClient>(
          exec, std::move(url), std::move(verifier));
    } else {
      client_ = std::make_unique<MoQClient>(
          exec, std::move(url), std::move(verifier));
    }
    if (clientCertificates_) {
      client_->setClientCertificates(clientCertificates_);
    }

    quic::TransportSettings ts;
    ts.advertisedInitialConnectionFlowControlWindow = 1024 * 1024;
    ts.advertisedInitialBidiLocalStreamFlowControlWindow = 1024 * 1024;
    ts.advertisedInitialBidiRemoteStreamFlowControlWindow = 1024 * 1024;
    ts.advertisedInitialUniStreamFlowControlWindow = 1024 * 1024;

    // Use the parameterized version's ALPN to force a specific protocol version
    auto alpn = getAlpnFromVersion(GetParam());
    std::vector<std::string> alpns;
    if (alpn) {
      alpns.push_back(*alpn);
    }

    co_await client_->setupMoQSession(5s, 5s, nullptr, nullptr, ts, alpns);
  }

  // MoQWebTransportClient drains its connection after one CONNECT; tests that
  // need several CONNECTs on one connection use this instead.
  folly::coro::movable_task<proxygen::HQUpstreamSession*> connectH3(
      std::optional<uint64_t> wtInitialMaxData = std::nullopt) {
    H3ConnectCallback callback;
    proxygen::HQConnector connector(&callback, 5s);
    quic::TransportSettings ts;
    ts.datagramConfig.enabled = true;
    connector.setTransportSettings(ts);
    connector.setSupportedQuicVersions({quic::QuicVersion::QUIC_V1});
    proxygen::SettingsList settings{
        {proxygen::SettingsId::ENABLE_CONNECT_PROTOCOL, 1},
        {proxygen::SettingsId::_HQ_DATAGRAM, 1},
        {proxygen::SettingsId::_HQ_DATAGRAM_RFC, 1},
        {proxygen::SettingsId::ENABLE_WEBTRANSPORT, 1},
        // Adds the initial WebTransport limits to SETTINGS.
        {proxygen::SettingsId::H3_WT_ENABLED, 1}};
    if (wtInitialMaxData) {
      settings.emplace_back(
          proxygen::SettingsId::WT_INITIAL_MAX_DATA, *wtInitialMaxData);
    }
    connector.setH3Settings(std::move(settings));
    auto fizzContext = std::make_shared<fizz::client::FizzClientContext>();
    fizzContext->setSupportedAlpns({"h3"});
    connector.connect(
        clientEvbThread_.getEventBase(),
        folly::none,
        folly::SocketAddress("localhost", serverPort_, true),
        std::move(fizzContext),
        std::make_shared<InsecureVerifierDangerousDoNotUseInProduction>(),
        5s,
        folly::emptySocketOptionMap,
        std::string("localhost"));
    co_return co_await callback.session();
  }

  // Returns the response status code.
  folly::coro::movable_task<uint16_t> sendWebTransportConnect(
      proxygen::HQUpstreamSession* session,
      ConnectResponseHandler& handler,
      const std::vector<std::string>& wtProtocols = {}) {
    auto* txn = session->newTransaction(&handler);
    if (!txn) {
      co_yield folly::coro::co_error(
          std::runtime_error("Failed to open CONNECT transaction"));
    }
    txn->sendHeaders(makeWebTransportConnect(wtProtocols));
    co_return co_await handler.status();
  }

  // FETCH groups advance in the requested order, objects ascend within each
  // group, and group 0's second object is large enough to arrive in chunks.
  void runStreamingFetch(GroupOrder order) {
    const std::string large(kStreamingLargePayloadSize, 'L');
    std::vector<ReceivedObject> expected{
        {0, 0, 0, "g0o0"}, {0, 0, 1, large}, {1, 0, 0, "g1o0"}};
    if (order == GroupOrder::NewestFirst) {
      std::rotate(expected.begin(), expected.begin() + 2, expected.end());
    }

    publisher_->setFetchHandler(
        [expected](Fetch fetch, std::shared_ptr<FetchConsumer> fetchCallback)
            -> folly::coro::movable_task<Publisher::FetchResult> {
          FetchOk ok;
          ok.requestID = fetch.requestID;
          ok.groupOrder = fetch.groupOrder;
          ok.endOfTrack = 0;
          ok.endLocation = AbsoluteLocation{1, 0};

          auto handle = std::make_shared<TestFetchHandle>(ok);
          for (const auto& object : expected) {
            fetchCallback->object(
                object.group,
                object.subgroup,
                object.id,
                makePayload(object.payload));
          }
          fetchCallback->endOfFetch();

          co_return handle;
        });

    runTest(
        folly::coro::co_invoke(
            [this, order, expected]() -> folly::coro::movable_task<void> {
              co_await connectClient();

              auto callback = std::make_shared<TestStreamingCallback>();
              auto receiver = std::make_shared<StreamingObjectReceiver>(
                  StreamingObjectReceiver::FETCH, callback, order);
              Fetch fetch(
                  RequestID(0),
                  kIntegrationTestTrackName,
                  AbsoluteLocation{0, 0},
                  AbsoluteLocation{1, 0},
                  kDefaultPriority,
                  order);

              auto result = co_await client_->moqSession_->fetch(
                  std::move(fetch), receiver);
              EXPECT_FALSE(result.hasError());
              if (result.hasError()) {
                co_return;
              }

              co_await callback->waitForAllDataReceived();

              auto objects = callback->getObjects();
              EXPECT_EQ(objects.size(), expected.size());
              for (size_t i = 0; i < std::min(objects.size(), expected.size());
                   ++i) {
                EXPECT_EQ(objects[i].group, expected[i].group);
                EXPECT_EQ(objects[i].id, expected[i].id);
                EXPECT_EQ(objects[i].payload, expected[i].payload);
                EXPECT_TRUE(objects[i].endOfObject);
                EXPECT_FALSE(objects[i].endOfSubgroup);
                EXPECT_FALSE(objects[i].error.has_value());
                if (expected[i].payload.size() == kStreamingLargePayloadSize) {
                  EXPECT_GT(objects[i].chunks, 1u);
                }
              }
              EXPECT_TRUE(callback->getEndOfStreams().empty());
              EXPECT_TRUE(callback->getStreamErrors().empty());
            }));
  }

  void restartServerWithCertificate(
      const std::string& certPath,
      const std::string& keyPath,
      std::shared_ptr<fizz::CertificateVerifier> clientVerifier = nullptr) {
    server_->stop();
    server_.reset();
    server_ = std::make_shared<TestServer>(
        publisher_,
        subscriber_,
        /*rejectSetup=*/false,
        certPath,
        keyPath,
        serverOptions(),
        std::move(clientVerifier));
    server_->start(folly::SocketAddress("::", 0));
    server_->waitUntilInitialized();

    auto fds = server_->getAllListeningSocketFDs();
    ASSERT_FALSE(fds.empty());
    folly::SocketAddress boundAddr;
    boundAddr.setFromLocalAddress(folly::NetworkSocket::fromFd(fds[0]));
    serverPort_ = boundAddr.getPort();
  }

  std::shared_ptr<fizz::CertificateVerifier> useServerCertificate(
      const std::string& serverIdentity,
      bool trustServerIssuer,
      bool ipIdentity = false) {
    auto trustedCa = fizz::test::createCert(
        "Trusted Root CA",
        /*ca=*/true,
        /*issuer=*/nullptr,
        fizz::KeyType::P256);
    auto untrustedCa = fizz::test::createCert(
        "Untrusted Root CA",
        /*ca=*/true,
        /*issuer=*/nullptr,
        fizz::KeyType::P256);
    auto* serverCa = trustServerIssuer ? &trustedCa : &untrustedCa;
    auto leaf = fizz::test::createCert(
        {.cn = serverIdentity,
         .sans = ipIdentity ? std::vector<std::string>{}
                            : std::vector<std::string>{serverIdentity},
         .ipSans = ipIdentity ? std::vector<std::string>{serverIdentity}
                              : std::vector<std::string>{},
         .ca = false,
         .issuer = serverCa,
         .keyType = fizz::KeyType::P256});

    certificateDir_ = std::make_unique<folly::test::TemporaryDirectory>();
    auto caPath = (certificateDir_->path() / "ca.pem").string();
    auto leafCertPath = (certificateDir_->path() / "leaf.pem").string();
    auto leafKeyPath = (certificateDir_->path() / "leaf_key.pem").string();
    EXPECT_TRUE(
        folly::writeFile(
            folly::ssl::OpenSSLCertUtils::pemEncode(*trustedCa.cert),
            caPath.c_str()));
    EXPECT_TRUE(
        folly::writeFile(
            folly::ssl::OpenSSLCertUtils::pemEncode(*leaf.cert),
            leafCertPath.c_str()));
    EXPECT_TRUE(
        folly::writeFile(
            folly::ssl::OpenSSLKeyUtils::encodePrivateKeyAsPEM(leaf.key.get()),
            leafKeyPath.c_str()));

    restartServerWithCertificate(leafCertPath, leafKeyPath);
    std::unique_ptr<fizz::DefaultCertificateVerifier> verifier;
    fizz::Error err;
    EXPECT_EQ(
        fizz::DefaultCertificateVerifier::createFromCAFile(
            verifier, err, fizz::VerificationContext::Client, caPath.c_str()),
        fizz::Status::Success);
    return verifier;
  }

  // Restarts the server requiring a client certificate, and returns what
  // records the identities of those presented.
  std::shared_ptr<RecordingClientCertVerifier> requireClientCertificate() {
    auto verifier = std::make_shared<RecordingClientCertVerifier>();
    restartServerWithCertificate("", "", verifier);
    return verifier;
  }

  void presentClientCertificate(const std::string& identity) {
    auto [cert, key] = fizz::test::createCert(
        identity, /*ca=*/false, /*issuer=*/nullptr, fizz::KeyType::P256);
    std::vector<folly::ssl::X509UniquePtr> chain;
    chain.push_back(std::move(cert));
    std::unique_ptr<fizz::SelfCert> self;
    fizz::Error err;
    ASSERT_EQ(
        fizz::openssl::CertUtils::makeSelfCert(
            self, err, std::move(chain), std::move(key)),
        fizz::Status::Success);
    clientCertificates_ = std::make_shared<fizz::client::CertManager>();
    clientCertificates_->addCert(std::move(self));
  }

  std::shared_ptr<TestPublisher> publisher_;
  std::shared_ptr<TestSubscriber> subscriber_;
  std::shared_ptr<TestServer> server_;
  std::unique_ptr<MoQClient> client_;
  std::shared_ptr<fizz::client::CertManager> clientCertificates_;
  std::unique_ptr<folly::test::TemporaryDirectory> certificateDir_;
  uint16_t serverPort_{0};
  folly::ScopedEventBaseThread clientEvbThread_{"MoQIntegrationTestClient"};
};

TEST_P(MoQIntegrationTest, RejectsWrongTlsIdentity) {
  auto verifier =
      useServerCertificate("wrong.example.com", /*trustServerIssuer=*/true);

  runTest(
      folly::coro::co_invoke(
          [this, verifier = std::move(verifier)]() mutable
              -> folly::coro::movable_task<void> {
            auto result = co_await folly::coro::co_awaitTry(
                connectClientWithVerifier(std::move(verifier)));
            EXPECT_TRUE(result.hasException())
                << "a trusted certificate for the wrong host must be rejected";
          }));
}

TEST_P(MoQIntegrationTest, AcceptsMatchingTlsIdentity) {
  auto verifier = useServerCertificate("localhost", /*trustServerIssuer=*/true);

  runTest(
      folly::coro::co_invoke(
          [this, verifier = std::move(verifier)]() mutable
              -> folly::coro::movable_task<void> {
            co_await connectClientWithVerifier(std::move(verifier));
          }));
}

TEST_P(MoQIntegrationTest, RejectsUntrustedTlsCertificate) {
  auto verifier =
      useServerCertificate("localhost", /*trustServerIssuer=*/false);

  runTest(
      folly::coro::co_invoke(
          [this, verifier = std::move(verifier)]() mutable
              -> folly::coro::movable_task<void> {
            auto result = co_await folly::coro::co_awaitTry(
                connectClientWithVerifier(std::move(verifier)));
            EXPECT_TRUE(result.hasException());
          }));
}

TEST_P(MoQIntegrationTest, AcceptsMatchingIpTlsIdentity) {
  auto verifier = useServerCertificate(
      "127.0.0.1", /*trustServerIssuer=*/true, /*ipIdentity=*/true);

  runTest(
      folly::coro::co_invoke(
          [this, verifier = std::move(verifier)]() mutable
              -> folly::coro::movable_task<void> {
            co_await connectClientWithVerifier(
                std::move(verifier), "127.0.0.1");
          }));
}

TEST_P(MoQIntegrationTest, RejectsWrongIpTlsIdentity) {
  auto verifier = useServerCertificate(
      "127.0.0.2", /*trustServerIssuer=*/true, /*ipIdentity=*/true);

  runTest(
      folly::coro::co_invoke(
          [this, verifier = std::move(verifier)]() mutable
              -> folly::coro::movable_task<void> {
            auto result = co_await folly::coro::co_awaitTry(
                connectClientWithVerifier(std::move(verifier), "127.0.0.1"));
            EXPECT_TRUE(result.hasException());
          }));
}

// From draft 18 the server sends SERVER_SETUP before it has the client's
// certificate, so a client can complete setup before the server checks it.
// These tests therefore wait for the server's verdict rather than for setup.

TEST_P(MoQIntegrationTest, PresentsClientCertificateOverQuic) {
  const auto verifier = requireClientCertificate();
  presentClientCertificate("moq-test-client");

  runTest(
      folly::coro::co_invoke(
          [this, verifier]() -> folly::coro::movable_task<void> {
            co_await connectClient();
            co_await verifier->presented;
          }));

  EXPECT_EQ(
      *verifier->identities.rlock(),
      std::vector<std::string>{"moq-test-client"});
}

TEST_P(MoQIntegrationTest, PresentsClientCertificateOverWebTransport) {
  const auto verifier = requireClientCertificate();
  presentClientCertificate("moq-test-client");

  runTest(
      folly::coro::co_invoke(
          [this, verifier]() -> folly::coro::movable_task<void> {
            co_await connectClient(/*webTransport=*/true);
            co_await verifier->presented;
          }));

  EXPECT_EQ(
      *verifier->identities.rlock(),
      std::vector<std::string>{"moq-test-client"});
}

TEST_P(MoQIntegrationTest, ClosedWithoutARequiredClientCertificate) {
  const auto verifier = requireClientCertificate();

  runTest(folly::coro::co_invoke([this]() -> folly::coro::movable_task<void> {
    auto connected = co_await folly::coro::co_awaitTry(connectClient());
    if (connected.hasException()) {
      co_return;
    }
    folly::coro::Baton closed;
    folly::CancellationCallback onClose(
        client_->moqSession_->getCancelToken(), [&] { closed.post(); });
    co_await closed;
  }));

  EXPECT_TRUE(verifier->identities.rlock()->empty());
}

// ============================================================================
// Core Publish/Subscribe Flow Tests
// ============================================================================

TEST_P(MoQIntegrationTest, TransportReady_DirectQuic) {
  runTest(folly::coro::co_invoke([this]() -> folly::coro::movable_task<void> {
    co_await connectClient();
    EXPECT_EQ(server_->transportReadyPaths.rlock()->size(), 1);
  }));
}

TEST_P(MoQIntegrationTest, TransportReady_WebTransport) {
  runTest(folly::coro::co_invoke([this]() -> folly::coro::movable_task<void> {
    co_await connectClient(true);
    const std::vector<std::string> expectedPaths{kTestEndpoint};
    EXPECT_EQ(server_->transportReadyPaths.copy(), expectedPaths);
    auto callback = co_await subscribeAndReceive();
    if (callback) {
      co_await callback->waitForObjects(kDefaultObjectCount);
    }
  }));
}

TEST_P(MoQIntegrationTest, TransportReady_WebTransportSessionsShareObservers) {
  runTest(folly::coro::co_invoke([this]() -> folly::coro::movable_task<void> {
    ConnectResponseHandler first;
    ConnectResponseHandler second;
    auto* session = co_await connectH3();
    SCOPE_EXIT {
      session->dropConnection();
    };

    std::vector<std::string> wtProtocols;
    if (auto alpn = getAlpnFromVersion(GetParam())) {
      wtProtocols.push_back(*alpn);
    }
    auto firstStatus =
        co_await sendWebTransportConnect(session, first, wtProtocols);
    auto secondStatus =
        co_await sendWebTransportConnect(session, second, wtProtocols);

    EXPECT_EQ(firstStatus, 200);
    EXPECT_EQ(secondStatus, 200);
    const std::vector<std::string> expectedPaths{kTestEndpoint, kTestEndpoint};
    EXPECT_EQ(server_->transportReadyPaths.copy(), expectedPaths);
    EXPECT_EQ(server_->observersAdded.load(), 1);
  }));
}

TEST_P(MoQIntegrationTest, TransportReady_RejectedWebTransportConnect) {
  runTest(folly::coro::co_invoke([this]() -> folly::coro::movable_task<void> {
    ConnectResponseHandler handler;
    auto* session = co_await connectH3();
    SCOPE_EXIT {
      session->dropConnection();
    };

    auto status =
        co_await sendWebTransportConnect(session, handler, {"moqt-unknown"});

    EXPECT_EQ(status, 400);
    EXPECT_TRUE(server_->transportReadyPaths.rlock()->empty());
  }));
}

TEST_P(MoQIntegrationTest, PublishAndSubscribe_BasicDataFlow) {
  runTest(folly::coro::co_invoke([this]() -> folly::coro::movable_task<void> {
    co_await connectClient();

    auto callback = co_await subscribeAndReceive();
    if (!callback) {
      co_return;
    }

    co_await callback->waitForObjects(kDefaultObjectCount);

    auto objects = callback->getObjects();
    EXPECT_EQ(objects.size(), kDefaultObjectCount);
    for (size_t i = 0; i < std::min(objects.size(), kDefaultObjectCount); ++i) {
      EXPECT_EQ(objects[i].group, 0u);
      EXPECT_EQ(objects[i].subgroup, 0u);
      EXPECT_EQ(objects[i].id, i);
      EXPECT_EQ(objects[i].payload, kTestPayload + std::to_string(i));
    }
  }));
}

TEST_P(MoQIntegrationTest, PublishAndSubscribe_MultipleGroups) {
  publisher_->setSubscribeHandler(
      [](SubscribeRequest sub, std::shared_ptr<TrackConsumer> callback)
          -> folly::coro::movable_task<Publisher::SubscribeResult> {
        co_return co_await acceptAndSendDelayed(
            std::move(sub),
            std::move(callback),
            [](std::shared_ptr<TrackConsumer> cb, RequestID reqID) {
              for (uint64_t g = 0; g < kDefaultObjectCount; ++g) {
                auto sgResult = cb->beginSubgroup(g, 0, kDefaultPriority);
                if (sgResult.hasError()) {
                  return;
                }
                auto sg = sgResult.value();
                sg->object(0, makePayload("group" + std::to_string(g)));
                sg->endOfGroup(1);
              }

              sendPublishDone(cb, reqID);
            });
      });

  runTest(folly::coro::co_invoke([this]() -> folly::coro::movable_task<void> {
    co_await connectClient();

    auto callback = co_await subscribeAndReceive();
    if (!callback) {
      co_return;
    }

    co_await callback->waitForObjects(kDefaultObjectCount);

    auto objects = callback->getObjects();
    EXPECT_EQ(objects.size(), kDefaultObjectCount);
    // QUIC streams may arrive in any order, so check all groups
    // are present without assuming order
    std::set<uint64_t> groups;
    std::map<uint64_t, std::string> payloadByGroup;
    for (const auto& obj : objects) {
      groups.insert(obj.group);
      payloadByGroup[obj.group] = obj.payload;
    }
    EXPECT_EQ(groups.size(), kDefaultObjectCount);
    for (uint64_t g = 0; g < kDefaultObjectCount; ++g) {
      EXPECT_TRUE(groups.count(g)) << "Missing group " << g;
      EXPECT_EQ(payloadByGroup[g], "group" + std::to_string(g));
    }
  }));
}

TEST_P(MoQIntegrationTest, PublishAndSubscribe_MultipleSubgroups) {
  publisher_->setSubscribeHandler(
      [](SubscribeRequest sub, std::shared_ptr<TrackConsumer> callback)
          -> folly::coro::movable_task<Publisher::SubscribeResult> {
        co_return co_await acceptAndSendDelayed(
            std::move(sub),
            std::move(callback),
            [](std::shared_ptr<TrackConsumer> cb, RequestID reqID) {
              for (uint64_t sg = 0; sg < 2; ++sg) {
                auto sgResult = cb->beginSubgroup(0, sg, kDefaultPriority);
                if (sgResult.hasError()) {
                  return;
                }
                auto sgConsumer = sgResult.value();
                sgConsumer->object(0, makePayload("sg" + std::to_string(sg)));
                sgConsumer->endOfSubgroup();
              }

              sendPublishDone(cb, reqID);
            });
      });

  runTest(folly::coro::co_invoke([this]() -> folly::coro::movable_task<void> {
    co_await connectClient();

    auto callback = co_await subscribeAndReceive();
    if (!callback) {
      co_return;
    }

    co_await callback->waitForObjects(2);

    auto objects = callback->getObjects();
    EXPECT_EQ(objects.size(), 2u);
    // QUIC streams may arrive in any order
    std::map<uint64_t, std::string> payloadBySg;
    for (const auto& obj : objects) {
      payloadBySg[obj.subgroup] = obj.payload;
    }
    EXPECT_EQ(payloadBySg.size(), 2u);
    EXPECT_EQ(payloadBySg[0], "sg0");
    EXPECT_EQ(payloadBySg[1], "sg1");
  }));
}

TEST_P(MoQIntegrationTest, PublishAndSubscribe_PublishDone) {
  runTest(folly::coro::co_invoke([this]() -> folly::coro::movable_task<void> {
    co_await connectClient();

    auto callback = co_await subscribeAndReceive();
    if (!callback) {
      co_return;
    }

    co_await callback->waitForObjects(kDefaultObjectCount);
    co_await callback->waitForPublishDone();

    auto pubDone = callback->getPublishDone();
    EXPECT_TRUE(pubDone.has_value());
    if (pubDone) {
      EXPECT_EQ(pubDone->statusCode, PublishDoneStatusCode::TRACK_ENDED);
    }
  }));
}

TEST_P(MoQIntegrationTest, PublishAndSubscribe_Datagram) {
  publisher_->setSubscribeHandler(
      [](SubscribeRequest sub, std::shared_ptr<TrackConsumer> callback)
          -> folly::coro::movable_task<Publisher::SubscribeResult> {
        co_return co_await acceptAndSendDelayed(
            std::move(sub),
            std::move(callback),
            [](std::shared_ptr<TrackConsumer> cb, RequestID reqID) {
              ObjectHeader header(0, 0, 0, kDefaultPriority);
              cb->datagram(header, makePayload("datagram-payload"));

              sendPublishDone(cb, reqID);
            });
      });

  runTest(folly::coro::co_invoke([this]() -> folly::coro::movable_task<void> {
    co_await connectClient();

    auto callback = co_await subscribeAndReceive();
    if (!callback) {
      co_return;
    }

    co_await callback->waitForObjects(1);

    auto objects = callback->getObjects();
    EXPECT_GE(objects.size(), 1u);
    if (!objects.empty()) {
      EXPECT_EQ(objects[0].group, 0u);
      EXPECT_EQ(objects[0].subgroup, 0u);
      EXPECT_EQ(objects[0].id, 0u);
      EXPECT_EQ(objects[0].payload, "datagram-payload");
    }
  }));
}

// Verify that omitting `.forward` (relying on the struct default of false)
// causes beginSubgroup() to fail — callers must always set forward=true.
TEST_P(MoQIntegrationTest, ClientPublish_ForwardDefaultBreaksSubgroup) {
  runTest(folly::coro::co_invoke([this]() -> folly::coro::movable_task<void> {
    co_await connectClient();

    PublishRequest publishRequest{.fullTrackName = kIntegrationTestTrackName};
    // forward defaults to false in the struct definition

    auto subHandle = makeClientPublishHandle();

    auto publishResult =
        client_->moqSession_->publish(publishRequest, subHandle);
    EXPECT_FALSE(publishResult.hasError());
    if (publishResult.hasError()) {
      co_return;
    }

    auto trackConsumer = publishResult.value().consumer;
    auto sgResult = trackConsumer->beginSubgroup(0, 0, kDefaultPriority);
    // With forward=false, beginSubgroup must fail
    EXPECT_TRUE(sgResult.hasError())
        << "beginSubgroup should fail when forward=false";
  }));
}

// Verify that the full client publish flow works when forward is explicitly
// set to true.
TEST_P(MoQIntegrationTest, ClientPublish_BasicDataFlow) {
  runTest(folly::coro::co_invoke([this]() -> folly::coro::movable_task<void> {
    co_await connectClient();

    // forward must be explicitly set to true for beginSubgroup() to succeed.
    // See ClientPublish_ForwardDefaultBreaksSubgroup for the negative test.
    PublishRequest publishRequest{
        .fullTrackName = kIntegrationTestTrackName, .forward = true};

    auto subHandle = makeClientPublishHandle();

    auto publishResult =
        client_->moqSession_->publish(publishRequest, subHandle);
    EXPECT_FALSE(publishResult.hasError())
        << "Publish failed: " << publishResult.error().reasonPhrase;
    if (publishResult.hasError()) {
      co_return;
    }

    auto trackConsumer = publishResult.value().consumer;

    // With forward=false, beginSubgroup() returns an error.
    auto sgResult = trackConsumer->beginSubgroup(0, 0, kDefaultPriority);
    EXPECT_FALSE(sgResult.hasError())
        << "beginSubgroup failed — PublishRequest.forward may be false";
    if (sgResult.hasError()) {
      co_return;
    }

    auto sg = sgResult.value();

    for (uint64_t i = 0; i < kDefaultObjectCount; ++i) {
      auto payload = makePayload(kTestPayload + std::to_string(i));
      auto objResult = sg->object(i, std::move(payload));
      EXPECT_FALSE(objResult.hasError());
    }
    sg->endOfSubgroup();

    // Wait for PublishOk from server
    auto publishOk = co_await std::move(publishResult.value().reply);
    EXPECT_FALSE(publishOk.hasError());
    if (!publishOk.hasError()) {
      EXPECT_TRUE(publishOk.value().forward);
    }

    // Verify server received the data
    auto receiverCallback = subscriber_->getReceiverCallback();
    EXPECT_NE(receiverCallback, nullptr);
    if (!receiverCallback) {
      co_return;
    }

    co_await receiverCallback->waitForObjects(kDefaultObjectCount);
    auto objects = receiverCallback->getObjects();
    EXPECT_EQ(objects.size(), kDefaultObjectCount);
    for (size_t i = 0; i < std::min(objects.size(), kDefaultObjectCount); ++i) {
      EXPECT_EQ(objects[i].id, i);
      EXPECT_EQ(objects[i].payload, kTestPayload + std::to_string(i));
    }
  }));
}

// ============================================================================
// Fetch Tests
// ============================================================================

TEST_P(MoQIntegrationTest, Fetch_BasicDataFlow) {
  runTest(folly::coro::co_invoke([this]() -> folly::coro::movable_task<void> {
    co_await connectClient();

    auto callback = std::make_shared<TestObjectCallback>();
    auto receiver =
        std::make_shared<ObjectReceiver>(ObjectReceiver::FETCH, callback);

    Fetch fetch(
        RequestID(0),
        kIntegrationTestTrackName,
        AbsoluteLocation{0, 0},
        AbsoluteLocation{0, kDefaultObjectCount},
        kDefaultPriority,
        GroupOrder::OldestFirst);

    auto result =
        co_await client_->moqSession_->fetch(std::move(fetch), receiver);
    EXPECT_FALSE(result.hasError());
    if (result.hasError()) {
      co_return;
    }

    co_await callback->waitForObjects(kDefaultObjectCount);

    auto objects = callback->getObjects();
    EXPECT_EQ(objects.size(), kDefaultObjectCount);
    for (size_t i = 0; i < std::min(objects.size(), kDefaultObjectCount); ++i) {
      EXPECT_EQ(objects[i].id, i);
      EXPECT_EQ(objects[i].payload, kTestPayload + std::to_string(i));
    }
  }));
}

TEST_P(MoQIntegrationTest, Fetch_EmptyResult) {
  publisher_->setFetchHandler(
      [](Fetch fetch, std::shared_ptr<FetchConsumer> fetchCallback)
          -> folly::coro::movable_task<Publisher::FetchResult> {
        FetchOk ok;
        ok.requestID = fetch.requestID;
        ok.groupOrder = GroupOrder::OldestFirst;
        ok.endOfTrack = 0;
        ok.endLocation = AbsoluteLocation{0, 0};

        auto handle = std::make_shared<TestFetchHandle>(ok);
        fetchCallback->endOfFetch();

        co_return handle;
      });

  runTest(folly::coro::co_invoke([this]() -> folly::coro::movable_task<void> {
    co_await connectClient();

    auto callback = std::make_shared<TestObjectCallback>();
    auto receiver =
        std::make_shared<ObjectReceiver>(ObjectReceiver::FETCH, callback);

    Fetch fetch(
        RequestID(0),
        kIntegrationTestTrackName,
        AbsoluteLocation{0, 0},
        AbsoluteLocation{0, 0},
        kDefaultPriority,
        GroupOrder::OldestFirst);

    auto result =
        co_await client_->moqSession_->fetch(std::move(fetch), receiver);
    EXPECT_FALSE(result.hasError());
    if (result.hasError()) {
      co_return;
    }

    co_await callback->waitForAllDataReceived();
    EXPECT_TRUE(callback->isAllDataReceived());
    EXPECT_EQ(callback->getObjects().size(), 0u);
  }));
}

// The session stays usable after a FETCH completes. Up to draft 16 the FETCH
// reply shares the control stream, which WebTransport loses on an empty write.
TEST_P(MoQIntegrationTest, Fetch_WebTransportSessionOutlivesCompletedFetch) {
  publisher_->setFetchHandler(
      [](Fetch fetch, std::shared_ptr<FetchConsumer> fetchCallback)
          -> folly::coro::movable_task<Publisher::FetchResult> {
        FetchOk ok;
        ok.requestID = fetch.requestID;
        ok.groupOrder = GroupOrder::OldestFirst;
        ok.endOfTrack = 0;
        ok.endLocation = AbsoluteLocation{0, 0};
        auto handle = std::make_shared<TestFetchHandle>(ok);
        // The fetch ends after FETCH_OK has gone out on its own.
        folly::EventBaseManager::get()->getEventBase()->runAfterDelay(
            [fetchCallback = std::move(fetchCallback)]() {
              fetchCallback->object(0, 0, 0, makePayload(kTestPayload));
              fetchCallback->endOfFetch();
            },
            50);
        co_return handle;
      });

  runTest(folly::coro::co_invoke([this]() -> folly::coro::movable_task<void> {
    co_await connectClient(/*webTransport=*/true);

    auto fetchCallback = std::make_shared<TestObjectCallback>();
    auto receiver =
        std::make_shared<ObjectReceiver>(ObjectReceiver::FETCH, fetchCallback);
    Fetch fetch(
        RequestID(0),
        kIntegrationTestTrackName,
        AbsoluteLocation{0, 0},
        AbsoluteLocation{0, 1},
        kDefaultPriority,
        GroupOrder::OldestFirst);
    auto result =
        co_await client_->moqSession_->fetch(std::move(fetch), receiver);
    EXPECT_FALSE(result.hasError());
    if (result.hasError()) {
      co_return;
    }
    co_await fetchCallback->waitForAllDataReceived();
    EXPECT_EQ(fetchCallback->getObjects().size(), 1u);

    auto callback = co_await subscribeAndReceive();
    if (!callback) {
      co_return;
    }
    co_await callback->waitForObjects(kDefaultObjectCount);
    EXPECT_EQ(callback->getObjects().size(), kDefaultObjectCount);
  }));
}

// ============================================================================
// Session Setup Tests
// ============================================================================

TEST_P(MoQIntegrationTest, SessionSetup_ConnectAndDisconnect) {
  runTest(folly::coro::co_invoke([this]() -> folly::coro::movable_task<void> {
    co_await connectClient();
    EXPECT_NE(client_->moqSession_, nullptr);
    EXPECT_TRUE(
        isSupportedVersion(client_->moqSession_->getNegotiatedVersion()));

    // Verify data actually flows over the connection before closing
    auto callback = co_await subscribeAndReceive();
    if (!callback) {
      co_return;
    }
    co_await callback->waitForObjects(kDefaultObjectCount);
    EXPECT_EQ(callback->getObjects().size(), kDefaultObjectCount);

    client_->moqSession_->close(SessionCloseErrorCode::NO_ERROR);
  }));
}

using MoQProductionVersionTest = MoQIntegrationTest;

INSTANTIATE_TEST_SUITE_P(
    MoQProductionVersionTest,
    MoQProductionVersionTest,
    testing::ValuesIn(kSupportedVersions),
    [](const testing::TestParamInfo<uint64_t>& info) {
      return "Draft" + std::to_string(getDraftMajorVersion(info.param));
    });

TEST_P(MoQProductionVersionTest, SessionSetup_VersionNegotiation) {
  runTest(folly::coro::co_invoke([this]() -> folly::coro::movable_task<void> {
    co_await connectClient();
    EXPECT_TRUE(
        isSupportedVersion(client_->moqSession_->getNegotiatedVersion()));

    // Verify the negotiated version actually works for data exchange
    auto callback = co_await subscribeAndReceive();
    if (!callback) {
      co_return;
    }
    co_await callback->waitForObjects(kDefaultObjectCount);
    EXPECT_EQ(callback->getObjects().size(), kDefaultObjectCount);
  }));
}

TEST_P(MoQIntegrationTest, PublishAndSubscribe_EndOfGroup) {
  publisher_->setSubscribeHandler(
      [](SubscribeRequest sub, std::shared_ptr<TrackConsumer> callback)
          -> folly::coro::movable_task<Publisher::SubscribeResult> {
        co_return co_await acceptAndSendDelayed(
            std::move(sub),
            std::move(callback),
            [](std::shared_ptr<TrackConsumer> cb, RequestID reqID) {
              auto sgResult = cb->beginSubgroup(0, 0, kDefaultPriority);
              if (sgResult.hasError()) {
                return;
              }
              auto sg = sgResult.value();
              sg->object(0, makePayload("obj-before-eog"));
              sg->endOfGroup(1);

              sendPublishDone(cb, reqID);
            });
      });

  runTest(folly::coro::co_invoke([this]() -> folly::coro::movable_task<void> {
    co_await connectClient();

    auto callback = co_await subscribeAndReceive();
    if (!callback) {
      co_return;
    }

    co_await callback->waitForObjects(1);
    auto objects = callback->getObjects();
    EXPECT_EQ(objects.size(), 1u);
    if (!objects.empty()) {
      EXPECT_EQ(objects[0].payload, "obj-before-eog");
    }

    co_await callback->waitForObjectStatus();
    auto status = callback->getLastObjectStatus();
    EXPECT_TRUE(status.has_value());
    if (status) {
      EXPECT_EQ(*status, ObjectStatus::END_OF_GROUP);
    }
  }));
}

// ============================================================================
// Error Handling Tests
// ============================================================================

TEST_P(MoQIntegrationTest, Subscribe_ServerRejects) {
  publisher_->setSubscribeHandler(
      [](SubscribeRequest sub, std::shared_ptr<TrackConsumer> /*callback*/)
          -> folly::coro::movable_task<Publisher::SubscribeResult> {
        SubscribeError error;
        error.requestID = sub.requestID;
        error.errorCode = SubscribeErrorCode::NOT_SUPPORTED;
        error.reasonPhrase = "rejected for testing";
        co_return folly::makeUnexpected(error);
      });

  runTest(folly::coro::co_invoke([this]() -> folly::coro::movable_task<void> {
    co_await connectClient();

    auto callback = std::make_shared<TestObjectCallback>();
    auto receiver =
        std::make_shared<ObjectReceiver>(ObjectReceiver::SUBSCRIBE, callback);

    auto result =
        co_await client_->moqSession_->subscribe(makeSubscribe(), receiver);
    EXPECT_TRUE(result.hasError());
    if (result.hasError()) {
      EXPECT_EQ(result.error().errorCode, SubscribeErrorCode::NOT_SUPPORTED);
      EXPECT_EQ(result.error().reasonPhrase, "rejected for testing");
    }
  }));
}

TEST_P(MoQIntegrationTest, Fetch_ServerRejects) {
  publisher_->setFetchHandler(
      [](Fetch fetch, std::shared_ptr<FetchConsumer> /*callback*/)
          -> folly::coro::movable_task<Publisher::FetchResult> {
        FetchError error;
        error.requestID = fetch.requestID;
        error.errorCode = FetchErrorCode::NOT_SUPPORTED;
        error.reasonPhrase = "fetch rejected";
        co_return folly::makeUnexpected(error);
      });

  runTest(folly::coro::co_invoke([this]() -> folly::coro::movable_task<void> {
    co_await connectClient();

    auto callback = std::make_shared<TestObjectCallback>();
    auto receiver =
        std::make_shared<ObjectReceiver>(ObjectReceiver::FETCH, callback);

    Fetch fetch(
        RequestID(0),
        kIntegrationTestTrackName,
        AbsoluteLocation{0, 0},
        AbsoluteLocation{0, kDefaultObjectCount},
        kDefaultPriority,
        GroupOrder::OldestFirst);

    auto result =
        co_await client_->moqSession_->fetch(std::move(fetch), receiver);
    EXPECT_TRUE(result.hasError());
    if (result.hasError()) {
      EXPECT_EQ(result.error().errorCode, FetchErrorCode::NOT_SUPPORTED);
    }
  }));
}

TEST_P(MoQProductionVersionTest, SessionSetup_ServerRejectsClient) {
  // Stop the normal server and start a rejecting one.
  // Note: server setup runs outside runTest() so it lacks the 10s timeout,
  // but local server init is fast and deterministic.
  server_->stop();
  server_.reset();

  server_ = std::make_shared<TestServer>(
      publisher_, subscriber_, /*rejectSetup=*/true);
  server_->start(folly::SocketAddress("::", 0));
  server_->waitUntilInitialized();

  auto fds = server_->getAllListeningSocketFDs();
  ASSERT_FALSE(fds.empty());
  folly::SocketAddress boundAddr;
  boundAddr.setFromLocalAddress(folly::NetworkSocket::fromFd(fds[0]));
  serverPort_ = boundAddr.getPort();

  const bool uniControl = useUniControlStreams(GetParam());
  runTest(
      folly::coro::co_invoke(
          [this, uniControl]() -> folly::coro::movable_task<void> {
            auto res = co_await folly::coro::co_awaitTry(connectClient());
            if (!uniControl) {
              // Pre-draft-18: the server validates CLIENT_SETUP before replying
              // with SERVER_SETUP, so a rejection fails the client's setup
              // directly.
              EXPECT_TRUE(res.hasException())
                  << "Expected setupMoQSession to fail when server rejects setup";
              co_return;
            }
            // Draft 18+: the server sends SERVER_SETUP proactively, before it
            // has validated CLIENT_SETUP, so setup completes successfully. The
            // rejection instead surfaces as the session being closed shortly
            // after with VERSION_NEGOTIATION_FAILED.
            EXPECT_FALSE(res.hasException())
                << "Draft 18+ sends SERVER_SETUP first, so setup should complete";
            auto session = client_->moqSession_;
            EXPECT_NE(session, nullptr);
            if (!session) {
              co_return;
            }

            struct CloseObserver : public MoQSession::MoQSessionCloseCallback {
              folly::coro::Baton baton;
              folly::Optional<uint32_t> wtError;
              bool fired{false};
              void onMoQSessionClosed(
                  SessionCloseErrorCode,
                  folly::Optional<uint32_t> wt) override {
                fired = true;
                wtError = wt;
                baton.post();
              }
            } observer;
            session->setSessionCloseCallback(&observer);
            // If the close already arrived before we registered, isClosed() is
            // already set; otherwise wait for it (bounded by runTest's
            // timeout).
            if (!session->isClosed()) {
              co_await observer.baton;
            }
            session->setSessionCloseCallback(nullptr);
            EXPECT_TRUE(session->isClosed())
                << "Expected session to close after server rejected setup";
            if (observer.fired) {
              EXPECT_EQ(
                  observer.wtError,
                  folly::Optional<uint32_t>(folly::to_underlying(
                      SessionCloseErrorCode::VERSION_NEGOTIATION_FAILED)));
            }
          }));
}

// A WebTransport CONNECT that negotiates no MoQT protocol is refused with a
// 400 instead of creating a session with no version, and the server keeps
// serving well-formed clients.
TEST_P(MoQProductionVersionTest, WebTransport_NoMoqtProtocolRejected) {
  runTest(folly::coro::co_invoke([this]() -> folly::coro::movable_task<void> {
    auto exec =
        std::make_shared<MoQFollyExecutorImpl>(clientEvbThread_.getEventBase());
    auto wtClient = std::make_unique<MoQWebTransportClient>(
        exec,
        proxygen::URL(
            fmt::format("https://localhost:{}{}", serverPort_, kTestEndpoint)),
        std::make_shared<InsecureVerifierDangerousDoNotUseInProduction>());
    auto res = co_await folly::coro::co_awaitTry(wtClient->setupMoQSession(
        5s, 5s, nullptr, nullptr, quic::TransportSettings(), {"h3"}));
    EXPECT_TRUE(res.hasException());
    if (res.hasException()) {
      EXPECT_NE(
          res.exception().what().toStdString().find("400"), std::string::npos)
          << res.exception().what();
    }
    EXPECT_EQ(wtClient->moqSession_, nullptr);
    EXPECT_EQ(server_->sessionsCreated.load(), 0);

    {
      ConnectResponseHandler handler;
      auto* h3Session = co_await connectH3();
      SCOPE_EXIT {
        h3Session->dropConnection();
      };
      auto status = co_await sendWebTransportConnect(h3Session, handler);
      EXPECT_EQ(status, 400);
      EXPECT_EQ(server_->sessionsCreated.load(), 0);
    }

    co_await connectClient();
    EXPECT_TRUE(
        isSupportedVersion(client_->moqSession_->getNegotiatedVersion()));
    EXPECT_EQ(server_->sessionsCreated.load(), 1);
  }));
}

// ============================================================================
// Bidirectional and Scale Tests
// ============================================================================

// Concurrent subscribe (server→client) and publish (client→server) on the
// same session. Both directions are initiated before either is awaited to
// ensure they overlap on the transport.
TEST_P(MoQIntegrationTest, BidirectionalFlow) {
  runTest(folly::coro::co_invoke([this]() -> folly::coro::movable_task<void> {
    co_await connectClient();

    // Initiate Direction 1: Subscribe (server sends data to client)
    auto subCallback = std::make_shared<TestObjectCallback>();
    auto receiver = std::make_shared<ObjectReceiver>(
        ObjectReceiver::SUBSCRIBE, subCallback);
    auto subResult =
        co_await client_->moqSession_->subscribe(makeSubscribe(), receiver);
    EXPECT_FALSE(subResult.hasError());
    if (subResult.hasError()) {
      co_return;
    }

    // Initiate Direction 2: Publish (client sends data to server)
    PublishRequest publishRequest{
        .fullTrackName = kSecondTrackName, .forward = true};
    auto subHandle = makeClientPublishHandle();

    auto publishResult =
        client_->moqSession_->publish(publishRequest, subHandle);
    EXPECT_FALSE(publishResult.hasError());
    if (publishResult.hasError()) {
      co_return;
    }

    // Wait for server to accept the publish before sending data
    auto publishOk = co_await std::move(publishResult.value().reply);
    EXPECT_FALSE(publishOk.hasError());
    if (publishOk.hasError()) {
      co_return;
    }

    // Now send client→server data while server→client is already in flight
    auto trackConsumer = publishResult.value().consumer;
    auto sgResult = trackConsumer->beginSubgroup(0, 0, kDefaultPriority);
    EXPECT_FALSE(sgResult.hasError());
    if (sgResult.hasError()) {
      co_return;
    }

    auto sg = sgResult.value();
    for (uint64_t i = 0; i < kDefaultObjectCount; ++i) {
      sg->object(i, makePayload("pub" + std::to_string(i)));
    }
    sg->endOfSubgroup();

    // Verify both directions delivered data correctly
    co_await subCallback->waitForObjects(kDefaultObjectCount);
    auto subObjects = subCallback->getObjects();
    EXPECT_EQ(subObjects.size(), kDefaultObjectCount);
    for (size_t i = 0; i < std::min(subObjects.size(), kDefaultObjectCount);
         ++i) {
      EXPECT_EQ(subObjects[i].id, i);
      EXPECT_EQ(subObjects[i].payload, kTestPayload + std::to_string(i));
    }

    auto receiverCallback = subscriber_->getReceiverCallback();
    EXPECT_NE(receiverCallback, nullptr);
    if (!receiverCallback) {
      co_return;
    }
    co_await receiverCallback->waitForObjects(kDefaultObjectCount);
    auto pubObjects = receiverCallback->getObjects();
    EXPECT_EQ(pubObjects.size(), kDefaultObjectCount);
    for (size_t i = 0; i < std::min(pubObjects.size(), kDefaultObjectCount);
         ++i) {
      EXPECT_EQ(pubObjects[i].id, i);
      EXPECT_EQ(pubObjects[i].payload, "pub" + std::to_string(i));
    }
  }));
}

// Many objects that exercise flow control. Default flow control windows
// are 1MB; sending 2048 × 1KB = 2MB total pushes past the window.
TEST_P(MoQIntegrationTest, PublishAndSubscribe_ManyObjects) {
  const size_t kPayloadSize = 1024; // 1KB per object (fits in single frame)
  const size_t kObjectCount = 2048; // 2MB total > 1MB window

  publisher_->setSubscribeHandler(
      [](SubscribeRequest sub, std::shared_ptr<TrackConsumer> callback)
          -> folly::coro::movable_task<Publisher::SubscribeResult> {
        co_return co_await acceptAndSendDelayed(
            std::move(sub),
            std::move(callback),
            [](std::shared_ptr<TrackConsumer> cb, RequestID reqID) {
              auto sgResult = cb->beginSubgroup(0, 0, kDefaultPriority);
              if (sgResult.hasError()) {
                return;
              }
              auto sg = sgResult.value();
              for (uint64_t i = 0; i < kObjectCount; ++i) {
                std::string payload(kPayloadSize, 'A' + (char)(i % 26));
                sg->object(i, makePayload(payload));
              }
              sg->endOfSubgroup();

              sendPublishDone(cb, reqID);
            });
      });

  runTest(
      folly::coro::co_invoke(
          [this,
           kPayloadSize,
           kObjectCount]() -> folly::coro::movable_task<void> {
            co_await connectClient();

            auto callback = co_await subscribeAndReceive();
            if (!callback) {
              co_return;
            }

            co_await callback->waitForObjects(kObjectCount);
            auto objects = callback->getObjects();
            EXPECT_EQ(objects.size(), kObjectCount);
            for (size_t i = 0; i < std::min(objects.size(), kObjectCount);
                 ++i) {
              EXPECT_EQ(objects[i].payload.size(), kPayloadSize);
              char expected = 'A' + (char)(i % 26);
              EXPECT_EQ(objects[i].payload.front(), expected);
              EXPECT_EQ(objects[i].payload.back(), expected);
            }
          }));
}

// Large objects that span multiple QUIC frames exercise the
// beginObject()/objectPayload() chunked delivery path in ObjectReceiver,
// which is distinct from the single-frame object() path.
TEST_P(MoQIntegrationTest, PublishAndSubscribe_LargePayload) {
  const size_t kLargePayloadSize = 512 * 1024; // 512KB per object
  const size_t kLargeObjectCount = 4;          // 2MB total

  publisher_->setSubscribeHandler(
      [](SubscribeRequest sub, std::shared_ptr<TrackConsumer> callback)
          -> folly::coro::movable_task<Publisher::SubscribeResult> {
        co_return co_await acceptAndSendDelayed(
            std::move(sub),
            std::move(callback),
            [](std::shared_ptr<TrackConsumer> cb, RequestID reqID) {
              auto sgResult = cb->beginSubgroup(0, 0, kDefaultPriority);
              if (sgResult.hasError()) {
                return;
              }
              auto sg = sgResult.value();
              for (uint64_t i = 0; i < kLargeObjectCount; ++i) {
                std::string payload(kLargePayloadSize, 'A' + (char)(i % 26));
                sg->object(i, makePayload(payload));
              }
              sg->endOfSubgroup();

              sendPublishDone(cb, reqID);
            });
      });

  runTest(
      folly::coro::co_invoke(
          [this,
           kLargePayloadSize,
           kLargeObjectCount]() -> folly::coro::movable_task<void> {
            co_await connectClient();

            auto callback = co_await subscribeAndReceive();
            if (!callback) {
              co_return;
            }

            co_await callback->waitForObjects(kLargeObjectCount);
            auto objects = callback->getObjects();
            EXPECT_EQ(objects.size(), kLargeObjectCount);
            for (size_t i = 0; i < std::min(objects.size(), kLargeObjectCount);
                 ++i) {
              EXPECT_EQ(objects[i].payload.size(), kLargePayloadSize);
              char expected = 'A' + (char)(i % 26);
              EXPECT_EQ(objects[i].payload.front(), expected);
              EXPECT_EQ(objects[i].payload.back(), expected);
            }
          }));
}

// Multiple tracks on one session. Verifies track routing doesn't mix up
// data between tracks (e.g., trackAlias collisions).
TEST_P(MoQIntegrationTest, PublishAndSubscribe_MultipleTracks) {
  publisher_->setSubscribeHandler(
      [](SubscribeRequest sub, std::shared_ptr<TrackConsumer> callback)
          -> folly::coro::movable_task<Publisher::SubscribeResult> {
        auto trackName = sub.fullTrackName.trackName;
        co_return co_await acceptAndSendDelayed(
            std::move(sub),
            std::move(callback),
            [trackName](std::shared_ptr<TrackConsumer> cb, RequestID reqID) {
              auto sgResult = cb->beginSubgroup(0, 0, kDefaultPriority);
              if (sgResult.hasError()) {
                return;
              }
              auto sg = sgResult.value();
              // Tag each object with the track name so we can verify routing
              sg->object(0, makePayload("track:" + trackName));
              sg->endOfSubgroup();

              sendPublishDone(cb, reqID);
            });
      });

  runTest(folly::coro::co_invoke([this]() -> folly::coro::movable_task<void> {
    co_await connectClient();

    // Subscribe to track 1
    auto callback1 = std::make_shared<TestObjectCallback>();
    auto receiver1 =
        std::make_shared<ObjectReceiver>(ObjectReceiver::SUBSCRIBE, callback1);
    auto result1 =
        co_await client_->moqSession_->subscribe(makeSubscribe(), receiver1);
    EXPECT_FALSE(result1.hasError());
    if (result1.hasError()) {
      co_return;
    }

    // Subscribe to track 2
    auto callback2 = std::make_shared<TestObjectCallback>();
    auto receiver2 =
        std::make_shared<ObjectReceiver>(ObjectReceiver::SUBSCRIBE, callback2);
    SubscribeRequest sub2 = makeSubscribe();
    sub2.fullTrackName = kSecondTrackName;
    auto result2 =
        co_await client_->moqSession_->subscribe(std::move(sub2), receiver2);
    EXPECT_FALSE(result2.hasError());
    if (result2.hasError()) {
      co_return;
    }

    // Wait for both tracks to deliver
    co_await callback1->waitForObjects(1);
    co_await callback2->waitForObjects(1);

    auto objects1 = callback1->getObjects();
    auto objects2 = callback2->getObjects();
    EXPECT_EQ(objects1.size(), 1u);
    EXPECT_EQ(objects2.size(), 1u);
    if (!objects1.empty()) {
      EXPECT_EQ(objects1[0].payload, "track:test-track");
    }
    if (!objects2.empty()) {
      EXPECT_EQ(objects2[0].payload, "track:second-track");
    }
  }));
}

// Mid-stream unsubscribe. Verifies the client can unsubscribe after
// receiving partial data without crashing or hanging.
TEST_P(MoQIntegrationTest, Subscribe_MidStreamUnsubscribe) {
  publisher_->setSubscribeHandler(
      [](SubscribeRequest sub, std::shared_ptr<TrackConsumer> callback)
          -> folly::coro::movable_task<Publisher::SubscribeResult> {
        co_return co_await acceptAndSendDelayed(
            std::move(sub),
            std::move(callback),
            [](std::shared_ptr<TrackConsumer> cb, RequestID /*reqID*/) {
              auto sgResult = cb->beginSubgroup(0, 0, kDefaultPriority);
              if (sgResult.hasError()) {
                return;
              }
              auto sg = sgResult.value();
              sg->object(0, makePayload("obj0"));
              sg->object(1, makePayload("obj1"));
              // Intentionally leave the subgroup open (no endOfSubgroup)
              // to simulate an ongoing stream that gets unsubscribed.
            });
      });

  runTest(folly::coro::co_invoke([this]() -> folly::coro::movable_task<void> {
    co_await connectClient();

    auto callback = std::make_shared<TestObjectCallback>();
    auto receiver =
        std::make_shared<ObjectReceiver>(ObjectReceiver::SUBSCRIBE, callback);

    auto result =
        co_await client_->moqSession_->subscribe(makeSubscribe(), receiver);
    EXPECT_FALSE(result.hasError());
    if (result.hasError()) {
      co_return;
    }

    // Wait for first batch of objects
    co_await callback->waitForObjects(2);
    auto objects = callback->getObjects();
    EXPECT_GE(objects.size(), 2u);
    if (objects.size() >= 2) {
      EXPECT_EQ(objects[0].payload, "obj0");
      EXPECT_EQ(objects[1].payload, "obj1");
    }

    // Unsubscribe mid-stream — must not crash or hang
    result.value()->unsubscribe();
  }));
}

// In-order delivery within a single subgroup. MoQ protocol guarantees
// objects within a subgroup arrive in send order (they share a QUIC stream).
// Uses varying payload sizes to stress moxygen's framing/reassembly.
TEST_P(MoQIntegrationTest, PublishAndSubscribe_InOrderDelivery) {
  const size_t kOrderTestCount = 20;

  publisher_->setSubscribeHandler(
      [](SubscribeRequest sub, std::shared_ptr<TrackConsumer> callback)
          -> folly::coro::movable_task<Publisher::SubscribeResult> {
        co_return co_await acceptAndSendDelayed(
            std::move(sub),
            std::move(callback),
            [](std::shared_ptr<TrackConsumer> cb, RequestID reqID) {
              auto sgResult = cb->beginSubgroup(0, 0, kDefaultPriority);
              if (sgResult.hasError()) {
                return;
              }
              auto sg = sgResult.value();
              for (uint64_t i = 0; i < kOrderTestCount; ++i) {
                // Vary payload sizes: 10B, 100B, 1KB, 10KB cycle
                size_t sizes[] = {10, 100, 1024, 10240};
                size_t payloadSize = sizes[i % 4];
                std::string payload(payloadSize, 'A' + (char)(i % 26));
                sg->object(i, makePayload(payload));
              }
              sg->endOfSubgroup();

              sendPublishDone(cb, reqID);
            });
      });

  runTest(
      folly::coro::co_invoke(
          [this, kOrderTestCount]() -> folly::coro::movable_task<void> {
            co_await connectClient();

            auto callback = co_await subscribeAndReceive();
            if (!callback) {
              co_return;
            }

            co_await callback->waitForObjects(kOrderTestCount);
            auto objects = callback->getObjects();
            EXPECT_EQ(objects.size(), kOrderTestCount);

            // Objects must arrive in order within a subgroup
            size_t sizes[] = {10, 100, 1024, 10240};
            for (size_t i = 0; i < std::min(objects.size(), kOrderTestCount);
                 ++i) {
              EXPECT_EQ(objects[i].id, i) << "Object " << i << " out of order";
              EXPECT_EQ(objects[i].payload.size(), sizes[i % 4]);
              char expected = 'A' + (char)(i % 26);
              EXPECT_EQ(objects[i].payload.front(), expected);
              EXPECT_EQ(objects[i].payload.back(), expected);
            }
          }));
}

// ============================================================================
// Streaming Receiver Tests
// ============================================================================

TEST_P(MoQIntegrationTest, StreamingSubscribe_ChunkedObjectsAndGroupEnd) {
  publisher_->setSubscribeHandler(
      [](SubscribeRequest sub, std::shared_ptr<TrackConsumer> callback)
          -> folly::coro::movable_task<Publisher::SubscribeResult> {
        co_return co_await acceptAndSendDelayed(
            std::move(sub),
            std::move(callback),
            [](std::shared_ptr<TrackConsumer> cb, RequestID reqID) {
              auto sg0 = cb->beginSubgroup(0, 0, kDefaultPriority);
              if (sg0.hasError()) {
                return;
              }
              for (uint64_t i = 0; i < 2; ++i) {
                sg0.value()->object(
                    i,
                    makePayload(
                        std::string(
                            kStreamingLargePayloadSize,
                            static_cast<char>('A' + i))));
              }
              sg0.value()->endOfSubgroup();

              auto sg1 = cb->beginSubgroup(1, 0, kDefaultPriority);
              if (sg1.hasError()) {
                return;
              }
              sg1.value()->object(0, makePayload("tail"));
              sg1.value()->endOfGroup(1);

              sendPublishDone(cb, reqID);
            });
      });

  runTest(folly::coro::co_invoke([this]() -> folly::coro::movable_task<void> {
    co_await connectClient();

    auto callback = std::make_shared<TestStreamingCallback>();
    auto receiver = std::make_shared<StreamingObjectReceiver>(
        StreamingObjectReceiver::SUBSCRIBE, callback);
    auto result =
        co_await client_->moqSession_->subscribe(makeSubscribe(), receiver);
    EXPECT_FALSE(result.hasError());
    if (result.hasError()) {
      co_return;
    }

    co_await callback->waitForAllDataReceived();

    auto objects = callback->getObjects();
    EXPECT_EQ(objects.size(), 3u);
    if (objects.size() != 3) {
      co_return;
    }
    for (uint64_t i = 0; i < 2; ++i) {
      EXPECT_EQ(objects[i].group, 0u);
      EXPECT_EQ(objects[i].id, i);
      EXPECT_EQ(
          objects[i].payload,
          std::string(kStreamingLargePayloadSize, static_cast<char>('A' + i)));
      EXPECT_GT(objects[i].chunks, 1u);
      EXPECT_TRUE(objects[i].endOfObject);
      EXPECT_FALSE(objects[i].error.has_value());
    }
    EXPECT_EQ(objects[2].group, 1u);
    EXPECT_EQ(objects[2].id, 0u);
    EXPECT_EQ(objects[2].payload, "tail");
    EXPECT_TRUE(objects[2].endOfObject);
    EXPECT_FALSE(objects[2].error.has_value());

    // Group 1's subgroup ends with END_OF_GROUP, which is not an end of stream.
    const std::vector<std::pair<uint64_t, uint64_t>> expectedEndOfStreams{
        {0, 0}};
    EXPECT_EQ(callback->getEndOfStreams(), expectedEndOfStreams);
    EXPECT_FALSE(objects[2].endOfSubgroup);

    auto statuses = callback->getStatuses();
    EXPECT_EQ(statuses.size(), 1u);
    if (!statuses.empty()) {
      EXPECT_EQ(statuses[0].group, 1u);
      EXPECT_EQ(statuses[0].id, 1u);
      EXPECT_EQ(statuses[0].status, ObjectStatus::END_OF_GROUP);
    }
    EXPECT_TRUE(callback->getStreamErrors().empty());
  }));
}

TEST_P(
    MoQIntegrationTest,
    StreamingSubscribe_RejectedPayloadResetsItsSubgroup) {
  publisher_->setSubscribeHandler(
      [](SubscribeRequest sub, std::shared_ptr<TrackConsumer> callback)
          -> folly::coro::movable_task<Publisher::SubscribeResult> {
        co_return co_await acceptAndSendDelayed(
            std::move(sub),
            std::move(callback),
            [](std::shared_ptr<TrackConsumer> cb, RequestID reqID) {
              auto sg0 = cb->beginSubgroup(0, 0, kDefaultPriority);
              if (sg0.hasError()) {
                return;
              }
              sg0.value()->object(
                  0, makePayload(std::string(kStreamingLargePayloadSize, 'A')));
              sg0.value()->endOfSubgroup();

              auto sg1 = cb->beginSubgroup(1, 0, kDefaultPriority);
              if (sg1.hasError()) {
                return;
              }
              sg1.value()->object(0, makePayload("tail"));
              sg1.value()->endOfSubgroup();

              sendPublishDone(cb, reqID);
            });
      });

  runTest(folly::coro::co_invoke([this]() -> folly::coro::movable_task<void> {
    co_await connectClient();

    auto callback = std::make_shared<TestStreamingCallback>();
    callback->rejectPayloadsInGroup(0);
    auto receiver = std::make_shared<StreamingObjectReceiver>(
        StreamingObjectReceiver::SUBSCRIBE, callback);
    auto result =
        co_await client_->moqSession_->subscribe(makeSubscribe(), receiver);
    EXPECT_FALSE(result.hasError());
    if (result.hasError()) {
      co_return;
    }

    co_await callback->waitForAllDataReceived();

    auto objects = callback->getObjects();
    EXPECT_EQ(objects.size(), 2u);
    if (objects.size() != 2) {
      co_return;
    }
    std::sort(objects.begin(), objects.end(), [](const auto& a, const auto& b) {
      return a.group < b.group;
    });
    EXPECT_EQ(objects[0].error, ResetStreamErrorCode::TOO_FAR_BEHIND);
    EXPECT_EQ(objects[0].chunks, 0u);
    EXPECT_EQ(objects[1].payload, "tail");
    EXPECT_TRUE(objects[1].endOfObject);
    EXPECT_FALSE(objects[1].error.has_value());

    const std::vector<ResetStreamErrorCode> expectedErrors{
        ResetStreamErrorCode::TOO_FAR_BEHIND};
    EXPECT_EQ(callback->getStreamErrors(), expectedErrors);
    const std::vector<std::pair<uint64_t, uint64_t>> expectedEndOfStreams{
        {1, 0}};
    EXPECT_EQ(callback->getEndOfStreams(), expectedEndOfStreams);
  }));
}

TEST_P(MoQIntegrationTest, StreamingFetch_OldestFirst) {
  runStreamingFetch(GroupOrder::OldestFirst);
}

TEST_P(MoQIntegrationTest, StreamingFetch_NewestFirst) {
  runStreamingFetch(GroupOrder::NewestFirst);
}

using MoQRequestStreamTest = MoQIntegrationTest;

INSTANTIATE_TEST_SUITE_P(
    MoQRequestStreamTest,
    MoQRequestStreamTest,
    testing::ValuesIn([] {
      std::vector<uint64_t> versions;
      std::copy_if(
          kSupportedVersions.begin(),
          kSupportedVersions.end(),
          std::back_inserter(versions),
          [](uint64_t version) { return getDraftMajorVersion(version) >= 18; });
      return versions;
    }()),
    [](const testing::TestParamInfo<uint64_t>& info) {
      return "Draft" + std::to_string(getDraftMajorVersion(info.param));
    });

TEST_P(MoQRequestStreamTest, PeerCloseAfterGoawayWithUnansweredServerRequests) {
  server_->stop();
  auto server =
      std::make_shared<RelaySessionTestServer>(publisher_, subscriber_);
  server_ = server;
  server_->start(folly::SocketAddress("::", 0));
  server_->waitUntilInitialized();
  auto fds = server_->getAllListeningSocketFDs();
  ASSERT_FALSE(fds.empty());
  folly::SocketAddress boundAddr;
  boundAddr.setFromLocalAddress(folly::NetworkSocket::fromFd(fds[0]));
  serverPort_ = boundAddr.getPort();

  publisher_->setSubscribeHandler(
      [](SubscribeRequest sub, std::shared_ptr<TrackConsumer> callback)
          -> folly::coro::movable_task<Publisher::SubscribeResult> {
        co_return co_await acceptAndSendDelayed(
            std::move(sub),
            std::move(callback),
            [](std::shared_ptr<TrackConsumer>, RequestID) {});
      });
  auto clientSubscriber =
      std::make_shared<UnansweredPublishNamespaceSubscriber>(2);

  runTest(
      folly::coro::co_invoke(
          [this,
           server,
           clientSubscriber]() -> folly::coro::movable_task<void> {
            client_ = std::make_unique<MoQClient>(
                std::make_shared<MoQFollyExecutorImpl>(
                    clientEvbThread_.getEventBase()),
                proxygen::URL(
                    fmt::format(
                        "https://localhost:{}{}", serverPort_, kTestEndpoint)),
                MoQRelaySession::createRelaySessionFactory(),
                std::make_shared<
                    InsecureVerifierDangerousDoNotUseInProduction>());
            std::vector<std::string> alpns;
            if (auto alpn = getAlpnFromVersion(GetParam())) {
              alpns.push_back(*alpn);
            }
            co_await client_->setupMoQSession(
                5s,
                5s,
                nullptr,
                clientSubscriber,
                quic::TransportSettings(),
                alpns);

            auto subscribeResult = co_await client_->moqSession_->subscribe(
                makeSubscribe(),
                std::make_shared<ObjectReceiver>(
                    ObjectReceiver::SUBSCRIBE,
                    std::make_shared<TestObjectCallback>()));
            EXPECT_FALSE(subscribeResult.hasError());

            auto serverSession =
                std::dynamic_pointer_cast<MoQRelaySession>(server->session());
            EXPECT_NE(serverSession, nullptr);
            if (!serverSession) {
              co_return;
            }
            auto serverExec = serverSession->getExecutor()->getKeepAlive();
            co_await folly::coro::co_withExecutor(
                serverExec,
                folly::coro::co_invoke(
                    [serverSession,
                     serverExec]() -> folly::coro::movable_task<void> {
                      for (const auto& name : {"a", "b"}) {
                        PublishNamespace pubNs;
                        pubNs.trackNamespace =
                            TrackNamespace({{"integration-test"}, {name}});
                        folly::coro::co_withExecutor(
                            serverExec,
                            serverSession->publishNamespace(
                                std::move(pubNs), nullptr))
                            .start();
                      }
                      co_return;
                    }));
            co_await clientSubscriber->allReceived();

            co_await folly::coro::co_withExecutor(
                serverExec,
                folly::coro::co_invoke(
                    [serverSession]() -> folly::coro::movable_task<void> {
                      serverSession->goaway(Goaway{"", 0, std::nullopt});
                      co_return;
                    }));
            client_->moqSession_->close(SessionCloseErrorCode::NO_ERROR);

            bool serverClosed = false;
            for (int i = 0; i < 100 && !serverClosed; ++i) {
              co_await folly::coro::sleep(20ms);
              serverClosed = co_await folly::coro::co_withExecutor(
                  serverExec,
                  folly::coro::co_invoke(
                      [serverSession]() -> folly::coro::movable_task<bool> {
                        co_return serverSession->isClosed();
                      }));
            }
            EXPECT_TRUE(serverClosed);
          }));
}

// The client runs HqWtSession too. MoQWebTransportClient does not advertise
// stream limits, so this server cannot open streams to it.
class MoQHqWtSessionTest : public MoQIntegrationTest {
 protected:
  folly::coro::movable_task<std::shared_ptr<MoQSession>> connectWebTransport(
      proxygen::HQUpstreamSession* h3) {
    // sendWebTransportRequest fails until the server's SETTINGS arrive.
    for (int i = 0; i < 100 && !h3->supportsWebTransport(); ++i) {
      co_await folly::coro::sleep(10ms);
    }
    const auto protocol = *getAlpnFromVersion(GetParam());
    MoQWtSessionFactory factory(
        std::make_shared<MoQFollyExecutorImpl>(
            clientEvbThread_.getEventBase()));
    auto resp = co_await h3->sendWebTransportRequest(
        makeWebTransportConnect({protocol}),
        factory.makeHandler(GetParam(), "localhost", kTestEndpoint));
    EXPECT_EQ(resp->getStatusCode(), 200);
    co_return co_await factory.establish();
  }
};

TEST_P(MoQHqWtSessionTest, TransportReady) {
  runTest(folly::coro::co_invoke([this]() -> folly::coro::movable_task<void> {
    auto* h3 = co_await connectH3();
    SCOPE_EXIT {
      h3->dropConnection();
    };
    auto session = co_await connectWebTransport(h3);
    SCOPE_EXIT {
      session->close(SessionCloseErrorCode::NO_ERROR);
    };
    const std::vector<std::string> expectedPaths{kTestEndpoint};
    EXPECT_EQ(server_->transportReadyPaths.copy(), expectedPaths);

    auto callback = std::make_shared<TestObjectCallback>();
    auto result = co_await session->subscribe(
        makeSubscribe(),
        std::make_shared<ObjectReceiver>(ObjectReceiver::SUBSCRIBE, callback));
    EXPECT_FALSE(result.hasError());
    co_await callback->waitForObjects(kDefaultObjectCount);
  }));
}

// The server opens one stream per group, so groups past the client's initial
// stream limit wait for the client's credit updates.
TEST_P(MoQHqWtSessionTest, SendsPastInitialStreamCredit) {
  static constexpr uint64_t kGroups = 40;
  publisher_->setSubscribeHandler(
      [](SubscribeRequest sub, std::shared_ptr<TrackConsumer> callback)
          -> folly::coro::movable_task<Publisher::SubscribeResult> {
        co_return co_await acceptAndSendDelayed(
            std::move(sub),
            std::move(callback),
            [](std::shared_ptr<TrackConsumer> cb, RequestID) {
              for (uint64_t g = 0; g < kGroups; ++g) {
                auto sg = cb->beginSubgroup(g, 0, kDefaultPriority);
                if (sg.hasError()) {
                  return;
                }
                sg.value()->object(0, makePayload(kTestPayload));
                sg.value()->endOfGroup(1);
              }
            });
      });

  runTest(folly::coro::co_invoke([this]() -> folly::coro::movable_task<void> {
    auto* h3 = co_await connectH3();
    SCOPE_EXIT {
      h3->dropConnection();
    };
    auto session = co_await connectWebTransport(h3);
    SCOPE_EXIT {
      session->close(SessionCloseErrorCode::NO_ERROR);
    };

    auto callback = std::make_shared<TestObjectCallback>();
    auto result = co_await session->subscribe(
        makeSubscribe(),
        std::make_shared<ObjectReceiver>(ObjectReceiver::SUBSCRIBE, callback));
    EXPECT_FALSE(result.hasError());
    co_await callback->waitForObjects(kGroups);

    std::set<uint64_t> groups;
    for (const auto& object : callback->getObjects()) {
      groups.insert(object.group);
    }
    EXPECT_EQ(groups.size(), kGroups);
  }));
}

// The client opens one stream per group, so groups past the server's initial
// stream limit wait for the server's credit updates.
TEST_P(MoQHqWtSessionTest, ReceivesPastInitialStreamCredit) {
  static constexpr uint64_t kGroups = 40;
  runTest(folly::coro::co_invoke([this]() -> folly::coro::movable_task<void> {
    auto* h3 = co_await connectH3();
    SCOPE_EXIT {
      h3->dropConnection();
    };
    auto session = co_await connectWebTransport(h3);
    SCOPE_EXIT {
      session->close(SessionCloseErrorCode::NO_ERROR);
    };

    auto publishResult = session->publish(
        PublishRequest{
            .fullTrackName = kIntegrationTestTrackName, .forward = true},
        makeClientPublishHandle());
    EXPECT_FALSE(publishResult.hasError());
    if (publishResult.hasError()) {
      co_return;
    }
    auto consumer = publishResult.value().consumer;
    for (uint64_t g = 0; g < kGroups; ++g) {
      auto sg = consumer->beginSubgroup(g, 0, kDefaultPriority);
      EXPECT_FALSE(sg.hasError());
      if (sg.hasError()) {
        co_return;
      }
      sg.value()->object(0, makePayload(kTestPayload));
      sg.value()->endOfGroup(1);
    }
    auto publishOk = co_await std::move(publishResult.value().reply);
    EXPECT_FALSE(publishOk.hasError());

    auto receiver = subscriber_->getReceiverCallback();
    EXPECT_NE(receiver, nullptr);
    if (!receiver) {
      co_return;
    }
    co_await receiver->waitForObjects(kGroups);
    EXPECT_EQ(receiver->getObjects().size(), kGroups);
  }));
}

TEST_P(MoQHqWtSessionTest, ReleasesSessionWhenClientCloses) {
  runTest(folly::coro::co_invoke([this]() -> folly::coro::movable_task<void> {
    auto* h3 = co_await connectH3();
    SCOPE_EXIT {
      h3->dropConnection();
    };
    auto session = co_await connectWebTransport(h3);
    EXPECT_EQ(server_->liveSessions(), 1);

    session->close(SessionCloseErrorCode::NO_ERROR);
    for (int i = 0; i < 100 && server_->liveSessions() > 0; ++i) {
      co_await folly::coro::sleep(20ms);
    }
    EXPECT_EQ(server_->liveSessions(), 0);
  }));
}

// The client advertises the 64 KiB of WebTransport data credit that a revproxy
// pool sends, so a 200 KB subgroup needs the client's credit updates.
TEST_P(MoQHqWtSessionTest, SendsPastInitialDataCredit) {
  if (getDraftMajorVersion(GetParam()) < 18) {
    GTEST_SKIP() << "Draft 16 hangs in this test";
  }
  static constexpr uint64_t kObjects = 20;
  publisher_->setSubscribeHandler(
      [](SubscribeRequest sub, std::shared_ptr<TrackConsumer> callback)
          -> folly::coro::movable_task<Publisher::SubscribeResult> {
        co_return co_await acceptAndSendDelayed(
            std::move(sub),
            std::move(callback),
            [](std::shared_ptr<TrackConsumer> cb, RequestID) {
              auto sg = cb->beginSubgroup(0, 0, kDefaultPriority);
              if (sg.hasError()) {
                return;
              }
              for (uint64_t i = 0; i < kObjects; ++i) {
                sg.value()->object(i, makePayload(std::string(10 * 1024, 'x')));
              }
              sg.value()->endOfGroup(kObjects);
            });
      });

  runTest(folly::coro::co_invoke([this]() -> folly::coro::movable_task<void> {
    auto* h3 = co_await connectH3(/*wtInitialMaxData=*/65535);
    SCOPE_EXIT {
      h3->dropConnection();
    };
    auto session = co_await connectWebTransport(h3);
    SCOPE_EXIT {
      session->close(SessionCloseErrorCode::NO_ERROR);
    };

    auto callback = std::make_shared<TestObjectCallback>();
    auto result = co_await session->subscribe(
        makeSubscribe(),
        std::make_shared<ObjectReceiver>(ObjectReceiver::SUBSCRIBE, callback));
    EXPECT_FALSE(result.hasError());
    co_await callback->waitForObjects(kObjects);
    EXPECT_EQ(callback->getObjects().size(), kObjects);
  }));
}

// MoQWebTransportClient runs WebTransportImpl, which never grants more credit,
// so it has to set up and receive past the default limits on what it
// advertises up front.
TEST_P(MoQHqWtSessionTest, WebTransportImplClientReceivesPastDefaultCredit) {
  static constexpr uint64_t kGroups = 40;
  publisher_->setSubscribeHandler(
      [](SubscribeRequest sub, std::shared_ptr<TrackConsumer> callback)
          -> folly::coro::movable_task<Publisher::SubscribeResult> {
        co_return co_await acceptAndSendDelayed(
            std::move(sub),
            std::move(callback),
            [](std::shared_ptr<TrackConsumer> cb, RequestID) {
              for (uint64_t g = 0; g < kGroups; ++g) {
                auto sg = cb->beginSubgroup(g, 0, kDefaultPriority);
                if (sg.hasError()) {
                  return;
                }
                sg.value()->object(0, makePayload(kTestPayload));
                sg.value()->endOfGroup(1);
              }
            });
      });

  runTest(folly::coro::co_invoke([this]() -> folly::coro::movable_task<void> {
    co_await connectClient(/*webTransport=*/true);
    auto callback = std::make_shared<TestObjectCallback>();
    auto result = co_await client_->moqSession_->subscribe(
        makeSubscribe(),
        std::make_shared<ObjectReceiver>(ObjectReceiver::SUBSCRIBE, callback));
    EXPECT_FALSE(result.hasError());
    co_await callback->waitForObjects(kGroups);
    EXPECT_EQ(callback->getObjects().size(), kGroups);
  }));
}

// Stream traffic bypasses the CONNECT transaction, so its idle timeout must not
// end a session that is still delivering objects.
class MoQHqWtSessionShortIdleTest : public MoQHqWtSessionTest {
 protected:
  MoQServer::Options serverOptions() const override {
    return {.txnTimeout = 500ms};
  }
};

TEST_P(MoQHqWtSessionShortIdleTest, StreamTrafficOutlivesTxnTimeout) {
  static constexpr uint64_t kObjects = 15;
  publisher_->setSubscribeHandler(
      [](SubscribeRequest sub, std::shared_ptr<TrackConsumer> callback)
          -> folly::coro::movable_task<Publisher::SubscribeResult> {
        co_return co_await acceptAndSendDelayed(
            std::move(sub),
            std::move(callback),
            [](std::shared_ptr<TrackConsumer> cb, RequestID) {
              folly::coro::co_withExecutor(
                  folly::EventBaseManager::get()->getEventBase(),
                  folly::coro::co_invoke(
                      [cb]() -> folly::coro::movable_task<void> {
                        auto sg = cb->beginSubgroup(0, 0, kDefaultPriority);
                        if (sg.hasError()) {
                          co_return;
                        }
                        for (uint64_t i = 0; i < kObjects; ++i) {
                          sg.value()->object(i, makePayload(kTestPayload));
                          co_await folly::coro::sleep(100ms);
                        }
                        sg.value()->endOfGroup(kObjects);
                      }))
                  .start();
            });
      });

  runTest(folly::coro::co_invoke([this]() -> folly::coro::movable_task<void> {
    auto* h3 = co_await connectH3();
    SCOPE_EXIT {
      h3->dropConnection();
    };
    auto session = co_await connectWebTransport(h3);
    SCOPE_EXIT {
      session->close(SessionCloseErrorCode::NO_ERROR);
    };

    auto callback = std::make_shared<TestObjectCallback>();
    auto result = co_await session->subscribe(
        makeSubscribe(),
        std::make_shared<ObjectReceiver>(ObjectReceiver::SUBSCRIBE, callback));
    EXPECT_FALSE(result.hasError());
    co_await callback->waitForObjects(kObjects);
    EXPECT_EQ(callback->getObjects().size(), kObjects);
  }));
}

// With no traffic, the CONNECT transaction's idle timeout still ends the
// session, on both ends.
TEST_P(MoQHqWtSessionShortIdleTest, IdleSessionTimesOut) {
  runTest(folly::coro::co_invoke([this]() -> folly::coro::movable_task<void> {
    auto* h3 = co_await connectH3();
    SCOPE_EXIT {
      h3->dropConnection();
    };
    auto session = co_await connectWebTransport(h3);
    EXPECT_EQ(server_->liveSessions(), 1);
    for (int i = 0;
         i < 100 && (server_->liveSessions() > 0 || !session->isClosed());
         ++i) {
      co_await folly::coro::sleep(20ms);
    }
    EXPECT_EQ(server_->liveSessions(), 0);
    EXPECT_TRUE(session->isClosed());
  }));
}

namespace {
const std::vector<uint64_t> kIntegrationTestVersions(
    kSupportedVersions.begin(),
    kSupportedVersions.end());
} // namespace

INSTANTIATE_TEST_SUITE_P(
    MoQIntegrationTest,
    MoQIntegrationTest,
    testing::ValuesIn(kIntegrationTestVersions),
    [](const testing::TestParamInfo<uint64_t>& info) {
      return "Draft" + std::to_string(getDraftMajorVersion(info.param));
    });

INSTANTIATE_TEST_SUITE_P(
    MoQHqWtSessionTest,
    MoQHqWtSessionTest,
    testing::ValuesIn(kIntegrationTestVersions),
    [](const testing::TestParamInfo<uint64_t>& info) {
      return "Draft" + std::to_string(getDraftMajorVersion(info.param));
    });

INSTANTIATE_TEST_SUITE_P(
    MoQHqWtSessionShortIdleTest,
    MoQHqWtSessionShortIdleTest,
    testing::ValuesIn(kIntegrationTestVersions),
    [](const testing::TestParamInfo<uint64_t>& info) {
      return "Draft" + std::to_string(getDraftMajorVersion(info.param));
    });

} // namespace moxygen::test
