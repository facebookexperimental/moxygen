/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <folly/base64.h>
#include <folly/coro/Sleep.h>
#include <folly/init/Init.h>
#include <folly/io/async/AsyncSignalHandler.h>
#include <folly/logging/xlog.h>
#include <folly/portability/GFlags.h>
#include <signal.h>
#include <moxygen/MoQVersions.h>
#include <moxygen/ObjectReceiver.h>
#include <moxygen/mlog/FileMLogger.h>
#include <moxygen/mlog/MLogger.h>
#include <moxygen/relay/MoQRelayClient.h>
#include <moxygen/samples/util/Utils.h>
#include <moxygen/util/InsecureVerifierDangerousDoNotUseInProduction.h>
#include <algorithm>
#include <iostream>

DEFINE_string(connect_url, "", "URL for webtransport server");
DEFINE_string(track_namespace, "", "Track Namespace");
DEFINE_string(track_namespace_delimiter, "/", "Track Namespace Delimiter");
DEFINE_string(track_name, "", "Track Name");
DEFINE_string(sg, "", "Start group, defaults to largest");
DEFINE_string(so, "", "Start object, defaults to 0 when sg is set or largest");
DEFINE_string(eg, "", "End group");
DEFINE_int32(connect_timeout, 1000, "Connect timeout (ms)");
DEFINE_int32(transaction_timeout, 120, "Transaction timeout (s)");
DEFINE_int32(
    join_start,
    0,
    "Where the backfill starts, used with fill, jrfetch or jafetch. With "
    "jafetch it is an absolute group; otherwise it counts groups back from "
    "the current one.");
DEFINE_bool(quic_transport, false, "Use raw QUIC transport");
DEFINE_bool(fetch, false, "Use fetch rather than subscribe");
DEFINE_bool(jrfetch, false, "Backfill relative to the current group");
DEFINE_bool(
    fill,
    false,
    "Backfill join_start groups. Version-neutral spelling of jrfetch: a "
    "joining FETCH below draft 22, a fill fetch stream from draft 22 on.");
DEFINE_bool(jafetch, false, "Backfill from an absolute group");
DEFINE_bool(forward, true, "Forward flag for subscriptions");
DEFINE_bool(
    publish,
    false,
    "If client will act as a receiver for publish call (don't call subscribe and call sub_publishNamespace)");
DEFINE_bool(
    unsubscribe,
    false,
    "If client will unsubscribe from PUBLISH track after a specified time");
DEFINE_uint64(unsubscribe_time, 30, "Time to unsubscribe in seconds");
DEFINE_string(
    versions,
    "",
    "Comma-separated MoQ draft versions (e.g. \"16,18\"). Empty = all supported.");
DEFINE_string(
    auth_token,
    "",
    "If non-empty, sent as the AUTHORIZATION_TOKEN parameter (type 0, not "
    "registered as an alias) of the subscribe or fetch");
DEFINE_uint64(
    delivery_timeout,
    0,
    "Delivery timeout in milliseconds (0 = disabled)");
DEFINE_uint64(
    rendezvous_timeout,
    0,
    "Rendezvous timeout in milliseconds (0 = disabled, draft 18+ only)");
DEFINE_bool(
    insecure,
    false,
    "Use insecure verifier (skip certificate validation)");
DEFINE_string(
    mlog_path,
    "",
    "If non-empty, write MoQ logs to the specified file path");
DEFINE_bool(
    qmux,
    false,
    "Connect over QMUX-on-TCP (TLS via Fizz is mandatory) instead of "
    "QUIC/WebTransport. Mutually exclusive with --quic_transport.");

namespace {
using namespace moxygen;

// Draft 18's Meta ALPN ahead of moqt-18, so the client reaches servers built
// with either name.
std::vector<std::string> clientAlpns() {
  auto alpns = getMoqtProtocols(FLAGS_versions, /*useStandard=*/true);
  auto standard18 = std::find(
      alpns.begin(),
      alpns.end(),
      getAlpnFromVersion(kVersionDraft18, /*useStandard=*/true).value());
  if (standard18 != alpns.end()) {
    alpns.insert(standard18, std::string(kAlpnMoqtDraft18Latest));
  }
  return alpns;
}

LocationFilter flags2filter() {
  std::string soStr(FLAGS_so);
  if (FLAGS_sg.empty()) {
    if (!soStr.empty()) {
      XLOG(ERR) << "Invalid: sg blank, so=" << soStr;
      exit(1);
    }
    return LocationFilter::nextObject();
  }
  if (soStr.empty()) {
    soStr = std::string("0");
  }
  if (FLAGS_jafetch || FLAGS_jrfetch || FLAGS_fill) {
    XLOG(ERR) << "Joining fetch requires empty sg";
    exit(1);
  }
  AbsoluteLocation start(
      folly::to<uint64_t>(FLAGS_sg), folly::to<uint64_t>(soStr));
  if (FLAGS_eg.empty()) {
    return LocationFilter::absoluteStart(start);
  }
  return LocationFilter::range(start, {folly::to<uint64_t>(FLAGS_eg), 0});
}

void addRendezvousTimeoutParamIfSupported(
    SubscribeRequest& sub,
    uint64_t negotiatedVersion) {
  if (FLAGS_rendezvous_timeout == 0) {
    return;
  }
  auto majorVersion = getDraftMajorVersion(negotiatedVersion);
  if (majorVersion < 18) {
    return;
  }
  sub.params.setMajorVersion(majorVersion);
  auto insertResult = sub.params.insertParam(Parameter(
      folly::to_underlying(TrackRequestParamKey::RENDEZVOUS_TIMEOUT),
      FLAGS_rendezvous_timeout));
  XCHECK(insertResult.hasValue());
}

std::vector<Parameter> authTokenParams() {
  if (FLAGS_auth_token.empty()) {
    return {};
  }
  return {Parameter(
      folly::to_underlying(TrackRequestParamKey::AUTHORIZATION_TOKEN),
      AuthToken{0, FLAGS_auth_token, AuthToken::DontRegister})};
}

// The track's extensions in hex, as the block a lane from draft 17 on sends.
std::string trackExtensionsHex(const Extensions& extensions) {
  const MoQFrameWriter writer{kVersionDraft18};
  folly::IOBufQueue block{folly::IOBufQueue::cacheChainLength()};
  size_t size = 0;
  bool error = false;
  writer.writeExtensions(
      block, extensions, size, error, /*withLengthPrefix=*/false);
  std::string hex;
  if (error || block.empty()) {
    return hex;
  }
  static constexpr char kDigits[] = "0123456789abcdef";
  for (auto range : *block.front()) {
    for (auto byte : range) {
      hex.push_back(kDigits[byte >> 4]);
      hex.push_back(kDigits[byte & 0xf]);
    }
  }
  return hex;
}

class TextHandler : public ObjectReceiverCallback {
 public:
  explicit TextHandler(bool fetch) : fetch_(fetch) {}
  ~TextHandler() override = default;
  FlowControlState onObject(
      std::optional<TrackAlias> /*trackAlias*/,
      const ObjectHeader& header,
      Payload payload) override {
    const auto& mutable_exts = header.extensions.getMutableExtensions();
    for (const auto& ext : mutable_exts) {
      if (ext.type & 0x1) {
        ext.arrayValue->coalesce();
        std::cout << "data extension="
                  << folly::base64Encode(
                         {(const char*)(ext.arrayValue->data()),
                          ext.arrayValue->length()})

                  << std::endl;
      } else {
        std::cout << "int extension=" << ext.intValue << std::endl;
      }
    }

    if (payload) {
      std::cout << payload->moveToFbString() << std::endl;
    }
    return FlowControlState::UNBLOCKED;
  }
  void onObjectStatus(
      std::optional<TrackAlias> /*trackAlias*/,
      const ObjectHeader& objHeader) override {
    std::cout << "ObjectStatus=" << uint32_t(objHeader.status) << std::endl;
  }
  void onEndOfStream() override {
    if (fetch_) {
      std::cout << __func__ << std::endl;
      baton.post();
    }
  }
  void onError(ResetStreamErrorCode error) override {
    std::cout << "Stream Error=" << folly::to_underlying(error) << std::endl;
  }

  void onPublishDone(PublishDone) override {
    XCHECK(!fetch_);
    std::cout << __func__ << std::endl;
    baton.post();
  }

  folly::coro::Baton baton;

 private:
  bool fetch_{false};
};

class MoQTextClient : public Subscriber,
                      public std::enable_shared_from_this<MoQTextClient> {
 public:
  MoQTextClient(
      std::shared_ptr<MoQFollyExecutorImpl> evb,
      proxygen::URL url,
      FullTrackName ftn,
      std::shared_ptr<fizz::CertificateVerifier> verifier = nullptr,
      std::shared_ptr<MLogger> logger = nullptr)
      : moqClient_(
            samples::makeRelayClientTransport(
                evb,
                std::move(url),
                std::move(verifier),
                FLAGS_qmux ? samples::TransportType::QMUX
                    : FLAGS_quic_transport
                    ? samples::TransportType::QUIC
                    : samples::TransportType::WEB_TRANSPORT)),
        fullTrackName_(std::move(ftn)),
        logger_(logger) {
    if (logger) {
      moqClient_.setLogger(logger);
    }
  }

  // Accept a server-initiated PUBLISH_NAMESPACE from Subscriber::
  // publishNamespace() and return a handle that keeps the subscription alive.
  std::shared_ptr<PublishNamespaceHandle> acceptPublishNamespace(
      const TrackNamespace& ns,
      RequestID requestID) {
    XLOG(INFO) << "acceptPublishNamespace ns=" << ns;
    auto handle = std::make_shared<PublishNamespaceHandle>(PublishNamespaceOk{
        .requestID = requestID, .requestSpecificParams = {}});
    pubNsHandles_.push_back(handle); // keep alive so subscription persists
    return handle;
  }

  // Response To PUBLISH
  PublishResult publish(
      PublishRequest pub,
      std::shared_ptr<SubscriptionHandle> handle) override {
    moxygen::PublishOk publishOk;
    publishOk.requestID = pub.requestID;

    // Default Params for Now
    publishOk.forward = true;
    publishOk.subscriberPriority = kDefaultPriority;
    publishOk.groupOrder = std::nullopt;
    publishOk.filter = moxygen::LocationFilter::absoluteStart({0, 0});

    if (handle) {
      subHandles_.push_back(handle);
    }

    // Build a PublishResponse
    moxygen::Subscriber::PublishConsumerAndReplyTask publishResponse{
        subTextReceiver_,
        folly::coro::makeTask(
            folly::Expected<moxygen::PublishOk, moxygen::PublishError>(
                publishOk)),
        /*consumerReady=*/true};

    return publishResponse;
  }

  folly::coro::movable_task<void> run(SubscribeRequest sub) noexcept {
    XLOG(INFO) << __func__;
    auto g =
        folly::makeGuard([func = __func__] { XLOG(INFO) << "exit " << func; });
    try {
      auto alpns = clientAlpns();
      co_await moqClient_.setup(
          /*publisher=*/nullptr,
          /*subscriber=*/shared_from_this(),
          std::chrono::milliseconds(FLAGS_connect_timeout),
          std::chrono::seconds(FLAGS_transaction_timeout),
          quic::TransportSettings(),
          alpns);

      if (FLAGS_publish) {
        SubscribeTracks subTracks{
            sub.requestID,
            sub.fullTrackName.trackNamespace,
            true /* forward */,
            sub.params};
        auto res = co_await moqClient_.getSession()->subscribeTracks(subTracks);
        if (res.hasValue()) {
          subscribeTracksHandle_ = res.value();
        }

        if (FLAGS_unsubscribe) {
          co_await folly::coro::sleep(
              std::chrono::seconds(FLAGS_unsubscribe_time));

          for (auto& handle : subHandles_) {
            handle->unsubscribe();
          }
        }

        co_await subTextHandler_->baton;

        co_return;
      }

      addRendezvousTimeoutParamIfSupported(
          sub, moqClient_.getSession()->getNegotiatedVersion());

      if (FLAGS_jafetch || FLAGS_jrfetch || FLAGS_fill) {
        // --jafetch counts from a group ID, the others from the current
        // group, which is one nearer than a Location Filter's relative start.
        const auto joinStart = static_cast<uint64_t>(FLAGS_join_start);
        FillParameters fill;
        fill.locationFilter = FLAGS_jafetch
            ? LocationFilter::absoluteStart({joinStart, 0})
            : LocationFilter::relativeStart(joinStart + 1);
        sub.fill = fill;
        subTextReceiver_->setFillReceiverFactory([this](RequestID) {
          fetchTextReceiver_ = std::make_shared<ObjectReceiver>(
              ObjectReceiver::FETCH, fetchTextHandler_);
          return fetchTextReceiver_;
        });
      }
      Publisher::SubscribeResult track =
          co_await moqClient_.getSession()->subscribe(sub, subTextReceiver_);
      bool needFetch = false;
      const auto subStart = sub.filter.absoluteStartLocation();
      const auto subEndGroup = sub.filter.legacyEndGroup();
      AbsoluteLocation fetchEnd{subEndGroup.value_or(0) + 1, 0};
      if (track.hasValue()) {
        subscription_ = std::move(track.value());
        auto requestID = subscription_->subscribeOk().requestID;
        XLOG(DBG1) << "requestID=" << requestID;
        const auto& trackExtensions = subscription_->subscribeOk().extensions;
        if (!trackExtensions.getMutableExtensions().empty() ||
            !trackExtensions.getImmutableExtensions().empty()) {
          std::cout << "track extensions="
                    << trackExtensionsHex(trackExtensions) << std::endl;
        }
        auto largest = subscription_->subscribeOk().largest;
        if (largest) {
          XLOG(INFO) << "Largest={" << largest->group << ", " << largest->object
                     << "}";
        }
        if (subStart && subscription_ && subscription_->subscribeOk().largest &&
            *subStart < *subscription_->subscribeOk().largest) {
          XLOG(INFO) << "Start before largest, need FETCH";
          needFetch = true;
          fetchEnd = AbsoluteLocation{
              subscription_->subscribeOk().largest->group,
              subscription_->subscribeOk().largest->object + 1};
          if (subEndGroup && fetchEnd.group >= *subEndGroup) {
            fetchEnd.group = *subEndGroup + 1;
            fetchEnd.object = 0;
            subscription_->unsubscribe();
            subscription_.reset();
            subTextReceiver_.reset();
          }
        }
      } else {
        XLOG(INFO) << "SubscribeError id=" << track.error().requestID
                   << " code=" << folly::to_underlying(track.error().errorCode)
                   << " reason=" << track.error().reasonPhrase;
        subTextReceiver_.reset();
        if (track.error().errorCode == SubscribeErrorCode::INVALID_RANGE) {
          XLOG(INFO) << "End before largest, need FETCH";
          needFetch = true;
        }
      }
      if (needFetch) {
        fetchTextReceiver_ = std::make_shared<ObjectReceiver>(
            ObjectReceiver::FETCH, fetchTextHandler_);
        auto fetchTrack = co_await moqClient_.getSession()->fetch(
            Fetch(
                RequestID(0),
                sub.fullTrackName,
                subStart.value_or(kLocationMin),
                fetchEnd,
                sub.priority,
                sub.groupOrder.value_or(GroupOrder::OldestFirst),
                authTokenParams()),
            fetchTextReceiver_);
        if (fetchTrack.hasError()) {
          XLOG(ERR) << "Fetch failed err="
                    << folly::to_underlying(fetchTrack.error().errorCode)
                    << " reason=" << fetchTrack.error().reasonPhrase;
          fetchTextReceiver_.reset();
        }
      }
      if (moqClient_.getSession()) {
        moqClient_.getSession()->drain();
      }
    } catch (const std::exception& ex) {
      XLOG(ERR) << folly::exceptionStr(ex);
      co_return;
    }

    if (subTextReceiver_) {
      co_await subTextHandler_->baton;
    }
    if (fetchTextReceiver_) {
      co_await fetchTextHandler_->baton;
    }

    XLOG(INFO) << __func__ << " done";
  }

  folly::coro::movable_task<PublishNamespaceResult> publishNamespace(
      PublishNamespace publishNamespace,
      std::shared_ptr<PublishNamespaceCallback>) override {
    return folly::coro::makeTask<PublishNamespaceResult>(acceptPublishNamespace(
        publishNamespace.trackNamespace, publishNamespace.requestID));
  }

  void goaway(Goaway goaway) override {
    XLOG(INFO) << "Goaway uri=" << goaway.newSessionUri;
    stop();
  }

  void stop() {
    subTextHandler_->baton.post();
    fetchTextHandler_->baton.post();
    // TODO: maybe need fetchCancel
    if (subscription_) {
      subscription_->unsubscribe();
      subscription_.reset();
    }
    if (moqClient_.getSession()) {
      moqClient_.getSession()->close(SessionCloseErrorCode::NO_ERROR);
    }
  }

  MoQRelayClient moqClient_;
  FullTrackName fullTrackName_;
  std::shared_ptr<MLogger> logger_;
  std::shared_ptr<Publisher::SubscriptionHandle> subscription_;
  std::shared_ptr<TextHandler> subTextHandler_{
      std::make_shared<TextHandler>(/*fetch=*/false)};
  std::shared_ptr<TextHandler> fetchTextHandler_{
      std::make_shared<TextHandler>(/*fetch=*/true)};
  std::shared_ptr<ObjectReceiver> subTextReceiver_{
      std::make_shared<ObjectReceiver>(
          ObjectReceiver::SUBSCRIBE,
          subTextHandler_)};
  std::shared_ptr<ObjectReceiver> fetchTextReceiver_;
  std::shared_ptr<Publisher::SubscribeTracksHandle> subscribeTracksHandle_;
  std::vector<std::shared_ptr<Publisher::SubscriptionHandle>> subHandles_;
  // Keeps publishNamespace handles alive so subscriptions are not cancelled.
  std::vector<std::shared_ptr<PublishNamespaceHandle>> pubNsHandles_;
};
} // namespace

using namespace moxygen;

int main(int argc, char* argv[]) {
  folly::Init init(&argc, &argv, false);
  XLOG_IF(FATAL, FLAGS_qmux && FLAGS_quic_transport)
      << "--qmux and --quic_transport are mutually exclusive";
  folly::EventBase eventBase;
  proxygen::URL url(FLAGS_connect_url);
  std::shared_ptr<MLogger> logger;
  if (!FLAGS_mlog_path.empty()) {
    logger =
        std::make_shared<FileMLogger>(VantagePoint::CLIENT, FLAGS_mlog_path);
  }
  if (!url.isValid() || !url.hasHost()) {
    XLOG(ERR) << "Invalid url: " << FLAGS_connect_url;
  }
  int sumFetchCount = int(FLAGS_jafetch) + int(FLAGS_jrfetch) +
      int(FLAGS_fill) + int(FLAGS_fetch);
  XCHECK(sumFetchCount <= 1)
      << "Can specify at most one of jafetch or jrfetch or fill or fetch";
  TrackNamespace ns =
      TrackNamespace(FLAGS_track_namespace, FLAGS_track_namespace_delimiter);
  std::shared_ptr<MoQFollyExecutorImpl> moqEvb =
      std::make_shared<MoQFollyExecutorImpl>(&eventBase);
  std::shared_ptr<fizz::CertificateVerifier> verifier = nullptr;
  if (FLAGS_insecure) {
    verifier = std::make_shared<
        moxygen::test::InsecureVerifierDangerousDoNotUseInProduction>();
  }
  auto textClient = std::make_shared<MoQTextClient>(
      moqEvb,
      std::move(url),
      moxygen::FullTrackName({ns, FLAGS_track_name}),
      verifier,
      logger);

  class SigHandler : public folly::AsyncSignalHandler {
   public:
    explicit SigHandler(folly::EventBase* evb, std::function<void(int)> fn)
        : folly::AsyncSignalHandler(evb), fn_(std::move(fn)) {
      registerSignalHandler(SIGTERM);
      registerSignalHandler(SIGINT);
    }
    void signalReceived(int signum) noexcept override {
      fn_(signum);
      unreg();
    }

    void unreg() {
      unregisterSignalHandler(SIGTERM);
      unregisterSignalHandler(SIGINT);
    }

   private:
    std::function<void(int)> fn_;
  };

  SigHandler handler(&eventBase, [&textClient](int) mutable {
    textClient->stop();
    textClient->moqClient_.shutdown();
    if (textClient->logger_) {
      textClient->logger_->outputLogs();
    }
  });

  auto subFilter = flags2filter();
  auto params = authTokenParams();
  if (FLAGS_delivery_timeout > 0) {
    params.emplace_back(
        folly::to_underlying(TrackRequestParamKey::DELIVERY_TIMEOUT),
        FLAGS_delivery_timeout);
  }
  co_withExecutor(
      &eventBase,
      textClient->run(
          SubscribeRequest::make(
              moxygen::FullTrackName({std::move(ns), FLAGS_track_name}),
              0,
              GroupOrder::OldestFirst,
              FLAGS_forward,
              subFilter,
              params)))
      .start()
      .via(&eventBase)
      .thenTry([&handler, &textClient](const auto&) {
        handler.unreg();
        if (textClient->logger_) {
          textClient->logger_->outputLogs();
        }
      });
  eventBase.loop();
}
