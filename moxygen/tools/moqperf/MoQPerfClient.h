/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <moxygen/MoQClient.h>
#include <moxygen/Subscriber.h>
#include <moxygen/events/MoQFollyExecutorImpl.h>
#include <moxygen/tools/moqperf/MoQPerfParams.h>

#include <utility>

namespace moxygen {

class MoQPerfClientSubgroupConsumer : public SubgroupConsumer {
 public:
  explicit MoQPerfClientSubgroupConsumer(
      std::function<void(uint64_t)> dataSentFn)
      : SubgroupConsumer(), dataSentFn_(std::move(dataSentFn)) {}

  folly::Expected<folly::Unit, MoQPublishError> object(
      uint64_t /* objectID */,
      Payload payload,
      Extensions /* extensions */,
      bool /* finSubgroup */) override {
    dataSentFn_(payload->computeChainDataLength());
    return folly::Unit();
  }

  folly::Expected<folly::Unit, MoQPublishError> beginObject(
      uint64_t /* objectID */,
      uint64_t /* length */,
      Payload initialPayload,
      Extensions /* extensions */) override {
    dataSentFn_(initialPayload->computeChainDataLength());
    return folly::Unit();
  }

  folly::Expected<ObjectPublishStatus, MoQPublishError> objectPayload(
      Payload payload,
      bool /* finSubgroup */) override {
    dataSentFn_(payload->computeChainDataLength());
    return ObjectPublishStatus::DONE;
  }

  folly::Expected<folly::Unit, MoQPublishError> endOfGroup(
      uint64_t /* endOfGroupObjectID */) override {
    return folly::Unit();
  }

  folly::Expected<folly::Unit, MoQPublishError> endOfTrackAndGroup(
      uint64_t /* endOfTrackObjectID */) override {
    return folly::Unit();
  }

  folly::Expected<folly::Unit, MoQPublishError> endOfSubgroup() override {
    return folly::Unit();
  }

  void reset(ResetStreamErrorCode /* error */) override {}

 private:
  std::function<void(uint64_t)> dataSentFn_;
};

class MoQPerfClientTrackConsumer : public TrackConsumer {
 public:
  folly::Expected<folly::Unit, MoQPublishError> setTrackAlias(
      TrackAlias) override {
    return folly::unit;
  }

  folly::Expected<std::shared_ptr<SubgroupConsumer>, MoQPublishError>
  beginSubgroup(
      uint64_t /* groupID */,
      uint64_t /* subgroupID */,
      Priority /* priority */,
      BeginSubgroupOptions /* options */ = {}) override {
    return std::make_shared<MoQPerfClientSubgroupConsumer>(
        [this](uint64_t inc) { dataSent_ += inc; });
  }

  folly::Expected<folly::SemiFuture<folly::Unit>, MoQPublishError>
  awaitStreamCredit() override {
    return folly::Unit();
  }

  folly::Expected<folly::Unit, MoQPublishError> objectStream(
      const ObjectHeader& /* header */,
      Payload payload,
      bool /* lastInGroup */ = false) override {
    dataSent_ += payload->computeChainDataLength();
    return folly::Unit();
  }

  folly::Expected<folly::Unit, MoQPublishError> datagram(
      const ObjectHeader& /* header */,
      Payload payload,
      bool /* lastInGroup */ = false) override {
    dataSent_ += payload->computeChainDataLength();
    return folly::Unit();
  }

  folly::Expected<folly::Unit, MoQPublishError> publishDone(
      PublishDone /* pubDone */) override {
    return folly::Unit();
  }

  uint64_t getDataSent() {
    return dataSent_;
  }

 private:
  uint64_t dataSent_{0};
};

class MoQPerfClientFetchConsumer : public FetchConsumer {
 public:
  folly::Expected<folly::Unit, MoQPublishError> object(
      uint64_t groupID,
      uint64_t subgroupID,
      uint64_t objectID,
      Payload payload,
      Extensions extensions = noExtensions(),
      bool finFetch = false,
      bool forwardingPreferenceIsDatagram = false,
      std::optional<uint8_t> priority = std::nullopt) override;

  void incrementFetchDataSent(uint64_t amount);

  uint64_t getFetchDataSent();

  virtual void checkpoint() override;

  virtual folly::Expected<folly::Unit, MoQPublishError> beginObject(
      uint64_t groupID,
      uint64_t subgroupID,
      uint64_t objectID,
      uint64_t length,
      Payload initialPayload,
      Extensions extensions = noExtensions(),
      std::optional<uint8_t> priority = std::nullopt) override;

  virtual folly::Expected<ObjectPublishStatus, MoQPublishError> objectPayload(
      Payload payload,
      bool finSubgroup = false) override;

  virtual folly::Expected<folly::Unit, MoQPublishError> endOfGroup(
      uint64_t groupID,
      uint64_t subgroupID,
      uint64_t objectID,
      bool finFetch = false) override;

  virtual folly::Expected<folly::Unit, MoQPublishError> endOfTrackAndGroup(
      uint64_t groupID,
      uint64_t subgroupID,
      uint64_t objectID) override;

  virtual folly::Expected<folly::Unit, MoQPublishError> endOfFetch() override;

  virtual void reset(ResetStreamErrorCode error) override;

  virtual folly::Expected<folly::SemiFuture<uint64_t>, MoQPublishError>
  awaitReadyToConsume() override;

 private:
  uint64_t fetchDataSent_{0};
};

class MoQPerfClient : public moxygen::Subscriber,
                      public std::enable_shared_from_this<MoQPerfClient> {
 public:
  MoQPerfClient(
      const folly::SocketAddress& peerAddr,
      folly::EventBase* evb,
      std::chrono::milliseconds connectTimeout,
      std::chrono::milliseconds transactionTimeout,
      std::shared_ptr<fizz::CertificateVerifier> verifier = nullptr);

  folly::coro::movable_task<void> connect();

  folly::coro::movable_task<MoQSession::SubscribeResult> subscribe(
      std::shared_ptr<MoQPerfClientTrackConsumer> trackConsumer,
      MoQPerfParams params);

  folly::coro::movable_task<MoQSession::FetchResult> fetch(
      std::shared_ptr<MoQPerfClientFetchConsumer> fetchConsumer,
      MoQPerfParams params);

  void drain();

 private:
  std::shared_ptr<moxygen::MoQFollyExecutorImpl> moqExecutor_;
  moxygen::MoQClient moqClient_;
  std::chrono::milliseconds connectTimeout_;
  std::chrono::milliseconds transactionTimeout_;
};

} // namespace moxygen
