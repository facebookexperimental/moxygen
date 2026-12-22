/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <folly/container/IntrusiveList.h>
#include <folly/coro/Promise.h>
#include <folly/coro/Timeout.h>

namespace moxygen {

class TimedBaton {
 public:
  TimedBaton() {
    reset();
  }

  void reset() {
    std::tie(promise_, future_) = folly::coro::makePromiseContract<void>();
  }

  folly::coro::movable_task<void> wait(
      std::chrono::milliseconds timeout,
      folly::Timekeeper* tk = nullptr) {
    return folly::coro::timeout(std::move(future_), timeout, tk);
  }

  folly::coro::Future<void> wait() {
    return std::move(future_);
  }

  void signal() {
    promise_.setValue();
  }

  void cancel() {
    promise_.setException(folly::OperationCancelled());
  }

 private:
  folly::coro::Promise<void> promise_;
  folly::coro::Future<void> future_;
};

// A coroutine waiting for a one-shot signal.  The waiting frame owns it, so any
// unwind deregisters it.
struct TimedBatonWaiter {
  TimedBaton baton;
  folly::IntrusiveListHook hook;
};
using TimedBatonWaiterList =
    folly::IntrusiveList<TimedBatonWaiter, &TimedBatonWaiter::hook>;

// Each waiter leaves the list before it is woken.
template <typename WaiterList>
void signalAll(WaiterList& waiters) {
  while (!waiters.empty()) {
    auto& waiter = waiters.front();
    waiters.pop_front();
    waiter.baton.signal();
  }
}

inline void cancelAll(TimedBatonWaiterList& waiters) {
  while (!waiters.empty()) {
    auto& waiter = waiters.front();
    waiters.pop_front();
    waiter.baton.cancel();
  }
}

} // namespace moxygen
