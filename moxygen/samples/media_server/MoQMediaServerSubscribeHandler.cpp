/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <moxygen/samples/media_server/MoQMediaServer.h>

namespace moxygen::media_server {

std::shared_ptr<Subscriber> makeMediaServerSubscribeHandler(
    const std::shared_ptr<MoQSession>&) {
  return nullptr;
}

} // namespace moxygen::media_server
