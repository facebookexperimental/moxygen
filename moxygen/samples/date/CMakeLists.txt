# Copyright (c) Meta Platforms, Inc. and affiliates.
# This source code is licensed under the Apache 2.0 license found in the
# LICENSE file in the root directory of this source tree.

# Date
add_executable(
  moqdateserver
  MoQDateServerMain.cpp
  MoQDateServer.cpp
)
set_target_properties(
  moqdateserver
  PROPERTIES
    BUILD_RPATH ${DEPS_LIBRARIES_DIR}
    INSTALL_RPATH ${DEPS_LIBRARIES_DIR}
)
target_include_directories(
  moqdateserver PUBLIC $<BUILD_INTERFACE:${MOXYGEN_FBCODE_ROOT}>
)
target_compile_options(
  moqdateserver PRIVATE
  ${_MOXYGEN_COMMON_COMPILE_OPTIONS}
)
target_link_libraries(
  moqdateserver PUBLIC
  moxygen_events_moq_folly_executor_impl
  moxygen_mlog_file_mlogger
  moxygen_moq_qmux_server
  moxygen_moq_server
  moxygen_moq_webtransport_client
  moxygen_moqclient
  moxygen_qmux_utils
  moxygen_relay_moq_subscription_forwarder
  moxygen_relay_moq_relay_client
  moxygen_samples_util_qmux_relay_utils
  moxygen_util_signal_handler
  Folly::folly_futures_core
)

install(
    TARGETS moqdateserver
    EXPORT moxygen-exports
    ARCHIVE DESTINATION ${LIB_INSTALL_DIR}
    LIBRARY DESTINATION ${LIB_INSTALL_DIR}
)
