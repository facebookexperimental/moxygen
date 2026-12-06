# Copyright (c) Meta Platforms, Inc. and affiliates.
# This source code is licensed under the Apache 2.0 license found in the
# LICENSE file in the root directory of this source tree.

cmake_minimum_required(VERSION 3.16)

# Pin CMAKE_OSX_SYSROOT to the CommandLineTools SDK BEFORE project() so the
# compiler probe records this sysroot. Setting it after project()/enable_
# language() doesn't reach the compiler's baked sysroot — which folly et al.
# pick up via xcrun-style discovery and bake into IMPORTED_LOCATION of
# exported target configs. The CommandLineTools SDK lives at a stable path
# present on every dev mac and CI runner, unlike the versioned
# /Applications/Xcode_X.Y.app/.../SDKs/MacOSX.sdk that xcrun resolves to on
# hosts with Xcode installed. Plain EXISTS check works on any host — the
# path is macOS-only.
if(EXISTS "/Library/Developer/CommandLineTools/SDKs/MacOSX.sdk")
    if(NOT DEFINED CMAKE_OSX_SYSROOT)
        set(CMAKE_OSX_SYSROOT
            "/Library/Developer/CommandLineTools/SDKs/MacOSX.sdk" CACHE PATH "")
    endif()
endif()

project(moxygen-standalone VERSION 1.0.0 LANGUAGES CXX C)

# Disable CMake user package registry to prevent picking up stale getdeps builds
set(CMAKE_FIND_USE_PACKAGE_REGISTRY OFF)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

# Required for glog 0.7+ compatibility
add_compile_definitions(GLOG_USE_GLOG_EXPORT)

# =============================================================================
# Options
# =============================================================================
option(BUILD_TESTS "Build tests" ON)
option(BUILD_SAMPLES "Build moxygen sample executables and test tools" ON)
option(BUILD_MOQTEST "Build the moqtest client, server and perf executables" ON)
option(BUILD_SHARED_LIBS "Build shared libraries (discouraged)" OFF)
option(BUNDLE_DEPS "Build all dep targets for artifact bundling" OFF)
# INSTALL_DEPS=ON builds and installs all transitive deps (folly, fizz, etc.)
# without requiring static system libs. Implied by BUNDLE_DEPS.
option(INSTALL_DEPS "Build and install all transitive dep targets" OFF)
option(BUILD_PICOQUIC "Build with picoquic transport support" ON)

# When ON, statically link glog/gflags into the bundled
# artifact. OFF (default) preserves the legacy behavior where these libs
# stay dynamic so consumers' find_package(Glog) etc. resolve to the same
# system .so. ON is intended for portable production tarballs that need to
# run across Ubuntu/Debian/RHEL releases without matching SONAMEs.
option(BUNDLE_DEPS_STATIC_SYSLIBS
    "Static-link glog/gflags in BUNDLE_DEPS artifact" OFF)

# Consumers of the resulting archives must build with the same -fsanitize= flags.
set(MOXYGEN_SANITIZER "" CACHE STRING
    "Sanitizer flavor(s) for all layers: asan, tsan, ubsan; combine with +")
if(MOXYGEN_SANITIZER)
    string(REPLACE "+" ";" _san_tokens "${MOXYGEN_SANITIZER}")
    set(_san_flags "")
    foreach(_san IN LISTS _san_tokens)
        if(_san STREQUAL "asan")
            list(APPEND _san_flags -fsanitize=address)
        elseif(_san STREQUAL "tsan")
            list(APPEND _san_flags -fsanitize=thread)
        elseif(_san STREQUAL "ubsan")
            list(APPEND _san_flags -fsanitize=undefined)
        else()
            message(FATAL_ERROR
                "MOXYGEN_SANITIZER: unknown token '${_san}' "
                "(expected asan, tsan, or ubsan)")
        endif()
    endforeach()
    if("asan" IN_LIST _san_tokens AND "tsan" IN_LIST _san_tokens)
        message(FATAL_ERROR "MOXYGEN_SANITIZER: asan and tsan cannot be combined")
    endif()
    add_compile_options(${_san_flags} -fno-omit-frame-pointer)
    add_link_options(${_san_flags})
endif()

# haberdashery only has assembly for x86_64 and aarch64 Linux.
set(_haberdashery_default OFF)
if(CMAKE_SYSTEM_NAME STREQUAL "Linux"
   AND CMAKE_SYSTEM_PROCESSOR MATCHES "^(x86_64|AMD64|aarch64|arm64)$")
    set(_haberdashery_default ON)
endif()
option(MOXYGEN_USE_HABERDASHERY
    "Use haberdashery for QUIC AES-128-GCM packet protection (Linux only)"
    ${_haberdashery_default})
# haberdashery is not in github_hashes, so its revision is pinned here.
set(HABERDASHERY_REV "13b6e1d445cb70ef7c448b98ea14954a8ca40b63"
    CACHE STRING "haberdashery git revision")

# =============================================================================
# Linking preferences
# =============================================================================

# When building artifacts for distribution, prefer static system libraries
# so the tarball consumers only need libc/libstdc++/libssl at runtime.
if(BUNDLE_DEPS)
    # MODULE-mode find_package() and find_library() respect this.
    # Linux only: macOS/homebrew doesn't ship .a for zlib, fmt, etc.
    if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
        set(CMAKE_FIND_LIBRARY_SUFFIXES ".a")
    endif()

    # sodium: prefer static on Linux (FetchContent deps handle their own)
    if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
        set(sodium_USE_STATIC_LIBS ON CACHE BOOL "" FORCE)
    endif()
    set(Boost_USE_STATIC_LIBS ON)
endif()

find_package(ZLIB REQUIRED)
find_library(ZSTD_LIBRARY NAMES zstd)
# Ubuntu 24.04 names the static lib libcares_static.a; seed the cache var so
# fbcode_builder's FindCares (NAMES cares only) accepts it under .a-only search.
find_library(CARES_LIBRARIES NAMES cares cares_static)

# =============================================================================
# Read pinned commit hashes from github_hashes (same as getdeps uses)
# =============================================================================
set(GITHUB_HASHES_DIR "${CMAKE_CURRENT_SOURCE_DIR}/../build/deps/github_hashes")

# Helper function to read commit hash from rev.txt file
function(read_rev_hash ORG PROJECT OUT_VAR)
    set(REV_FILE "${GITHUB_HASHES_DIR}/${ORG}/${PROJECT}-rev.txt")
    if(EXISTS "${REV_FILE}")
        # Re-run configure when a pin moves, so FetchContent re-resolves the dep
        # instead of silently building the previously fetched revision.
        set_property(DIRECTORY APPEND PROPERTY
            CMAKE_CONFIGURE_DEPENDS "${REV_FILE}")
        file(READ "${REV_FILE}" REV_CONTENT)
        # Format: "Subproject commit <40-char-hash>"
        string(
            REGEX MATCH "Subproject commit ([a-fA-F0-9]+)"
            _ "${REV_CONTENT}"
        )
        if(CMAKE_MATCH_1)
            set(${OUT_VAR} "${CMAKE_MATCH_1}" PARENT_SCOPE)
            message(STATUS "Using pinned ${PROJECT} rev: ${CMAKE_MATCH_1}")
        else()
            message(FATAL_ERROR "Failed to parse rev from ${REV_FILE}")
        endif()
    else()
        # The hashes export sometimes drops rev files; build tip instead.
        message(WARNING "Rev file not found: ${REV_FILE}; using main")
        set(${OUT_VAR} "main" PARENT_SCOPE)
    endif()
endfunction()

# Read all pinned revisions
read_rev_hash("facebook" "folly" FOLLY_REV)
read_rev_hash("facebookincubator" "fizz" FIZZ_REV)
read_rev_hash("facebook" "wangle" WANGLE_REV)
read_rev_hash("facebook" "mvfst" MVFST_REV)
read_rev_hash("facebook" "proxygen" PROXYGEN_REV)
read_rev_hash("openmoq" "picoquic" PICOQUIC_REV)

# =============================================================================
# System Dependencies (must be pre-installed)
# =============================================================================
list(APPEND CMAKE_MODULE_PATH
    "${CMAKE_CURRENT_SOURCE_DIR}/../build/fbcode_builder/CMake"
)

# On macOS, brew installs openssl@3 keg-only at a versioned Cellar path
# (e.g. /opt/homebrew/Cellar/openssl@3/3.6.2). find_package(OpenSSL) bakes
# that absolute path into IMPORTED_LOCATION of exported target configs
# (lib/cmake/*-targets.cmake), so any install tree from this build breaks
# after `brew upgrade openssl@3` moves the Cellar version. Steer
# find_package() through brew's stable opt-symlink so the embedded path
# survives brew upgrades.
if(APPLE AND NOT DEFINED OPENSSL_ROOT_DIR)
    execute_process(COMMAND brew --prefix
        OUTPUT_VARIABLE _brew_prefix
        OUTPUT_STRIP_TRAILING_WHITESPACE ERROR_QUIET)
    if(_brew_prefix AND EXISTS "${_brew_prefix}/opt/openssl@3")
        set(OPENSSL_ROOT_DIR "${_brew_prefix}/opt/openssl@3" CACHE PATH "")
    endif()
endif()

# Same brew-Cellar-versioning problem as openssl: find_package(Sodium) bakes
# /opt/homebrew/Cellar/libsodium/<version>/... into fizz-targets.cmake
# INTERFACE_INCLUDE_DIRECTORIES, so the install tree breaks after
# `brew upgrade libsodium`. Steer through brew's stable opt-symlink.
# Note: FindSodium.cmake (in build/fbcode_builder/CMake/) uses lowercase
# `sodium_*` cache variables (sodium_INCLUDE_DIR, sodium_LIBRARY_RELEASE),
# not the FindOpenSSL-style uppercase convention.
if(APPLE AND (NOT DEFINED sodium_INCLUDE_DIR OR NOT DEFINED sodium_LIBRARY_RELEASE))
    if(NOT DEFINED _brew_prefix)
        execute_process(COMMAND brew --prefix
            OUTPUT_VARIABLE _brew_prefix
            OUTPUT_STRIP_TRAILING_WHITESPACE ERROR_QUIET)
    endif()
    if(_brew_prefix AND EXISTS "${_brew_prefix}/opt/libsodium")
        if(NOT DEFINED sodium_INCLUDE_DIR)
            set(sodium_INCLUDE_DIR
                "${_brew_prefix}/opt/libsodium/include" CACHE PATH "")
        endif()
        if(NOT DEFINED sodium_LIBRARY_RELEASE)
            set(sodium_LIBRARY_RELEASE
                "${_brew_prefix}/opt/libsodium/lib/libsodium.dylib"
                CACHE FILEPATH "")
        endif()
    endif()
endif()

find_package(Threads REQUIRED)
find_package(OpenSSL REQUIRED)
# Other deps' include dirs can hold headers from a different OpenSSL.
include_directories(BEFORE SYSTEM ${OPENSSL_INCLUDE_DIR})

# Default (BUNDLE_DEPS_STATIC_SYSLIBS=OFF): prefer .so for these libs so
# folly-targets.cmake hardcodes .so paths. Consumers' own find_package(Glog)
# then resolve to the same .so — no dual-linkage under ASAN.
# BUNDLE_DEPS_STATIC_SYSLIBS=ON: omit the override so the BUNDLE_DEPS
# .a preference applies, statically linking glog/gflags
# into the artifact for cross-distro portability.
if(BUNDLE_DEPS AND CMAKE_SYSTEM_NAME STREQUAL "Linux"
        AND NOT BUNDLE_DEPS_STATIC_SYSLIBS)
    set(_saved_suffixes "${CMAKE_FIND_LIBRARY_SUFFIXES}")
    set(CMAKE_FIND_LIBRARY_SUFFIXES ".so;.a")
endif()
find_package(gflags CONFIG REQUIRED)
find_package(Glog REQUIRED)
if(BUNDLE_DEPS AND CMAKE_SYSTEM_NAME STREQUAL "Linux"
        AND NOT BUNDLE_DEPS_STATIC_SYSLIBS)
    set(CMAKE_FIND_LIBRARY_SUFFIXES "${_saved_suffixes}")
endif()
find_package(Boost 1.70 REQUIRED COMPONENTS context regex)
find_package(ZLIB REQUIRED)
find_package(Zstd REQUIRED)
find_package(LibEvent REQUIRED)
find_package(Sodium REQUIRED)

# Check for libunwind to decide if we need lzma for symbolization.
# When BUNDLE_DEPS is on, CMAKE_FIND_LIBRARY_SUFFIXES=".a" would cause
# folly to pick up libunwind.a which on Ubuntu/Debian x86_64 is not
# compiled with -fPIC (PIE link failure). Find it here with .so preference
# so the result is cached; folly's internal find_package(LibUnwind) is
# then skipped via _FETCHCONTENT_PROVIDED_DEPS below.
if(BUNDLE_DEPS AND CMAKE_SYSTEM_NAME STREQUAL "Linux")
    set(_saved_find_suffixes "${CMAKE_FIND_LIBRARY_SUFFIXES}")
    set(CMAKE_FIND_LIBRARY_SUFFIXES ".so;.a")
    find_package(LibUnwind QUIET)
    set(CMAKE_FIND_LIBRARY_SUFFIXES "${_saved_find_suffixes}")
else()
    find_package(LibUnwind QUIET)
endif()

# =============================================================================
# FetchContent: Meta OSS Dependencies (using pinned hashes)
# =============================================================================
include(FetchContent)
set(FETCHCONTENT_QUIET OFF)

# googletest 1.12+ required for move-only WillOnce support
# (Ubuntu 22.04 ships 1.11 which doesn't support this)
if(BUILD_TESTS)
    # Try to find system googletest first. CONFIG mode only: consumers of the
    # installed tree (e.g. moqx) do find_package(GTest REQUIRED CONFIG), so a
    # module-mode-only system googletest (libs/headers without cmake package
    # config) must not short-circuit the FetchContent bundling below.
    find_package(GTest 1.12.1 QUIET CONFIG)

    if(GTest_FOUND)
        message(STATUS "Using system googletest ${GTest_VERSION}")
        include(GoogleTest)
    else()
        message(STATUS
            "System googletest not found or too old, using FetchContent"
        )
        FetchContent_Declare(googletest
            GIT_REPOSITORY https://github.com/google/googletest.git
            GIT_TAG release-1.12.1
        )
        set(gtest_force_shared_crt ON CACHE BOOL "" FORCE)
        # Required on Linux where GCC defaults to PIE executables;
        # without this, static libgmock.a/libgtest.a have non-PIC
        # relocations that fail to link into PIE binaries.
        set(CMAKE_POSITION_INDEPENDENT_CODE ON)
        FetchContent_MakeAvailable(googletest)
        # Ensure FetchContent googletest headers take precedence over homebrew
        target_include_directories(gtest BEFORE INTERFACE
            $<BUILD_INTERFACE:${googletest_SOURCE_DIR}/googletest/include>)
        target_include_directories(gmock BEFORE INTERFACE
            $<BUILD_INTERFACE:${googletest_SOURCE_DIR}/googlemock/include>)
        # Provide GoogleTest module (for gtest_add_tests) since
        # find_package(GTest/GMock) is skipped for FetchContent-provided deps.
        include(GoogleTest)
    endif()
endif()

# Save original BUILD_TESTS/BUILD_SAMPLES/BUILD_TESTING values, then disable for fetched dependencies
set(_MOXYGEN_BUILD_TESTS ${BUILD_TESTS})
set(_MOXYGEN_BUILD_SAMPLES ${BUILD_SAMPLES})
set(_MOXYGEN_BUILD_TESTING ${BUILD_TESTING})
set(BUILD_TESTS OFF CACHE BOOL "" FORCE)
set(BUILD_EXAMPLES OFF CACHE BOOL "" FORCE)
set(BUILD_SAMPLES OFF CACHE BOOL "" FORCE)
set(BUILD_TESTING OFF CACHE BOOL "" FORCE)

message(STATUS "Fetching Meta OSS dependencies using pinned revisions...")

# fast_float is a header-only library required by folly
FetchContent_Declare(fast_float
    GIT_REPOSITORY https://github.com/fastfloat/fast_float.git
    GIT_TAG v8.0.0
    GIT_SHALLOW ON
)
FetchContent_GetProperties(fast_float)
if(NOT fast_float_POPULATED)
    FetchContent_Populate(fast_float)
endif()
set(FASTFLOAT_INCLUDE_DIR
    "${fast_float_SOURCE_DIR}/include" CACHE PATH "" FORCE)

# fmt: build from source to guarantee static libfmt.a.
# Ubuntu 22.04's libfmt-dev only ships .so; CONFIG-mode find_package
# hardcodes .so paths, so CMAKE_FIND_LIBRARY_SUFFIXES can't help.
set(_FMT_REV 12.1.0)
FetchContent_Declare(fmt
    GIT_REPOSITORY https://github.com/fmtlib/fmt.git
    GIT_TAG ${_FMT_REV}
)

# Allow overriding folly repo/rev via -DFOLLY_REPO_OVERRIDE and
# -DFOLLY_REV_OVERRIDE
set(FOLLY_REPO_OVERRIDE "" CACHE STRING "Override folly git repository URL")
set(FOLLY_REV_OVERRIDE "" CACHE STRING "Override folly git revision")
if(FOLLY_REPO_OVERRIDE)
    set(_FOLLY_REPO "${FOLLY_REPO_OVERRIDE}")
else()
    set(_FOLLY_REPO "https://github.com/facebook/folly.git")
endif()
if(FOLLY_REV_OVERRIDE)
    set(_FOLLY_REV "${FOLLY_REV_OVERRIDE}")
else()
    set(_FOLLY_REV "${FOLLY_REV}")
endif()

FetchContent_Declare(folly
    GIT_REPOSITORY ${_FOLLY_REPO}
    GIT_TAG ${_FOLLY_REV}
)

# Allow overriding fizz repo/rev via -DFIZZ_REPO_OVERRIDE and
# -DFIZZ_REV_OVERRIDE
set(FIZZ_REPO_OVERRIDE "" CACHE STRING "Override fizz git repository URL")
set(FIZZ_REV_OVERRIDE "" CACHE STRING "Override fizz git revision")
if(FIZZ_REPO_OVERRIDE)
    set(_FIZZ_REPO "${FIZZ_REPO_OVERRIDE}")
else()
    set(_FIZZ_REPO "https://github.com/facebookincubator/fizz.git")
endif()
if(FIZZ_REV_OVERRIDE)
    set(_FIZZ_REV "${FIZZ_REV_OVERRIDE}")
else()
    set(_FIZZ_REV "${FIZZ_REV}")
endif()

FetchContent_Declare(fizz
    GIT_REPOSITORY ${_FIZZ_REPO}
    GIT_TAG ${_FIZZ_REV}
)

# Allow overriding wangle repo/rev via -DWANGLE_REPO_OVERRIDE and
# -DWANGLE_REV_OVERRIDE
set(WANGLE_REPO_OVERRIDE "" CACHE STRING "Override wangle git repository URL")
set(WANGLE_REV_OVERRIDE "" CACHE STRING "Override wangle git revision")
if(WANGLE_REPO_OVERRIDE)
    set(_WANGLE_REPO "${WANGLE_REPO_OVERRIDE}")
else()
    set(_WANGLE_REPO "https://github.com/facebook/wangle.git")
endif()
if(WANGLE_REV_OVERRIDE)
    set(_WANGLE_REV "${WANGLE_REV_OVERRIDE}")
else()
    set(_WANGLE_REV "${WANGLE_REV}")
endif()

FetchContent_Declare(wangle
    GIT_REPOSITORY ${_WANGLE_REPO}
    GIT_TAG ${_WANGLE_REV}
)

# Allow overriding mvfst repo/rev via -DMVFST_REPO_OVERRIDE and
# -DMVFST_REV_OVERRIDE
set(MVFST_REPO_OVERRIDE "" CACHE STRING "Override mvfst git repository URL")
set(MVFST_REV_OVERRIDE "" CACHE STRING "Override mvfst git revision")
if(MVFST_REPO_OVERRIDE)
    set(_MVFST_REPO "${MVFST_REPO_OVERRIDE}")
else()
    set(_MVFST_REPO "https://github.com/facebook/mvfst.git")
endif()
if(MVFST_REV_OVERRIDE)
    set(_MVFST_REV "${MVFST_REV_OVERRIDE}")
else()
    set(_MVFST_REV "${MVFST_REV}")
endif()

FetchContent_Declare(mvfst
    GIT_REPOSITORY ${_MVFST_REPO}
    GIT_TAG ${_MVFST_REV}
)

if(MOXYGEN_USE_HABERDASHERY)
    FetchContent_Declare(haberdashery
        GIT_REPOSITORY https://github.com/facebookincubator/haberdashery.git
        GIT_TAG ${HABERDASHERY_REV}
    )
endif()

# Allow overriding proxygen repo/rev via -DPROXYGEN_REPO_OVERRIDE and
# -DPROXYGEN_REV_OVERRIDE
set(PROXYGEN_REPO_OVERRIDE ""
    CACHE STRING "Override proxygen git repository URL")
set(PROXYGEN_REV_OVERRIDE "" CACHE STRING "Override proxygen git revision")
if(PROXYGEN_REPO_OVERRIDE)
    set(_PROXYGEN_REPO "${PROXYGEN_REPO_OVERRIDE}")
else()
    set(_PROXYGEN_REPO "https://github.com/facebook/proxygen.git")
endif()
if(PROXYGEN_REV_OVERRIDE)
    set(_PROXYGEN_REV "${PROXYGEN_REV_OVERRIDE}")
else()
    set(_PROXYGEN_REV "${PROXYGEN_REV}")
endif()

FetchContent_Declare(proxygen
    GIT_REPOSITORY ${_PROXYGEN_REPO}
    GIT_TAG ${_PROXYGEN_REV}
)

if(BUILD_PICOQUIC)
    # Pinned to a SHA on openmoq/picoquic main; auto-bumped by
    # .github/workflows/omoq-picoquic-bump.yml (opens a PR when the pin
    # falls behind openmoq/picoquic main; CI gates the merge).
    FetchContent_Declare(picoquic
        GIT_REPOSITORY https://github.com/openmoq/picoquic.git
        GIT_TAG ${PICOQUIC_REV}
    )
endif()


# Override find_package for deps we provide via FetchContent, since sub-projects
# (fizz, wangle, mvfst, proxygen) call find_package(folly),
# find_package(fizz), etc.
# which would fail because these aren't installed — they're in-tree targets.
# Also skip optional compression codecs not needed for moxygen.
# Skip lzma unless libunwind is available (lzma is used for symbolization).
set(_FETCHCONTENT_PROVIDED_DEPS folly fizz wangle mvfst proxygen GTest GMock
    BZip2 LZ4 Snappy glog Glog fmt Fmt)
if(BUILD_PICOQUIC)
    list(APPEND _FETCHCONTENT_PROVIDED_DEPS picoquic)
endif()
# When BUNDLE_DEPS is on, we already found libunwind with .so preference
# above. Skip folly's internal re-find to prevent it picking up .a.
if(BUNDLE_DEPS)
    list(APPEND _FETCHCONTENT_PROVIDED_DEPS LibUnwind)
endif()
if(NOT LibUnwind_FOUND)
    list(APPEND _FETCHCONTENT_PROVIDED_DEPS LibLZMA)
    message(STATUS "LibUnwind not found, disabling lzma")
else()
    message(STATUS "LibUnwind found, enabling lzma for symbolization")
endif()
macro(find_package PKG_NAME)
    list(FIND _FETCHCONTENT_PROVIDED_DEPS "${PKG_NAME}" _fc_idx)
    if(_fc_idx GREATER -1)
        # Skip — already provided by FetchContent add_subdirectory
    else()
        _find_package(${ARGV})
    endif()
endmacro()

include(${CMAKE_CURRENT_SOURCE_DIR}/apply-patches.cmake)

# --- Logging backend for bundled Meta deps (openmoq/moqx#339) ---
# Drive each dep's logging shim toward folly XLOG so the bundled standalone
# build produces a homogeneous xlog stack. Each cache var below is a
# forward-compatible no-op until the corresponding upstream shim lands AND
# the dep's rev pin advances past that merge:
#   - fizz:     facebookincubator/fizz#168  (LANDED)
#   - wangle:   facebook/wangle#252         (LANDED)
#   - mvfst:    facebook/mvfst#456          (LANDED)
#   - proxygen: afrind WIP, no PR yet       (add PRX_LOGGING_* here when up)
option(MOXYGEN_LOGGING_FOLLY_XLOG
       "Configure bundled Meta deps (fizz/wangle/mvfst) to use folly XLOG" ON)
if(MOXYGEN_LOGGING_FOLLY_XLOG)
    set(FIZZ_LOGGING_BACKEND "XLOG" CACHE STRING "" FORCE)
    set(WANGLE_LOGGING_BACKEND "XLOG" CACHE STRING "" FORCE)
    set(MVFST_LOGGING_BACKEND "XLOG" CACHE STRING "" FORCE)
endif()

# When BUNDLE_DEPS or INSTALL_DEPS is ON, build all dep targets so they can be
# installed. BUNDLE_DEPS additionally prefers static system libs for distribution.
if(BUNDLE_DEPS OR INSTALL_DEPS)
    set(_EXCLUDE_FLAG "")
else()
    set(_EXCLUDE_FLAG EXCLUDE_FROM_ALL)
endif()

# Each Meta dep uses CMAKE_INSTALL_DIR (CACHE STRING) for its cmake config
# install path. Since they all share the same variable name, the first one
# (folly) wins and the rest inherit "lib/cmake/folly". We force-set before
# each add_subdirectory so configs land in lib/cmake/<dep>/.
FetchContent_GetProperties(fmt)
if(NOT fmt_POPULATED)
    stash_dep_edits(fmt ${_FMT_REV})
    FetchContent_Populate(fmt)
    apply_dep_patches(fmt "${fmt_SOURCE_DIR}")
    # fmt 11+ installs only as the top-level project. folly's, proxygen's and
    # moxygen's export sets link fmt, so its target must be exported too.
    set(FMT_INSTALL ON CACHE BOOL "" FORCE)
    set(CMAKE_INSTALL_DIR "lib/cmake/fmt" CACHE STRING "" FORCE)
    add_subdirectory(${fmt_SOURCE_DIR} ${fmt_BINARY_DIR} ${_EXCLUDE_FLAG})
endif()
# Tell folly's folly-deps.cmake that fmt is already configured so it
# doesn't fall back to FindFmt.cmake (which would conflict with the
# ALIAS target created by fmt's own CMakeLists.txt).
set(fmt_FOUND TRUE)
set(fmt_CONFIG "${fmt_SOURCE_DIR}/CMakeLists.txt")

FetchContent_GetProperties(folly)
if(NOT folly_POPULATED)
    stash_dep_edits(folly ${_FOLLY_REV})
    FetchContent_Populate(folly)
    apply_dep_patches(folly "${folly_SOURCE_DIR}")
    set(CMAKE_INSTALL_DIR "lib/cmake/folly" CACHE STRING "" FORCE)
    # GCC builds 16-byte atomics as libatomic calls; folly's fallback needs none.
    set(FOLLY_ENABLE_ATOMIC_128 OFF CACHE BOOL "")
    # Root this dep's XLOG categories at its natural name (folly.*, fizz.*, ...)
    # instead of the absolute build path, by rewriting __FILE__ from the consumer
    # side — we don't own these deps' CMakeLists. -fmacro-prefix-map, not
    # -ffile-prefix-map: debug-info paths stay intact and the maps stack.
    add_compile_options(-fmacro-prefix-map=${folly_SOURCE_DIR}/=)
    add_subdirectory(${folly_SOURCE_DIR} ${folly_BINARY_DIR} ${_EXCLUDE_FLAG})
endif()

FetchContent_GetProperties(fizz)
if(NOT fizz_POPULATED)
    stash_dep_edits(fizz ${_FIZZ_REV})
    FetchContent_Populate(fizz)
    apply_dep_patches(fizz "${fizz_SOURCE_DIR}")
    set(CMAKE_INSTALL_DIR "lib/cmake/fizz" CACHE STRING "" FORCE)
    # Root fizz XLOG categories at fizz.* (see folly block above).
    add_compile_options(-fmacro-prefix-map=${fizz_SOURCE_DIR}/=)
    add_subdirectory(${fizz_SOURCE_DIR}/fizz ${fizz_BINARY_DIR} ${_EXCLUDE_FLAG})
endif()

FetchContent_GetProperties(wangle)
if(NOT wangle_POPULATED)
    stash_dep_edits(wangle ${_WANGLE_REV})
    FetchContent_Populate(wangle)
    apply_dep_patches(wangle "${wangle_SOURCE_DIR}")
    set(CMAKE_INSTALL_DIR "lib/cmake/wangle" CACHE STRING "" FORCE)
    # Root wangle XLOG categories at wangle.* (see folly block above).
    add_compile_options(-fmacro-prefix-map=${wangle_SOURCE_DIR}/=)
    add_subdirectory(${wangle_SOURCE_DIR}/wangle ${wangle_BINARY_DIR} ${_EXCLUDE_FLAG})
endif()

if(MOXYGEN_USE_HABERDASHERY)
    FetchContent_GetProperties(haberdashery)
    if(NOT haberdashery_POPULATED)
        FetchContent_Populate(haberdashery)
        add_subdirectory(${haberdashery_SOURCE_DIR} ${haberdashery_BINARY_DIR}
            ${_EXCLUDE_FLAG})
    endif()
    if(NOT TARGET haberdashery::haberdashery)
        message(FATAL_ERROR
            "MOXYGEN_USE_HABERDASHERY: haberdashery has no assembly for "
            "${CMAKE_SYSTEM_NAME} ${CMAKE_SYSTEM_PROCESSOR}")
    endif()
    # A normal variable overrides mvfst's option() under CMP0077 and leaves
    # the cache alone, so that a user's MVFST_USE_HABERDASHERY applies when
    # this is off.
    set(MVFST_USE_HABERDASHERY ON)
endif()

FetchContent_GetProperties(mvfst)
if(NOT mvfst_POPULATED)
    stash_dep_edits(mvfst ${_MVFST_REV})
    FetchContent_Populate(mvfst)
    apply_dep_patches(mvfst "${mvfst_SOURCE_DIR}")
    # mvfst uses CMAKE_INSTALL_MODULE_DIR, not CMAKE_INSTALL_DIR — no conflict
    # mvfst's tree is rooted at quic/; map it to quic/mvfst/ so it lands on the
    # documented quic.mvfst.* root rather than claiming a bare quic.*.
    add_compile_options(-fmacro-prefix-map=${mvfst_SOURCE_DIR}/quic/=quic/mvfst/)
    add_subdirectory(${mvfst_SOURCE_DIR} ${mvfst_BINARY_DIR} ${_EXCLUDE_FLAG})
endif()

FetchContent_GetProperties(proxygen)
if(NOT proxygen_POPULATED)
    stash_dep_edits(proxygen ${_PROXYGEN_REV})
    FetchContent_Populate(proxygen)
    apply_dep_patches(proxygen "${proxygen_SOURCE_DIR}")
    set(CMAKE_INSTALL_DIR "lib/cmake/proxygen" CACHE STRING "" FORCE)
    # Root proxygen XLOG categories at proxygen.* (see folly block above).
    add_compile_options(-fmacro-prefix-map=${proxygen_SOURCE_DIR}/=)
    add_subdirectory(${proxygen_SOURCE_DIR} ${proxygen_BINARY_DIR} ${_EXCLUDE_FLAG})
endif()

if(BUILD_PICOQUIC)
    # Save and override settings for picoquic build
    set(_SAVED_BUILD_TESTING ${BUILD_TESTING})
    set(BUILD_TESTING OFF CACHE BOOL "" FORCE)
    set(PICOQUIC_FETCH_PTLS ON CACHE BOOL "Build picotls from source" FORCE)
    if(MOXYGEN_SANITIZER OR CMAKE_BUILD_TYPE STREQUAL "Debug")
        # Sharded servers rely on each picoquic_quic_t being touched only by
        # its own thread; this aborts on the first violation.
        set(WITH_THREAD_CHECK ON CACHE BOOL "" FORCE)
    endif()

    FetchContent_GetProperties(picoquic)
    if(NOT picoquic_POPULATED)
        FetchContent_Populate(picoquic)
        # No EXCLUDE_FROM_ALL: picoquic's own install rules must be reachable
        # so that picoquic-core and picotls libs are installed alongside moxygen.
        add_subdirectory(${picoquic_SOURCE_DIR} ${picoquic_BINARY_DIR})
    endif()

    set(BUILD_TESTING ${_SAVED_BUILD_TESTING} CACHE BOOL "" FORCE)
endif()

# =============================================================================
# Moxygen
# =============================================================================
# Re-enable tests and samples for moxygen itself
set(BUILD_TESTS ${_MOXYGEN_BUILD_TESTS} CACHE BOOL "" FORCE)
set(BUILD_SAMPLES ${_MOXYGEN_BUILD_SAMPLES} CACHE BOOL "" FORCE)
set(BUILD_TESTING ${_MOXYGEN_BUILD_TESTING} CACHE BOOL "" FORCE)

# Set MOXYGEN_FBCODE_ROOT to match what main CMakeLists.txt expects
set(MOXYGEN_FBCODE_ROOT ${CMAKE_CURRENT_SOURCE_DIR}/..)

# Include the compile options setup
include(CheckCXXCompilerFlag)
list(APPEND _MOXYGEN_COMMON_COMPILE_OPTIONS -Wall -Wextra)
CHECK_CXX_COMPILER_FLAG(-Wno-unused-parameter COMPILER_HAS_W_UNUSED_PARAMETER)
if(COMPILER_HAS_W_UNUSED_PARAMETER)
    list(APPEND _MOXYGEN_COMMON_COMPILE_OPTIONS -Wno-unused-parameter)
endif()

# Add moxygen cmake modules to path and include test helper
list(APPEND CMAKE_MODULE_PATH
    "${CMAKE_CURRENT_SOURCE_DIR}/../cmake"
    "${CMAKE_CURRENT_SOURCE_DIR}/../build/fbcode_builder/CMake"
)
include(MoxygenFunctions)
if(BUILD_TESTS)
    include(MoxygenTest)
endif()

# Include moxygen's main CMakeLists.txt
# Root moxygen's own XLOG categories at moxygen.* here too: this build adds the
# inner moxygen/ dir directly, so the repo-root CMakeLists.txt that sets
# FOLLY_XLOG_STRIP_PREFIXES is never processed. Strip the repo root, not the
# inner moxygen/ dir — sources are <repo>/moxygen/MoQSession.cpp, so the leading
# moxygen/ component has to survive.
get_filename_component(_MOXYGEN_REPO_ROOT
  "${CMAKE_CURRENT_SOURCE_DIR}/.." ABSOLUTE)
add_compile_options(-fmacro-prefix-map=${_MOXYGEN_REPO_ROOT}/=)
add_subdirectory(${CMAKE_CURRENT_SOURCE_DIR}/../moxygen moxygen)

moxygen_install_headers(moxygen ${CMAKE_CURRENT_SOURCE_DIR}/../moxygen)

# Smoke tests that drive the built binaries; each registers only when its
# binaries are built.
if(BUILD_TESTS)
  enable_testing()
  add_subdirectory(test)
endif()

# =============================================================================
# Installation (mirrors main CMakeLists.txt)
# =============================================================================
set(LIB_INSTALL_DIR "lib" CACHE STRING "Library install directory")
set(_MOXYGEN_CMAKE_INSTALL_DIR "${LIB_INSTALL_DIR}/cmake/moxygen/")

install(
    EXPORT moxygen-exports
    FILE moxygen-targets.cmake
    NAMESPACE moxygen::
    DESTINATION ${_MOXYGEN_CMAKE_INSTALL_DIR}
)

include(CMakePackageConfigHelpers)
configure_package_config_file(
    ${CMAKE_CURRENT_SOURCE_DIR}/../cmake/moxygen-config.cmake.in
    ${CMAKE_CURRENT_BINARY_DIR}/moxygen-config.cmake
    INSTALL_DESTINATION ${_MOXYGEN_CMAKE_INSTALL_DIR}
)
install(
    FILES ${CMAKE_CURRENT_BINARY_DIR}/moxygen-config.cmake
    DESTINATION ${_MOXYGEN_CMAKE_INSTALL_DIR}
)
