cmake_minimum_required(VERSION 3.28)

# Dependencies come from the vcpkg manifest. Select the toolchain from
# VCPKG_ROOT unless the caller supplied one explicitly.
if(NOT DEFINED CMAKE_TOOLCHAIN_FILE)
    if("$ENV{VCPKG_ROOT}" STREQUAL "")
        message(FATAL_ERROR "VCPKG_ROOT is not set")
    endif()
    file(TO_CMAKE_PATH "$ENV{VCPKG_ROOT}" IOT_ENGINE_VCPKG_ROOT)
    set(CMAKE_TOOLCHAIN_FILE "${IOT_ENGINE_VCPKG_ROOT}/scripts/buildsystems/vcpkg.cmake"
        CACHE FILEPATH "Toolchain file selected from VCPKG_ROOT")
    if(NOT EXISTS "${CMAKE_TOOLCHAIN_FILE}")
        message(FATAL_ERROR "VCPKG_ROOT does not contain scripts/buildsystems/vcpkg.cmake: $ENV{VCPKG_ROOT}")
    endif()
    unset(IOT_ENGINE_VCPKG_ROOT)
endif()
# MSVC builds use the static runtime, so dependencies use the matching triplet.
if(CMAKE_HOST_WIN32 AND NOT DEFINED VCPKG_TARGET_TRIPLET)
    set(VCPKG_TARGET_TRIPLET x64-windows-static CACHE STRING "vcpkg target triplet")
endif()
if(CMAKE_HOST_SYSTEM_NAME STREQUAL "Linux")
    if(NOT DEFINED VCPKG_TARGET_TRIPLET)
        set(VCPKG_TARGET_TRIPLET x64-linux-musl CACHE STRING "vcpkg target triplet")
    endif()
    if(NOT DEFINED VCPKG_HOST_TRIPLET)
        set(VCPKG_HOST_TRIPLET x64-linux-musl CACHE STRING "vcpkg host triplet")
    endif()
    if(NOT DEFINED VCPKG_CHAINLOAD_TOOLCHAIN_FILE AND VCPKG_TARGET_TRIPLET STREQUAL "x64-linux-musl")
        set(VCPKG_CHAINLOAD_TOOLCHAIN_FILE "${CMAKE_CURRENT_SOURCE_DIR}/ports/cmake/llvm.cmake"
            CACHE FILEPATH "LLVM musl chainload toolchain")
    endif()
endif()
list(PREPEND VCPKG_OVERLAY_TRIPLETS "${CMAKE_CURRENT_SOURCE_DIR}/ports/cmake/triplets")
list(REMOVE_DUPLICATES VCPKG_OVERLAY_TRIPLETS)
list(PREPEND VCPKG_OVERLAY_PORTS "${CMAKE_CURRENT_SOURCE_DIR}/ports/vcpkg")
list(REMOVE_DUPLICATES VCPKG_OVERLAY_PORTS)
list(APPEND VCPKG_INSTALL_OPTIONS --no-print-usage)
list(REMOVE_DUPLICATES VCPKG_INSTALL_OPTIONS)

# ZLMediaKit and its Find*.cmake modules use CMAKE_BUILD_TYPE even with
# multi-config generators. Set the dependency-discovery configuration before
# project() loads the vcpkg toolchain, otherwise Visual Studio can bind Release
# targets to /MTd libraries from debug/lib.
if(CMAKE_GENERATOR MATCHES "Visual Studio|Xcode|Ninja Multi-Config")
    set(CMAKE_BUILD_TYPE "Release" CACHE STRING
        "Dependency-discovery configuration for multi-config generators" FORCE)
endif()

project(iot_engine VERSION 0.1.0 LANGUAGES C CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_CXX_SCAN_FOR_MODULES OFF)
if(MSVC)
    set(CMAKE_MSVC_RUNTIME_LIBRARY "MultiThreaded$<$<CONFIG:Debug>:Debug>")
endif()
if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    set(CMAKE_FIND_LIBRARY_SUFFIXES ".a")
endif()

include(CheckIncludeFile)
include(FetchContent)
include("${CMAKE_CURRENT_SOURCE_DIR}/ports/cmake/project-targets.cmake")

# CMAKE_COMPILE_WARNING_AS_ERROR is a CI policy for targets owned by this
# repository. Do not propagate it into fetched third-party targets.
set(IOT_ENGINE_COMPILE_WARNING_AS_ERROR "${CMAKE_COMPILE_WARNING_AS_ERROR}")
set(CMAKE_COMPILE_WARNING_AS_ERROR OFF)

set(RUVIA_ENABLE_POSTGRESQL ON CACHE BOOL "" FORCE)
set(RUVIA_ENABLE_REDIS ON CACHE BOOL "" FORCE)
set(RUVIA_ENABLE_HTTP2 OFF CACHE BOOL "" FORCE)
set(RUVIA_ENABLE_HTTP3 OFF CACHE BOOL "" FORCE)

# Ruvia resolves its packages from this project's vcpkg manifest.
# Ruvia v2.0.0 was reissued. Pin the release commit, not the movable tag.
FetchContent_Declare(ruvia
    URL https://github.com/hyird/Ruvia/archive/1638fcc5d9cb1c7bd1bea7f6b41f9dcdce35aa27.tar.gz
    URL_HASH SHA256=73e7bceaea4907cff85b0c8967b5b39994f64bd190ef845024bdd560bd682830)
FetchContent_MakeAvailable(ruvia)

FetchContent_Declare(nanopb
    URL https://github.com/nanopb/nanopb/archive/refs/tags/nanopb-0.4.9.2.tar.gz
    URL_HASH SHA256=324e5ef3e9bf2ac549e54f660f852943148f35629ebe88824eacfc37929168f9
    # The server uses the standard C++ Protobuf runtime. Fetch nanopb only for the
    # exact nanopb.proto option schema shared with the OpenWrt nanopb generator.
    SOURCE_SUBDIR _runtime_sources_only)
FetchContent_MakeAvailable(nanopb)

# ZLMediaKit's C SDK exposes PCM-to-AAC input only when FAAC is present. FAAC
# does not ship a CMake build or a vcpkg port, so build its upstream static
# library directly from the source list used by its own MSVC project.
FetchContent_Declare(faac_source
    # faac-1.31.1
    URL https://github.com/knik0/faac/archive/3aec0c1cef9442fe2f8eb86a5b475c68e94f3306.tar.gz
    URL_HASH SHA256=ad2b27ebeb8299b1603aeea8e8d1b37ba6bb8116bc7f33fec883795008424160)
FetchContent_MakeAvailable(faac_source)
add_library(faac STATIC
    "${faac_source_SOURCE_DIR}/libfaac/bitstream.c"
    "${faac_source_SOURCE_DIR}/libfaac/blockswitch.c"
    "${faac_source_SOURCE_DIR}/libfaac/channels.c"
    "${faac_source_SOURCE_DIR}/libfaac/fft.c"
    "${faac_source_SOURCE_DIR}/libfaac/filtbank.c"
    "${faac_source_SOURCE_DIR}/libfaac/frame.c"
    "${faac_source_SOURCE_DIR}/libfaac/huff2.c"
    "${faac_source_SOURCE_DIR}/libfaac/huffdata.c"
    "${faac_source_SOURCE_DIR}/libfaac/quantize.c"
    "${faac_source_SOURCE_DIR}/libfaac/stereo.c"
    "${faac_source_SOURCE_DIR}/libfaac/tns.c"
    "${faac_source_SOURCE_DIR}/libfaac/util.c")
target_include_directories(faac
    PUBLIC "${faac_source_SOURCE_DIR}/include"
    PRIVATE "${faac_source_SOURCE_DIR}/libfaac")
target_compile_definitions(faac PRIVATE PACKAGE_VERSION="1.31.1")
check_include_file("immintrin.h" IOT_ENGINE_HAVE_IMMINTRIN_H)
if(IOT_ENGINE_HAVE_IMMINTRIN_H)
    target_compile_definitions(faac PRIVATE HAVE_IMMINTRIN_H=1)
endif()
set_property(TARGET faac PROPERTY COMPILE_WARNING_AS_ERROR OFF)
if(MSVC)
    target_compile_definitions(faac PRIVATE _CRT_SECURE_NO_WARNINGS)
else()
    target_link_libraries(faac PUBLIC m)
endif()
set(FAAC_INCLUDE_DIR "${faac_source_SOURCE_DIR}/include" CACHE PATH "" FORCE)
set(FAAC_LIBRARY faac CACHE STRING "" FORCE)

# ZLMediaKit runs the GB28181 media data plane in its own EventPollerPool and
# WorkThreadPool. Link mk_api statically so the release remains one executable;
# linkage does not change the media worker isolation boundary.
set(ENABLE_API ON CACHE BOOL "" FORCE)
set(ENABLE_API_STATIC_LIB ON CACHE BOOL "" FORCE)
# These switches build separate ZLM executables/install surfaces, not embedded
# mk_api capabilities. Keep the application boundary on the C SDK only.
set(ENABLE_CXX_API OFF CACHE BOOL "" FORCE)
set(ENABLE_SERVER OFF CACHE BOOL "" FORCE)
set(ENABLE_TESTS OFF CACHE BOOL "" FORCE)
set(ENABLE_PLAYER OFF CACHE BOOL "" FORCE)
# These are auxiliary integration/debug surfaces rather than media codecs or
# protocols. iot-engine owns persistence through Ruvia/PostgreSQL and does not
# expose ZLM's Python, MySQL, allocator, or C++ API boundaries.
set(ENABLE_MYSQL OFF CACHE BOOL "" FORCE)
set(ENABLE_PYTHON OFF CACHE BOOL "" FORCE)
set(ENABLE_ASAN OFF CACHE BOOL "" FORCE)
set(ENABLE_MEM_DEBUG OFF CACHE BOOL "" FORCE)
set(ENABLE_JEMALLOC_STATIC OFF CACHE BOOL "" FORCE)
set(ENABLE_TCMALLOC OFF CACHE BOOL "" FORCE)
set(ENABLE_FAAC ON CACHE BOOL "" FORCE)
set(ENABLE_FFMPEG ON CACHE BOOL "" FORCE)
set(ENABLE_HLS ON CACHE BOOL "" FORCE)
set(ENABLE_MP4 ON CACHE BOOL "" FORCE)
set(ENABLE_RTPPROXY ON CACHE BOOL "" FORCE)
set(ENABLE_SRT ON CACHE BOOL "" FORCE)
set(ENABLE_SCTP ON CACHE BOOL "" FORCE)
set(ENABLE_WEBRTC ON CACHE BOOL "" FORCE)
set(ENABLE_OPENSSL ON CACHE BOOL "" FORCE)
set(ENABLE_X264 ON CACHE BOOL "" FORCE)
set(ENABLE_VIDEOSTACK ON CACHE BOOL "" FORCE)
set(ENABLE_OBJCOPY OFF CACHE BOOL "" FORCE)
set(DISABLE_REPORT ON CACHE BOOL "" FORCE)
FetchContent_Declare(zlmediakit
    GIT_REPOSITORY https://github.com/ZLMediaKit/ZLMediaKit.git
    GIT_TAG 4b07053aa5f6d35505e8c548c2a08a978143fcf1
    # A fixed commit stops being the shallow clone tip as upstream advances. Fetch the complete
    # history so clean CI checkouts can continue resolving this reproducible pin.
    GIT_SHALLOW FALSE
    # The pinned revision still records Gitee submodule URLs. Override only the selected
    # submodules at clone time so CI uses their GitHub mirrors without changing any pinned SHA.
    GIT_CONFIG
        submodule.ZLToolKit.url=https://github.com/ZLMediaKit/ZLToolKit.git
        submodule.3rdpart/jsoncpp.url=https://github.com/open-source-parsers/jsoncpp.git
        submodule.3rdpart/media-server.url=https://github.com/ireader/media-server.git
    GIT_SUBMODULES
        3rdpart/ZLToolKit
        3rdpart/jsoncpp
        3rdpart/media-server
    GIT_SUBMODULES_RECURSE TRUE
    PATCH_COMMAND
        "${CMAKE_COMMAND}"
        "-DSOURCE_DIR=<SOURCE_DIR>"
        -P "${CMAKE_CURRENT_SOURCE_DIR}/ports/cmake/patch-zlmediakit.cmake")

if(DEFINED CMAKE_MESSAGE_LOG_LEVEL)
    set(IOT_ENGINE_MESSAGE_LOG_LEVEL "${CMAKE_MESSAGE_LOG_LEVEL}")
    set(IOT_ENGINE_MESSAGE_LOG_LEVEL_DEFINED TRUE)
endif()
set(CMAKE_MESSAGE_LOG_LEVEL WARNING)
FetchContent_MakeAvailable(zlmediakit)
if(IOT_ENGINE_MESSAGE_LOG_LEVEL_DEFINED)
    set(CMAKE_MESSAGE_LOG_LEVEL "${IOT_ENGINE_MESSAGE_LOG_LEVEL}")
else()
    unset(CMAKE_MESSAGE_LOG_LEVEL)
endif()
unset(IOT_ENGINE_MESSAGE_LOG_LEVEL)
unset(IOT_ENGINE_MESSAGE_LOG_LEVEL_DEFINED)

# ZLMediaKit forces verbose makefiles on; restore concise project output after
# loading the dependency. Users can still request verbose output per build.
set(CMAKE_VERBOSE_MAKEFILE OFF CACHE BOOL
    "Show full compiler and linker commands" FORCE)

# Keep warnings from the pinned ZLMediaKit sources visible by default except
# for the specific MSVC diagnostics already audited in this revision. The
# project's own targets retain the compiler's complete warning set.
if(MSVC)
    target_compile_options(flv PRIVATE /wd4828)
    target_compile_options(mov PRIVATE /wd4828)
    target_compile_options(ZLToolKit PRIVATE /wd4244 /wd4297)
    target_compile_options(zlmediakit PRIVATE /wd4244 /wd4804)
    target_compile_options(ext-codec PRIVATE /wd4267)
    target_compile_options(srt PRIVATE /wd4244)
    target_compile_options(webrtc PRIVATE /wd4244 /wd4834)
endif()

set(CMAKE_COMPILE_WARNING_AS_ERROR "${IOT_ENGINE_COMPILE_WARNING_AS_ERROR}")
unset(IOT_ENGINE_COMPILE_WARNING_AS_ERROR)

get_target_property(IOT_ENGINE_ZLM_DEFINITIONS zlmediakit COMPILE_DEFINITIONS)
foreach(IOT_ENGINE_ZLM_FEATURE
        ENABLE_FAAC
        ENABLE_FFMPEG
        ENABLE_HLS
        ENABLE_MP4
        ENABLE_OPENSSL
        ENABLE_RTPPROXY
        ENABLE_SRT
        ENABLE_WEBRTC
        ENABLE_X264
        ENABLE_VIDEOSTACK)
    if(NOT "${IOT_ENGINE_ZLM_FEATURE}" IN_LIST IOT_ENGINE_ZLM_DEFINITIONS)
        message(FATAL_ERROR
            "Embedded ZLMediaKit feature was not enabled: ${IOT_ENGINE_ZLM_FEATURE}")
    endif()
endforeach()
get_target_property(IOT_ENGINE_ZLM_WEBRTC_DEFINITIONS webrtc COMPILE_DEFINITIONS)
if(NOT "ENABLE_SCTP" IN_LIST IOT_ENGINE_ZLM_WEBRTC_DEFINITIONS)
    message(FATAL_ERROR "Embedded ZLMediaKit WebRTC data channel support was not enabled")
endif()
unset(IOT_ENGINE_ZLM_DEFINITIONS)
unset(IOT_ENGINE_ZLM_WEBRTC_DEFINITIONS)
unset(IOT_ENGINE_ZLM_FEATURE)

target_compile_definitions(mk_api INTERFACE MediaKitApi_STATIC)
if(MSVC)
    # mk_common.h only includes the generated export header when this is set.
    # Without it, static consumers are incorrectly compiled with dllimport.
    target_compile_definitions(mk_api INTERFACE GENERATE_EXPORT)
endif()

# Imported targets found inside Ruvia and ZLMediaKit are directory-scoped;
# resolve the packages used directly by this project here.
find_package(OpenSSL 3.5 REQUIRED COMPONENTS SSL Crypto)
find_package(Protobuf CONFIG REQUIRED)
find_package(pugixml CONFIG REQUIRED)
find_package(spdlog CONFIG REQUIRED)

set(EDGENODE_PROTO_DIR "${CMAKE_CURRENT_SOURCE_DIR}/service/features/edge")
set(EDGENODE_GENERATED_DIR "${CMAKE_BINARY_DIR}/generated/edgenode")
set(EDGENODE_PROTO_SOURCE "${EDGENODE_PROTO_DIR}/edge.proto")
set(WEB_TERMINAL_PROTO_SOURCE "${EDGENODE_PROTO_DIR}/terminal/terminal.proto")
set(EDGENODE_NANOPB_PROTO_SOURCE
    "${nanopb_SOURCE_DIR}/generator/proto/nanopb.proto")
set(EDGENODE_PROTO_CPP "${EDGENODE_GENERATED_DIR}/edge.pb.cc")
set(EDGENODE_PROTO_H "${EDGENODE_GENERATED_DIR}/edge.pb.h")
set(EDGENODE_NANOPB_PROTO_CPP "${EDGENODE_GENERATED_DIR}/nanopb.pb.cc")
set(EDGENODE_NANOPB_PROTO_H "${EDGENODE_GENERATED_DIR}/nanopb.pb.h")
set(WEB_TERMINAL_PROTO_CPP "${EDGENODE_GENERATED_DIR}/terminal.pb.cc")
set(WEB_TERMINAL_PROTO_H "${EDGENODE_GENERATED_DIR}/terminal.pb.h")
add_custom_command(
    OUTPUT
        "${EDGENODE_PROTO_CPP}"
        "${EDGENODE_PROTO_H}"
        "${EDGENODE_NANOPB_PROTO_CPP}"
        "${EDGENODE_NANOPB_PROTO_H}"
        "${WEB_TERMINAL_PROTO_CPP}"
        "${WEB_TERMINAL_PROTO_H}"
    COMMAND "${CMAKE_COMMAND}" -E make_directory "${EDGENODE_GENERATED_DIR}"
    COMMAND protobuf::protoc
            "--cpp_out=${EDGENODE_GENERATED_DIR}"
            "--proto_path=${EDGENODE_PROTO_DIR}/terminal"
            "--proto_path=${EDGENODE_PROTO_DIR}"
            "--proto_path=${nanopb_SOURCE_DIR}/generator/proto"
            "${EDGENODE_PROTO_SOURCE}"
            "${WEB_TERMINAL_PROTO_SOURCE}"
            "${EDGENODE_NANOPB_PROTO_SOURCE}"
    DEPENDS
        "${EDGENODE_PROTO_SOURCE}"
        "${WEB_TERMINAL_PROTO_SOURCE}"
        "${EDGENODE_NANOPB_PROTO_SOURCE}"
        protobuf::protoc
    COMMENT "Generating edgenode C++ Protobuf protocol"
    VERBATIM)

add_library(edgenode-protocol STATIC
    "${EDGENODE_PROTO_CPP}"
    "${EDGENODE_NANOPB_PROTO_CPP}"
    "${WEB_TERMINAL_PROTO_CPP}")
target_include_directories(edgenode-protocol PUBLIC "${EDGENODE_GENERATED_DIR}")
target_link_libraries(edgenode-protocol PUBLIC protobuf::libprotobuf)
iot_engine_configure_target(edgenode-protocol)


add_library(iot-engine-foundation STATIC
    service/common/http/http.cpp
    service/common/types/uuid.cpp
    service/utils/crypto.cpp
    service/utils/expression.cpp
    service/utils/json.cpp
    service/utils/mqtt.cpp
    service/utils/network.cpp
    service/utils/payload.cpp
    service/utils/text.cpp)
target_include_directories(iot-engine-foundation PUBLIC
    "${CMAKE_CURRENT_SOURCE_DIR}")
target_link_libraries(iot-engine-foundation PUBLIC
    ruvia::web
    OpenSSL::Crypto)
iot_engine_configure_target(iot-engine-foundation)

add_library(iot-engine-schema STATIC
    service/config/schema.cpp)
target_include_directories(iot-engine-schema PUBLIC
    "${CMAKE_CURRENT_SOURCE_DIR}")
target_link_libraries(iot-engine-schema PUBLIC
    ruvia::db)
iot_engine_configure_target(iot-engine-schema)

add_library(iot-engine-core STATIC
    service/assembly/component_lifecycle.cpp
    service/infra/database/commit.cpp
    service/features/alert/alert.processor.cpp
    service/features/collector/collector.processor.cpp
    service/features/collector/collector.protocol.cpp
    service/features/collector/mqtt/mqtt.protocol.cpp
    service/features/configuration/configuration.processor.cpp
    service/features/configuration/configuration.runtime.cpp
    service/features/derived/derived.processor.cpp
    service/features/derived/derived.protocol.cpp
    service/features/derived/timer.processor.cpp
    service/features/ingest/ingest.processor.cpp
    service/features/live/hub/hub.processor.cpp
    service/features/live/live.runtime.cpp
    service/features/live/session/session.processor.cpp
    service/features/messaging/messaging.runtime.cpp
    service/features/messaging/outbox/outbox.processor.cpp
    service/features/observability/runtime_diagnostics.cpp
    service/features/open_access/access.runtime.cpp
    service/features/open_access/access_audit.cpp
    service/features/open_access/access_control.cpp
    service/features/open_access/delivery_catalog.cpp
    service/features/open_access/delivery_payload.cpp
    service/features/open_access/delivery_store.cpp
    service/features/open_access/event_dispatcher.cpp
    service/features/open_access/event_publisher.cpp
    service/features/open_access/mqtt.transport.cpp
    service/features/open_access/webhook.transport.cpp
    service/features/packet_log/expiry/expiry.processor.cpp
    service/features/packet_log/packet_log.transport.cpp
    service/features/telemetry/frame/frame.processor.cpp
    service/features/telemetry/latest/latest.processor.cpp
    service/features/telemetry/state/state.processor.cpp
    service/middleware/live/live.collection.cpp
    service/middleware/live/live.stream.cpp
    service/middleware/live/live.subscription.cpp
    service/modules/alert/listing/listing.service.cpp
    service/modules/alert/live/live.query.cpp
    service/modules/alert/record/record.service.cpp
    service/modules/alert/rule/rule.service.cpp
    service/modules/alert/template/template.service.cpp
    service/modules/alert/validation/validation.service.cpp
    service/modules/command/command.service.cpp
    service/modules/command/operations.service.cpp
    service/modules/debug/debug.service.cpp
    service/modules/device/debug/debug.service.cpp
    service/modules/device/device.service.cpp
    service/modules/device/device_validation.service.cpp
    service/modules/device/external_io/external_io.service.cpp
    service/modules/device/group/group.service.cpp
    service/modules/device/history/history.service.cpp
    service/modules/device/live/live.query.cpp
    service/modules/device/query/detail.query.cpp
    service/modules/device/query/query.service.cpp
    service/modules/device/share/share.service.cpp
    service/modules/device_access/device_access.service.cpp
    service/modules/device_access/device_access_policy.service.cpp
    service/modules/device_access/device_scope_query.service.cpp
    service/modules/edge_node/access/access.service.cpp
    service/modules/edge_node/debug/debug.service.cpp
    service/modules/edge_node/debug/sessions/sessions.service.cpp
    service/modules/edge_node/dtu/dtu.service.cpp
    service/modules/edge_node/edge_node.service.cpp
    service/modules/edge_node/expression.service.cpp
    service/modules/edge_node/firmware/firmware.service.cpp
    service/modules/edge_node/firmware/firmware.upload.cpp
    service/modules/edge_node/group/group.service.cpp
    service/modules/edge_node/inventory/inventory.service.cpp
    service/modules/edge_node/io/io.service.cpp
    service/modules/edge_node/live/live.query.cpp
    service/modules/edge_node/logs/logs.service.cpp
    service/modules/edge_node/modbus_gateway/modbus_gateway.service.cpp
    service/modules/edge_node/network/network.service.cpp
    service/modules/edge_node/operations/operations.service.cpp
    service/modules/gb28181/gb28181.service.cpp
    service/modules/gb28181/live/live.query.cpp
    service/modules/link/debug/debug.service.cpp
    service/modules/link/endpoint/endpoint.service.cpp
    service/modules/link/link.service.cpp
    service/modules/link/live/live.query.cpp
    service/modules/link/public_ip/public_ip.service.cpp
    service/modules/link/query/query.service.cpp
    service/modules/link/runtime/runtime.service.cpp
    service/modules/link/target/target.service.cpp
    service/modules/open_access/authorization/authorization.service.cpp
    service/modules/open_access/authorization/key.service.cpp
    service/modules/open_access/catalog/catalog.service.cpp
    service/modules/open_access/external/command.service.cpp
    service/modules/open_access/external/history.service.cpp
    service/modules/open_access/external/query.service.cpp
    service/modules/open_access/key/key.service.cpp
    service/modules/open_access/live/live.query.cpp
    service/modules/open_access/log/log.service.cpp
    service/modules/open_access/mqtt/mqtt.service.cpp
    service/modules/open_access/query/page.service.cpp
    service/modules/open_access/webhook/webhook.service.cpp
    service/modules/protocol/config/bindings.service.cpp
    service/modules/protocol/config/config.service.cpp
    service/modules/protocol/config/fields.service.cpp
    service/modules/protocol/config/write.service.cpp
    service/modules/protocol/derived/derived.service.cpp
    service/modules/protocol/expression/expression.service.cpp
    service/modules/protocol/external_io/external_io.service.cpp
    service/modules/protocol/mqtt/message.service.cpp
    service/modules/protocol/mqtt/mqtt.service.cpp
    service/modules/protocol/mqtt/preview.service.cpp
    service/modules/protocol/mqtt/report.service.cpp
    service/modules/protocol/point/point.service.cpp
    service/modules/protocol/query/query.service.cpp
    service/modules/protocol/validation/industrial.service.cpp
    service/modules/protocol/validation/validation.service.cpp
    service/modules/sync/sync.service.cpp
    service/modules/system/auth/acl.service.cpp
    service/modules/system/auth/auth.service.cpp
    service/modules/system/dept/dept.service.cpp
    service/modules/system/identity/identity.service.cpp
    service/modules/system/role/role.service.cpp
    service/modules/system/user/user.service.cpp
    service/modules/vpn/control.service.cpp
    service/modules/vpn/desktop/config.service.cpp
    service/modules/vpn/desktop/desktop.service.cpp
    service/modules/vpn/desktop/session.service.cpp
    service/modules/vpn/live/live.query.cpp
    service/modules/vpn/network/network.service.cpp
    service/modules/vpn/peer/peer.service.cpp
    service/modules/vpn/query.service.cpp
    service/modules/vpn/route/route.service.cpp)
target_include_directories(iot-engine-core PUBLIC
    "${CMAKE_CURRENT_SOURCE_DIR}"
    "${EDGENODE_GENERATED_DIR}")
target_link_libraries(iot-engine-core PUBLIC
    iot-engine-foundation
    iot-engine-schema
    ruvia::db
    spdlog::spdlog
    edgenode-protocol
    OpenSSL::Crypto
    PRIVATE OpenSSL::SSL)
iot_engine_configure_target(iot-engine-core)
if(MSVC)
    target_compile_definitions(iot-engine-core PUBLIC
        NOMINMAX
        WIN32_LEAN_AND_MEAN)
    target_compile_options(iot-engine-core PRIVATE /bigobj /FS)
else()
    target_precompile_headers(iot-engine-core PRIVATE
        <asio.hpp>
        <optional>
        <ruvia/db_entity.h>
        <ruvia/db_query.h>
        <ruvia/model_json.h>
        <ruvia/model_schema.h>
        <ruvia/task.h>
        <string>
        <string_view>
        <vector>)
endif()

add_library(iot-engine-collector STATIC
    service/features/collector/collector.runtime.cpp
    service/features/collector/command/command.processor.cpp
    service/features/collector/command/inbox.cpp
    service/features/collector/connection/connection_registry.cpp
    service/features/collector/connection/route_registry.cpp
    service/features/collector/engine/engine.protocol.cpp
    service/features/collector/ingress/ingress.runtime.cpp
    service/features/collector/modbus/modbus.protocol.cpp
    service/features/collector/mqtt/session_store.processor.cpp
    service/features/collector/packet/packet.processor.cpp
    service/features/collector/s7/s7.protocol.cpp
    service/features/collector/sample/sample.processor.cpp
    service/features/collector/scheduling/scheduling.runtime.cpp
    service/features/collector/session/session.runtime.cpp
    service/features/collector/sl651/sl651.protocol.cpp
    service/features/collector/state/state.processor.cpp
    service/features/collector/tcp/tcp.transport.cpp)
target_link_libraries(iot-engine-collector PUBLIC iot-engine-core)
iot_engine_configure_target(iot-engine-collector)
if(MSVC)
    target_compile_options(iot-engine-collector PRIVATE /bigobj /FS)
else()
    target_precompile_headers(iot-engine-collector REUSE_FROM iot-engine-core)
endif()

add_library(iot-engine-edge STATIC
    service/features/edge/acquisition/acquisition.processor.cpp
    service/features/edge/acquisition/acquisition.protocol.cpp
    service/features/edge/config_snapshot/config_snapshot.processor.cpp
    service/features/edge/config_snapshot/config_snapshot.protocol.cpp
    service/features/edge/config_snapshot/status.processor.cpp
    service/features/edge/control/control.processor.cpp
    service/features/edge/edge.protocol.cpp
    service/features/edge/gateway/commit_window.cpp
    service/features/edge/gateway/firmware_cleanup.runtime.cpp
    service/features/edge/gateway/gateway.processor.cpp
    service/features/edge/gateway/gateway.protocol.cpp
    service/features/edge/gateway/gateway.runtime.cpp
    service/features/edge/node_snapshot/node_snapshot.processor.cpp
    service/features/edge/projection/projection.processor.cpp
    service/features/edge/serial_debug/serial_debug.processor.cpp
    service/features/edge/serial_debug/serial_debug.protocol.cpp
    service/features/edge/session/session.processor.cpp
    service/features/edge/session/session.runtime.cpp
    service/features/edge/task_result/task_result.processor.cpp
    service/features/edge/terminal/terminal.processor.cpp)
target_link_libraries(iot-engine-edge PUBLIC iot-engine-collector edgenode-protocol)
iot_engine_configure_target(iot-engine-edge)
if(MSVC)
    target_compile_options(iot-engine-edge PRIVATE /bigobj /FS)
else()
    target_precompile_headers(iot-engine-edge REUSE_FROM iot-engine-core)
endif()

add_library(iot-engine-vpn STATIC
    service/features/vpn/edge_config/edge_config.processor.cpp
    service/features/vpn/firewall/firewall.transport.cpp
    service/features/vpn/identity/identity.processor.cpp
    service/features/vpn/peers/peers.processor.cpp
    service/features/vpn/routes/routes.processor.cpp
    service/features/vpn/vpn.processor.cpp
    service/features/vpn/vpn.runtime.cpp
    service/features/vpn/wireguard/wireguard.transport.cpp)
target_link_libraries(iot-engine-vpn PUBLIC iot-engine-edge edgenode-protocol)
iot_engine_configure_target(iot-engine-vpn)
if(MSVC)
    target_compile_options(iot-engine-vpn PRIVATE /bigobj /FS)
else()
    target_precompile_headers(iot-engine-vpn REUSE_FROM iot-engine-core)
endif()

add_library(iot-engine-gb28181 STATIC
    service/features/gb28181/control/command_dispatcher.cpp
    service/features/gb28181/control/control_port.cpp
    service/features/gb28181/device/device.protocol.cpp
    service/features/gb28181/directory.cpp
    service/features/gb28181/gb28181.runtime.cpp
    service/features/gb28181/media/media.runtime.cpp
    service/features/gb28181/media/media.transport.cpp
    service/features/gb28181/projection/device_projection.cpp
    service/features/gb28181/projection/projection_queue.cpp
    service/features/gb28181/query/status_query.cpp
    service/features/gb28181/sip/sip.protocol.cpp
    service/features/gb28181/sip/sip.transport.cpp
    service/features/gb28181/sip/sip_control.transport.cpp)
target_link_libraries(iot-engine-gb28181
    PUBLIC iot-engine-core pugixml::pugixml
    PRIVATE mk_api)
iot_engine_configure_target(iot-engine-gb28181)
if(MSVC)
    target_compile_options(iot-engine-gb28181 PRIVATE /bigobj /FS)
endif()

add_library(iot-engine-runtime STATIC
    service/features/command/command.runtime.cpp
    service/features/command/command_events.cpp
    service/features/command/dispatch/command_dispatcher.cpp
    service/features/command/result/result_projector.cpp
    service/features/command/submission/command_submitter.cpp
    service/features/sync/sync.processor.cpp
    service/features/telemetry_flow/fanout.processor.cpp
    service/features/telemetry_flow/owner.processor.cpp
    service/features/telemetry_flow/telemetry.runtime.cpp)
target_link_libraries(iot-engine-runtime PUBLIC
    iot-engine-core
    iot-engine-collector
    iot-engine-edge
    iot-engine-vpn
    iot-engine-gb28181)
iot_engine_configure_target(iot-engine-runtime)
if(MSVC)
    target_compile_options(iot-engine-runtime PRIVATE /bigobj /FS)
endif()

add_library(iot-engine-main OBJECT
    service/server.cpp
    service/assembly/workers.cpp
    service/assembly/worker_ports.cpp)
# Give each self-registering controller its own translation unit: instantiating
# all routes alongside the Worker runtimes exhausts MSVC's code-generation heap.
# Auth stays in server.cpp because the Worker factory uses AuthController::port.
foreach(module IN ITEMS
        alert command device edge_node gb28181 link open_access protocol sync
        system/dept system/operations system/role system/user vpn)
    get_filename_component(name "${module}" NAME)
    set(source "${CMAKE_CURRENT_BINARY_DIR}/controllers/${module}.controller.cpp")
    file(GENERATE OUTPUT "${source}"
        CONTENT "#include \"service/modules/${module}/${name}.controller.h\"\n")
    target_sources(iot-engine-main PRIVATE "${source}")
endforeach()
target_link_libraries(iot-engine-main PRIVATE iot-engine-runtime)
iot_engine_configure_target(iot-engine-main)
if(MSVC)
    target_compile_options(iot-engine-main PRIVATE /bigobj /FS)
else()
    target_precompile_headers(iot-engine-main REUSE_FROM iot-engine-core)
endif()

foreach(engine_target iot-engine iot-engine-edge-liveness-fixture)
    add_executable(${engine_target} service/features/edge/gateway/gateway.transport.cpp)
    ruvia_link_controllers(${engine_target} iot-engine-main)
    target_link_libraries(${engine_target} PRIVATE iot-engine-runtime)
    iot_engine_configure_target(${engine_target})
    if(VCPKG_TARGET_TRIPLET STREQUAL "x64-linux-musl")
        target_sources(${engine_target} PRIVATE ports/musl/memory.c)
    endif()
endforeach()
# The compiler must not turn these definitions back into calls to themselves,
# and static libraries must see the override symbols (even under ThinLTO).
set_source_files_properties(ports/musl/memory.c PROPERTIES COMPILE_OPTIONS "-O3;-fno-builtin;-fno-lto;-fvisibility=default")
target_compile_definitions(iot-engine-edge-liveness-fixture PRIVATE IOT_ENGINE_TESTING)

enable_testing()
iot_engine_add_test(base64
    SOURCES tests/unit/utils/base64-test.cpp
    LIBRARIES ruvia::http)

iot_engine_add_test(expression
    SOURCES tests/unit/derived/expression-test.cpp
    LIBRARIES iot-engine-foundation ruvia::http ruvia::core)

iot_engine_add_test(derived-point LARGE
    SOURCES tests/unit/derived/derived-point-test.cpp
    LIBRARIES iot-engine-core)
iot_engine_add_test(request-validation LARGE
    SOURCES tests/unit/http/request-validation-test.cpp
    LIBRARIES iot-engine-foundation ruvia::db)

iot_engine_add_test(industrial-protocol
    SOURCES tests/unit/protocol/industrial-protocol-test.cpp
    LIBRARIES iot-engine-core)

iot_engine_add_test(mqtt-protocol
    SOURCES tests/unit/mqtt/mqtt-protocol-test.cpp
    LIBRARIES iot-engine-collector)

iot_engine_add_test(mqtt-transport
    SOURCES tests/unit/mqtt/mqtt-transport-test.cpp
    LIBRARIES iot-engine-collector)
iot_engine_add_test(mqtt-configuration LARGE
    SOURCES tests/unit/mqtt/mqtt-configuration-test.cpp
    LIBRARIES iot-engine-collector)

iot_engine_add_test(protocol-expression LARGE
    SOURCES tests/unit/protocol/protocol-expression-test.cpp
    LIBRARIES iot-engine-core)

iot_engine_add_test(protocol-service LARGE
    SOURCES tests/unit/protocol/protocol-service-test.cpp
    LIBRARIES iot-engine-collector)

iot_engine_add_test(context-operation-memory
    SOURCES tests/unit/http/context-operation-memory-test.cpp
    LIBRARIES ruvia::db)

find_program(REDIS_SERVER_EXECUTABLE NAMES redis-server redis-server.exe)
if(NOT REDIS_SERVER_EXECUTABLE)
    set(REDIS_SERVER_EXECUTABLE "")
endif()
iot_engine_add_test(collector-protocol LARGE
    SOURCES
        tests/unit/collector/collector-protocol-test.cpp
    LIBRARIES iot-engine-runtime
    DEFINITIONS
        "IOT_TEST_REDIS_SERVER=\"${REDIS_SERVER_EXECUTABLE}\""
        "IOT_TEST_BUILD_DIRECTORY=\"${CMAKE_CURRENT_BINARY_DIR}\""
    MSVC_DEFINITIONS NOMINMAX WIN32_LEAN_AND_MEAN)
set_tests_properties(collector-protocol PROPERTIES SKIP_RETURN_CODE 77 TIMEOUT 60)

iot_engine_add_test(access LARGE
    SOURCES tests/unit/access/access-test.cpp
    LIBRARIES iot-engine-core)

iot_engine_add_test(open-mqtt
    SOURCES tests/unit/access/open-mqtt-test.cpp
    LIBRARIES iot-engine-core)

iot_engine_add_test(storage-policy LARGE
    SOURCES tests/unit/storage/storage-policy-test.cpp
    LIBRARIES iot-engine-foundation iot-engine-schema ruvia::db OpenSSL::Crypto)

iot_engine_add_test(edge-protocol
    SOURCES tests/unit/edge/edge-protocol-test.cpp
    LIBRARIES iot-engine-edge)

iot_engine_add_test(edge-serial-debug
    SOURCES tests/unit/edge/edge-serial-debug-test.cpp
    LIBRARIES iot-engine-edge)

iot_engine_add_test(telemetry-frame LARGE
    SOURCES tests/unit/telemetry/telemetry-frame-test.cpp
    LIBRARIES iot-engine-core)

iot_engine_add_test(telemetry-state LARGE
    SOURCES tests/unit/telemetry/telemetry-state-test.cpp
    LIBRARIES iot-engine-core)

iot_engine_add_test(telemetry-buffer
    SOURCES tests/unit/telemetry/telemetry-buffer-test.cpp
    LIBRARIES iot-engine-core)
set_tests_properties(telemetry-buffer PROPERTIES TIMEOUT 30)

iot_engine_add_test(vpn-cidr
    SOURCES tests/unit/vpn/vpn-cidr-test.cpp
    LIBRARIES iot-engine-vpn)

iot_engine_add_test(edge-config LARGE
    SOURCES tests/unit/edge/edge-config-test.cpp
    LIBRARIES iot-engine-edge)

iot_engine_add_test(device-model-projection LARGE
    SOURCES tests/unit/device/device-model-projection-test.cpp
    LIBRARIES iot-engine-edge)

iot_engine_add_test(api-upload LARGE
    SOURCES tests/unit/firmware/api-upload-test.cpp
    LIBRARIES iot-engine-core)

iot_engine_add_test(firmware-download
    SOURCES tests/unit/firmware/firmware-download-test.cpp
    LIBRARIES ruvia::web)
set_tests_properties(firmware-download PROPERTIES TIMEOUT 30)

iot_engine_add_test(firmware-storage LARGE
    SOURCES tests/unit/firmware/firmware-storage-test.cpp
    LIBRARIES iot-engine-edge)

iot_engine_add_test(edge-debug-request LARGE
    SOURCES tests/unit/edge/edge-debug-request-test.cpp
    LIBRARIES iot-engine-core)

iot_engine_add_test(edge-telemetry LARGE
    SOURCES tests/unit/edge/edge-telemetry-test.cpp
    LIBRARIES iot-engine-edge
    DEFINITIONS
        "IOT_TEST_REDIS_SERVER=\"${REDIS_SERVER_EXECUTABLE}\""
        "IOT_TEST_BUILD_DIRECTORY=\"${CMAKE_CURRENT_BINARY_DIR}\""
    MSVC_DEFINITIONS NOMINMAX WIN32_LEAN_AND_MEAN)
set_tests_properties(edge-telemetry PROPERTIES SKIP_RETURN_CODE 77 TIMEOUT 60)

iot_engine_add_test(collector-state
    SOURCES tests/unit/collector/collector-state-test.cpp
    LIBRARIES iot-engine-collector)

iot_engine_add_test(collector-sample LARGE
    SOURCES tests/unit/collector/collector-sample-test.cpp
    LIBRARIES iot-engine-collector)
set_tests_properties(collector-sample PROPERTIES TIMEOUT 30)

iot_engine_add_test(collector-route LARGE
    SOURCES tests/unit/collector/collector-route-test.cpp
    LIBRARIES iot-engine-collector
    MSVC_DEFINITIONS NOMINMAX WIN32_LEAN_AND_MEAN)
set_tests_properties(collector-route PROPERTIES TIMEOUT 60)

iot_engine_add_test(mqtt-session LARGE
    SOURCES tests/unit/mqtt/mqtt-session-test.cpp
    LIBRARIES iot-engine-collector
    DEFINITIONS
        "IOT_TEST_REDIS_SERVER=\"${REDIS_SERVER_EXECUTABLE}\""
        "IOT_TEST_BUILD_DIRECTORY=\"${CMAKE_CURRENT_BINARY_DIR}\""
    MSVC_DEFINITIONS NOMINMAX WIN32_LEAN_AND_MEAN)
set_tests_properties(mqtt-session PROPERTIES SKIP_RETURN_CODE 77 TIMEOUT 60)

iot_engine_add_test(telemetry-latest LARGE
    SOURCES tests/unit/telemetry/telemetry-latest-test.cpp
    LIBRARIES iot-engine-core
    DEFINITIONS
        "IOT_TEST_REDIS_SERVER=\"${REDIS_SERVER_EXECUTABLE}\""
        "IOT_TEST_BUILD_DIRECTORY=\"${CMAKE_CURRENT_BINARY_DIR}\""
    MSVC_DEFINITIONS NOMINMAX WIN32_LEAN_AND_MEAN)
set_tests_properties(telemetry-latest PROPERTIES SKIP_RETURN_CODE 77 TIMEOUT 60)

iot_engine_add_test(edge-service LARGE
    SOURCES tests/unit/edge/edge-service-test.cpp
    LIBRARIES iot-engine-edge
    DEFINITIONS IOT_ENGINE_TESTING)

iot_engine_add_test(edge-projector
    SOURCES tests/unit/edge/edge-projector-test.cpp
    LIBRARIES iot-engine-edge)

iot_engine_add_test(architecture
    SOURCES tests/unit/architecture/architecture-test.cpp
    DEFINITIONS "IOT_ENGINE_SOURCE_DIRECTORY=\"${CMAKE_CURRENT_SOURCE_DIR}\"")

iot_engine_add_test(component-lifecycle
    SOURCES tests/unit/assembly/component-lifecycle-test.cpp
    LIBRARIES iot-engine-core)
set_tests_properties(component-lifecycle PROPERTIES TIMEOUT 20)

iot_engine_add_test(protocol-task
    SOURCES tests/unit/collector/protocol-task-test.cpp
    LIBRARIES iot-engine-runtime)

iot_engine_add_test(worker-isolation
    SOURCES tests/unit/architecture/worker-isolation-test.cpp
    LIBRARIES iot-engine-core)

iot_engine_add_test(alert-rule LARGE
    SOURCES tests/unit/alert/alert-rule-test.cpp
    LIBRARIES iot-engine-core)

iot_engine_add_test(data-sync
    SOURCES tests/unit/sync/data-sync-test.cpp
    LIBRARIES iot-engine-foundation ruvia::web OpenSSL::Crypto)

iot_engine_add_test(access-service LARGE
    SOURCES tests/unit/access/access-service-test.cpp
    LIBRARIES iot-engine-core)

iot_engine_add_test(link-service LARGE
    SOURCES tests/unit/link/link-service-test.cpp
    LIBRARIES iot-engine-core)

iot_engine_add_test(link-public-ip LARGE
    SOURCES tests/unit/link/link-public-ip-test.cpp
    LIBRARIES iot-engine-core)
add_test(NAME link-public-ip-disabled COMMAND link-public-ip-test --disabled)

iot_engine_add_test(device-service LARGE
    SOURCES tests/unit/device/device-service-test.cpp
    LIBRARIES iot-engine-core)

iot_engine_add_test(system-service
    SOURCES tests/unit/system/system-service-test.cpp
    LIBRARIES iot-engine-core
    DEFINITIONS "IOT_TEST_BUILD_DIRECTORY=\"${CMAKE_CURRENT_BINARY_DIR}\"")

iot_engine_add_test(gb28181-media
    SOURCES
        tests/unit/gb28181/gb28181-media-test.cpp
    LIBRARIES
        iot-engine-core
        iot-engine-gb28181
        mk_api
    MSVC_DEFINITIONS
        NOMINMAX
        WIN32_LEAN_AND_MEAN)

iot_engine_add_test(model-migration LARGE
    SOURCES tests/unit/http/model-migration-test.cpp
    LIBRARIES iot-engine-core)

iot_engine_add_test(gb28181-request LARGE
    SOURCES tests/unit/gb28181/gb28181-request-test.cpp
    LIBRARIES ruvia::web iot-engine-gb28181)

iot_engine_add_test(gb28181-media-proxy
    SOURCES tests/unit/gb28181/gb28181-media-proxy-test.cpp
    LIBRARIES iot-engine-core iot-engine-gb28181
    MSVC_DEFINITIONS NOMINMAX WIN32_LEAN_AND_MEAN)

iot_engine_add_test(gb28181-projector LARGE
    SOURCES
        tests/unit/gb28181/gb28181-projector-test.cpp
    LIBRARIES iot-engine-gb28181
    DEFINITIONS IOT_ENGINE_TESTING)

iot_engine_add_test(gb28181-sip
    SOURCES
        tests/unit/gb28181/gb28181-sip-test.cpp
    LIBRARIES
        iot-engine-gb28181
    MSVC_DEFINITIONS
        NOMINMAX
        WIN32_LEAN_AND_MEAN)

find_program(BUN_EXECUTABLE NAMES bun REQUIRED)

set(IOT_ENGINE_WEB_OUTPUT "${CMAKE_CURRENT_SOURCE_DIR}/build/web/index.html")
file(GLOB_RECURSE IOT_ENGINE_WEB_SOURCES CONFIGURE_DEPENDS
    "${CMAKE_CURRENT_SOURCE_DIR}/web/*")
add_custom_command(
    OUTPUT "${IOT_ENGINE_WEB_OUTPUT}"
    COMMAND "${BUN_EXECUTABLE}" run build
    WORKING_DIRECTORY "${CMAKE_CURRENT_SOURCE_DIR}"
    DEPENDS
        ${IOT_ENGINE_WEB_SOURCES}
        "${CMAKE_CURRENT_SOURCE_DIR}/package.json"
        "${CMAKE_CURRENT_SOURCE_DIR}/bun.lock"
        "${CMAKE_CURRENT_SOURCE_DIR}/vite.config.ts"
        "${CMAKE_CURRENT_SOURCE_DIR}/tsconfig.json"
    COMMENT "Building frontend into ${CMAKE_CURRENT_SOURCE_DIR}/build/web"
    VERBATIM)
add_custom_target(iot-engine-web ALL DEPENDS "${IOT_ENGINE_WEB_OUTPUT}")

# Bun integration tests (`ctest -L integration`). Database and Redis come from
# IOT_TEST_POSTGRES_URL and IOT_TEST_REDIS_URL; see docs/build.md.
iot_engine_add_integration_fixture(api)
foreach(test_path
        access/access-delivery-result-integration
        access/access-http-sse-integration
        alert/alert-orm-integration
        architecture/architecture-integration
        auth/auth-rate-limit-integration
        storage/business-orm-integration
        link/channel-model-integration
        collector/collector-publication-integration
        sync/data-sync-integration
        derived/derived-function-level-integration
        derived/derived-points-integration
        device/device-endpoint-integration
        device/device-http-sse-integration
        device/device-model-projection-integration
        edge/edge-config-reconnect-integration
        edge/edge-dtu-integration
        edge/edge-firmware-integration
        edge/edge-http-sse-integration
        edge/edge-session-integration
        edge/edge-telemetry-upload-integration
        edge/edge-vpn-integration
        architecture/entity-schema-audit
        edge/external-io-integration
        edge/standalone-io-integration
        edge/edge-io-management-integration
        firmware/firmware-http-integration
        gb28181/gb28181-disabled-health-integration
        protocol/industrial-edge-integration
        protocol/industrial-protocol-integration
        link/link-edge-debug-integration
        mqtt/mqtt-integration
        debug/packet-debug-collector-integration
        debug/packet-debug-storage-integration
        protocol/protocol-http-integration
        protocol/protocol-offset-integration
        protocol/protocol-point-integration
        system/system-http-integration
        system/system-orm-integration
        storage/storage-interval-integration
        telemetry/telemetry-consumers-integration
        vpn/vpn-desktop-integration)
    iot_engine_add_integration("${test_path}" FIXTURE api)
endforeach()
iot_engine_add_integration(access/open-access-mqtt-integration FIXTURE api MQTT)
# Use the same engine runtime with short native probe deadlines. The production
# executable and its negotiated protocol and Redis lease lifetimes stay unchanged.
iot_engine_add_integration_fixture(edge-liveness ENGINE iot-engine-edge-liveness-fixture)
iot_engine_add_integration(edge/edge-liveness-integration FIXTURE edge-liveness TIMEOUT 30)

# Asserts that an idle process performs no outbox dispatch; delayed work left
# by earlier tests in the shared `api` fixture (e.g. command updates at attempt
# deadlines) would publish inside that quiet window.
iot_engine_add_integration_fixture(outbox-notification SETTINGS OUTBOX_PENDING_ALERT_THRESHOLD=1)
iot_engine_add_integration(system/outbox-notification-integration FIXTURE outbox-notification)

# CLIENT PAUSE affects the whole Redis server, including other fixtures' leases.
# Fault tests own private Redis and application processes for each execution.
iot_engine_add_integration_fixture(auth-recovery PER_TEST)
iot_engine_add_integration(auth/auth-http-sse-integration FIXTURE auth-recovery RUN_SERIAL)

if(WIN32)
    # The probe comes from the Windows client build (clients/windows).
    set(IOT_ENGINE_WINDOWS_CLIENT_PROBE
        "${CMAKE_BINARY_DIR}/windows-client/Release/vpn_platform_http_probe.exe"
        CACHE FILEPATH "vpn_platform_http_probe.exe for windows-native-backend-integration")
    iot_engine_add_integration(windows/windows-native-backend-integration
        FIXTURE api EXECUTABLE "${IOT_ENGINE_WINDOWS_CLIENT_PROBE}")
endif()

iot_engine_add_integration_fixture(gb28181 GB28181)
iot_engine_add_integration(gb28181/gb28181-worker-integration FIXTURE gb28181)

iot_engine_add_integration_fixture(local-workers)
iot_engine_add_integration(live/live-query-workers-integration FIXTURE local-workers)
iot_engine_add_integration(system/config-notification-integration FIXTURE local-workers)

iot_engine_add_integration_fixture(upload-startup SEED_UPLOADS)
iot_engine_add_integration(firmware/upload-startup-recovery-integration FIXTURE upload-startup)

iot_engine_add_integration_fixture(single-process MANAGED GB28181 SETTINGS VPN_HUB_ENABLED=true DB_POOL_SIZE_PER_WORKER=3)
iot_engine_add_integration(system/runtime-single-process-integration FIXTURE single-process)
iot_engine_add_integration(system/settlement-recovery-integration FIXTURE single-process)

iot_engine_add_integration_fixture(commit-outcome MANAGED SETTINGS DB_POOL_SIZE_PER_WORKER=3 OUTBOX_RETENTION_DAYS=1)
iot_engine_add_integration(system/commit-outcome-integration FIXTURE commit-outcome ENVIRONMENT IOT_TEST_DB_PROXY=1)

iot_engine_add_integration_fixture(storage-policy MANAGED)
iot_engine_add_integration(storage/storage-policy-integration FIXTURE storage-policy)

iot_engine_add_integration(firmware/upload-recovery-integration
    EXECUTABLE "$<TARGET_FILE:api-upload-test>")

# The race test holds a link table lock and inspects the server-wide Redis
# client inventory. Prior API work or parallel clients would invalidate that
# controlled window, so use a fresh fixture and serialize the test.
iot_engine_add_integration_fixture(link-sse PER_TEST)
iot_engine_add_integration(link/link-http-sse-integration FIXTURE link-sse RUN_SERIAL)

# These tests inspect and disconnect Redis Pub/Sub clients by ID.  A private
# Redis instance prevents clients started by other fixtures from affecting the
# subscription count or being selected for a disconnect.
iot_engine_add_integration_fixture(edge-debug PER_TEST)
iot_engine_add_integration(edge/edge-serial-debug-integration FIXTURE edge-debug RUN_SERIAL)
iot_engine_add_integration(edge/edge-terminal-integration FIXTURE edge-debug RUN_SERIAL)

# The test kills and restarts its own iot-engine process.
iot_engine_add_integration_fixture(telemetry-restart PER_TEST)
iot_engine_add_integration(telemetry/telemetry-restart-integration FIXTURE telemetry-restart)

if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/.env")
    add_custom_target(iot-engine-env ALL
        COMMAND "${CMAKE_COMMAND}" -E copy_if_different
                "${CMAKE_CURRENT_SOURCE_DIR}/.env"
                "${CMAKE_BINARY_DIR}/.env"
        COMMENT "Copying .env into ${CMAKE_BINARY_DIR}"
        VERBATIM)
endif()
