cmake_minimum_required(VERSION 3.25)
project(iot_engine_modbus_server VERSION 0.1.5 LANGUAGES CXX)

if(NOT WIN32 OR NOT MSVC)
  message(FATAL_ERROR "The Windows Modbus server requires MSVC on Windows.")
endif()

set(IOT_ENGINE_PLATFORM_URL "https://i.a-z.xin" CACHE STRING "Default platform origin URL")
set(IOT_ENGINE_PLATFORM_HOST "i.a-z.xin" CACHE STRING "Default platform host")
set(IOT_ENGINE_PLATFORM_PORT "443" CACHE STRING "Default platform port")
option(IOT_ENGINE_PLATFORM_TLS "Use TLS when connecting to the platform" ON)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_MSVC_RUNTIME_LIBRARY "MultiThreaded$<$<CONFIG:Debug>:Debug>")
add_compile_options(/utf-8 /W4 /permissive- /EHsc)
add_compile_definitions(UNICODE _UNICODE NOMINMAX WIN32_LEAN_AND_MEAN _WIN32_WINNT=0x0A00)
if(IOT_ENGINE_PLATFORM_TLS)
  set(_iot_engine_tls_def 1)
else()
  set(_iot_engine_tls_def 0)
endif()
add_compile_definitions(
  "IOT_ENGINE_PLATFORM_URL=\"${IOT_ENGINE_PLATFORM_URL}\""
  "IOT_ENGINE_PLATFORM_HOST=L\"${IOT_ENGINE_PLATFORM_HOST}\""
  "IOT_ENGINE_PLATFORM_PORT=${IOT_ENGINE_PLATFORM_PORT}"
  "IOT_ENGINE_PLATFORM_TLS=${_iot_engine_tls_def}"
)
enable_testing()

add_library(modbus_protocol STATIC modbus.protocol.cpp modbus.mapping.cpp)
add_executable(modbus_protocol_tests ../tests/modbus_protocol_tests.cpp)
target_link_libraries(modbus_protocol_tests PRIVATE modbus_protocol)
add_test(NAME modbus-protocol COMMAND modbus_protocol_tests)
add_executable(modbus_mapping_tests ../tests/modbus_mapping_tests.cpp)
target_link_libraries(modbus_mapping_tests PRIVATE modbus_protocol)
add_test(NAME modbus-mapping COMMAND modbus_mapping_tests)

add_library(modbus_runtime STATIC modbus.config.cpp modbus.runtime.cpp modbus.transport.cpp
  ../common/json.cpp ../common/text.cpp ../common/platform_http.cpp)
target_link_libraries(modbus_runtime PUBLIC modbus_protocol winhttp ws2_32 normaliz ole32)
add_executable(modbus_service modbus.service.cpp modbus.store.cpp ../common/data_protection.cpp ../common/ipc.cpp)
target_link_libraries(modbus_service PRIVATE modbus_runtime advapi32 crypt32)
set_target_properties(modbus_service PROPERTIES OUTPUT_NAME IotEngine.Modbus.Service)
add_executable(modbus_config_tests ../tests/modbus_config_tests.cpp)
target_link_libraries(modbus_config_tests PRIVATE modbus_runtime)
add_test(NAME modbus-config COMMAND modbus_config_tests)
add_executable(modbus_viewmodel_tests ../tests/modbus_viewmodel_tests.cpp winui/viewmodels/modbus_viewmodel.cpp ../common/json.cpp)
add_test(NAME modbus-viewmodel COMMAND modbus_viewmodel_tests)
add_executable(modbus_runtime_probe ../tests/modbus_runtime_probe.cpp)
target_link_libraries(modbus_runtime_probe PRIVATE modbus_runtime)
add_executable(modbus_service_probe ../tests/modbus_service_probe.cpp modbus.store.cpp ../common/data_protection.cpp)
target_link_libraries(modbus_service_probe PRIVATE modbus_runtime advapi32 crypt32)
add_executable(modbus_ipc_probe ../tests/modbus_ipc_probe.cpp modbus.store.cpp ../common/data_protection.cpp ../common/ipc.cpp)
target_link_libraries(modbus_ipc_probe PRIVATE modbus_runtime advapi32 crypt32)

get_filename_component(modbus_windows_root "${CMAKE_CURRENT_SOURCE_DIR}/.." ABSOLUTE)
get_filename_component(MODBUS_REPOSITORY_ROOT "${modbus_windows_root}/../.." ABSOLUTE)
set(IOT_ENGINE_MODBUS_BUILD_ROOT "${MODBUS_REPOSITORY_ROOT}/build" CACHE PATH "Shared build root for Modbus gateway and WinUI")
get_filename_component(modbus_build_root "${IOT_ENGINE_MODBUS_BUILD_ROOT}" ABSOLUTE)
find_program(MODBUS_BUN NAMES bun.exe bun REQUIRED)
add_test(NAME modbus-platform-tcp COMMAND "${MODBUS_BUN}"
  "${MODBUS_REPOSITORY_ROOT}/tests/integration/windows/windows-modbus-integration.ts" "$<TARGET_FILE:modbus_runtime_probe>")
set_tests_properties(modbus-platform-tcp PROPERTIES TIMEOUT 30)
add_test(NAME modbus-service COMMAND "${MODBUS_BUN}"
  "${MODBUS_REPOSITORY_ROOT}/tests/integration/windows/windows-modbus-service-integration.ts" "$<TARGET_FILE:modbus_service_probe>")
set_tests_properties(modbus-service PROPERTIES TIMEOUT 45)
add_test(NAME modbus-platform-stress COMMAND "${MODBUS_BUN}"
  "${MODBUS_REPOSITORY_ROOT}/tests/integration/windows/windows-modbus-stress-integration.ts" "$<TARGET_FILE:modbus_runtime_probe>")
set_tests_properties(modbus-platform-stress PROPERTIES TIMEOUT 45)
add_custom_target(windows-modbus-tests
  COMMAND "${CMAKE_CTEST_COMMAND}" --test-dir "${CMAKE_BINARY_DIR}" -C "$<CONFIG>" --output-on-failure
  DEPENDS modbus_protocol_tests modbus_mapping_tests modbus_config_tests modbus_viewmodel_tests modbus_runtime_probe modbus_service_probe
  VERBATIM)
set(modbus_gui "${modbus_build_root}/windows-modbus-winui/Release")
set(modbus_icon "${CMAKE_CURRENT_SOURCE_DIR}/winui/assets/product.ico")
set(modbus_gui_stamp "${CMAKE_BINARY_DIR}/gui-built.stamp")
add_custom_command(
  OUTPUT "${modbus_gui_stamp}"
  BYPRODUCTS "${modbus_gui}/IotEngine.Modbus.exe"
  COMMAND "${CMAKE_COMMAND}"
    "-DBUILD_ROOT=${modbus_build_root}"
    "-DSOURCE_ROOT=${modbus_windows_root}"
    "-DLOCK_FILE=${modbus_windows_root}/winui/packages.lock.json"
    "-DWINUI_PROJECT=${CMAKE_CURRENT_SOURCE_DIR}/winui/IotEngine.Modbus.vcxproj"
    "-DWINUI_TARGET=IotEngine.Modbus"
    "-DWINUI_TOOLSET=${CMAKE_VS_PLATFORM_TOOLSET}"
    "-DWINUI_OUTPUT=${modbus_gui}"
    -P "${modbus_windows_root}/cmake/BuildWinUI.cmake"
  COMMAND "${CMAKE_COMMAND}" -E touch "${modbus_gui_stamp}"
  DEPENDS
    winui/IotEngine.Modbus.vcxproj
    winui/main.cpp
    winui/modbus_log.cpp
    winui/modbus_log.h
    winui/resources.rc
    "${modbus_icon}"
    winui/styles/app_styles.xaml
    winui/views/main_window.xaml
    winui/views/main_window.h
    winui/views/main_window.cpp
    winui/viewmodels/modbus_viewmodel.h
    winui/viewmodels/modbus_viewmodel.cpp
    modbus.ipc.h
    ../common/ipc.cpp ../common/ipc.h ../common/json.cpp ../common/json.h
    ../winui/app.manifest ../winui/packages.lock.json ../cmake/BuildWinUI.cmake
  VERBATIM)
add_custom_target(windows-modbus-gui DEPENDS "${modbus_gui_stamp}")

find_program(MODBUS_WIX NAMES wix.exe wix REQUIRED)
set(modbus_msi "${CMAKE_BINARY_DIR}/$<CONFIG>/IotEngine-Modbus-Setup-${PROJECT_VERSION}-x64.msi")
add_custom_command(
  OUTPUT "${modbus_msi}"
  COMMAND "${MODBUS_WIX}" build -acceptEula wix7 -arch x64
    -d "Version=${PROJECT_VERSION}" -d "Service=$<TARGET_FILE:modbus_service>"
    -d "Gui=${modbus_gui}" -d "Readme=${CMAKE_CURRENT_SOURCE_DIR}/README.md"
    -d "Icon=${modbus_icon}"
    -d "JsonLicense=${modbus_windows_root}/vendor/LICENSE-json.txt"
    -out "${modbus_msi}" "${CMAKE_CURRENT_SOURCE_DIR}/modbus.installer.wxs"
  DEPENDS windows-modbus-gui "${modbus_gui_stamp}" modbus_service modbus.installer.wxs README.md "${modbus_icon}"
  VERBATIM)
add_custom_target(windows-modbus-installer DEPENDS "${modbus_msi}" windows-modbus-tests)
add_custom_target(windows-modbus-installer-test
  COMMAND "${CMAKE_COMMAND}" "-DMSI=${modbus_msi}" "-DPROBE=$<TARGET_FILE:modbus_ipc_probe>"
    "-DLOG_DIR=${CMAKE_BINARY_DIR}/$<CONFIG>" -P "${CMAKE_CURRENT_SOURCE_DIR}/modbus.installer_test.cmake"
  DEPENDS windows-modbus-installer modbus_ipc_probe
  VERBATIM)
