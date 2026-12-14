#pragma once

#include "../common/ipc.h"
#include "../common/product.h"

namespace modbus_server {
inline constexpr std::string_view kPlatformOrigin = IOT_ENGINE_PLATFORM_URL "/";
inline constexpr wchar_t kServiceName[] = L"IotEngine.Modbus";
inline constexpr wchar_t kPipeName[] = L"\\\\.\\pipe\\IotEngine.Modbus.Controller";
inline constexpr wchar_t kStatusPipeName[] = L"\\\\.\\pipe\\IotEngine.Modbus.Status";
inline constexpr wchar_t kRegistryPath[] = L"SOFTWARE\\IotEngine\\Modbus";
inline constexpr iotvpn::PipeEndpoint kEndpoint{ kServiceName, kPipeName };
inline constexpr iotvpn::PipeEndpoint kStatusEndpoint{ kServiceName, kStatusPipeName };
} // namespace modbus_server
