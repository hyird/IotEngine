#pragma once

#include "../common/ipc.h"

namespace modbus_server {
inline constexpr std::string_view kPlatformOrigin = "https://i.a-z.xin/";
inline constexpr wchar_t kServiceName[] = L"IotEngine.Modbus";
inline constexpr wchar_t kPipeName[] = L"\\\\.\\pipe\\IotEngine.Modbus.Controller";
inline constexpr wchar_t kRegistryPath[] = L"SOFTWARE\\IotEngine\\Modbus";
inline constexpr iotvpn::PipeEndpoint kEndpoint{ kServiceName, kPipeName };
} // namespace modbus_server
