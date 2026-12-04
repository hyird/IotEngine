#pragma once
#include <string_view>

#ifndef IOT_ENGINE_PLATFORM_URL
#define IOT_ENGINE_PLATFORM_URL "https://i.a-z.xin"
#endif
#ifndef IOT_ENGINE_PLATFORM_HOST
#define IOT_ENGINE_PLATFORM_HOST L"i.a-z.xin"
#endif
#ifndef IOT_ENGINE_PLATFORM_PORT
#define IOT_ENGINE_PLATFORM_PORT 443
#endif
#ifndef IOT_ENGINE_PLATFORM_TLS
#define IOT_ENGINE_PLATFORM_TLS 1
#endif
#ifndef IOT_ENGINE_VPN_OVERLAY_CIDR
#define IOT_ENGINE_VPN_OVERLAY_CIDR "100.96.0.0/11"
#endif
#ifndef IOT_ENGINE_VPN_VIRTUAL_LAN_CIDR
#define IOT_ENGINE_VPN_VIRTUAL_LAN_CIDR "172.16.0.0/12"
#endif
#ifndef IOT_ENGINE_VPN_HUB_ROUTE
#define IOT_ENGINE_VPN_HUB_ROUTE "100.96.0.1/32"
#endif

namespace iotvpn {
inline constexpr char ProductName[] = "IotEngine";
inline constexpr wchar_t ProductFolder[] = L"IotEngine";
inline constexpr wchar_t LegacyProductFolder[] = L"iot-egine";
inline constexpr char PlatformUrl[] = IOT_ENGINE_PLATFORM_URL;
inline constexpr wchar_t PlatformHost[] = IOT_ENGINE_PLATFORM_HOST;
inline constexpr unsigned short PlatformPort = static_cast<unsigned short>(IOT_ENGINE_PLATFORM_PORT);
inline constexpr bool PlatformTls = IOT_ENGINE_PLATFORM_TLS != 0;
inline constexpr std::string_view VpnOverlayCidr = IOT_ENGINE_VPN_OVERLAY_CIDR;
inline constexpr std::string_view VpnVirtualLanCidr = IOT_ENGINE_VPN_VIRTUAL_LAN_CIDR;
inline constexpr std::string_view VpnHubRoute = IOT_ENGINE_VPN_HUB_ROUTE;
inline constexpr wchar_t AgentService[] = L"IotEngine.tunnel";
inline constexpr wchar_t LegacyAgentService[] = L"iot-egine.tunnel";
inline constexpr wchar_t PipeName[] = L"\\\\.\\pipe\\IotEngine.Vpn.Service";
}
