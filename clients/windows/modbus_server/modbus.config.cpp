#include "modbus.config.h"

#include <algorithm>
#include <array>
#include <cctype>
#include <set>
#include <stdexcept>
#include <windows.h>
#include <ws2tcpip.h>

#include "../common/text.h"
#include "../common/win32.h"
#include "modbus.ipc.h"

namespace modbus_server {
namespace {
using namespace std::string_view_literals;
constexpr std::array areas{ "coil"sv, "discreteInput"sv, "holding"sv, "input"sv };
constexpr std::array types{ "BOOL"sv, "INT16"sv, "UINT16"sv, "INT32"sv, "UINT32"sv, "FLOAT32"sv, "INT64"sv, "UINT64"sv, "FLOAT64"sv };

template <typename T, std::size_t N>
T option(const Json& object, const char* key, const std::array<std::string_view, N>& choices) {
    const auto value = object.at(key).get<std::string>();
    const auto found = std::ranges::find(choices, value);
    if (found == choices.end()) {
        throw std::invalid_argument(std::string("无效选项：") + key);
    }
    return static_cast<T>(found - choices.begin());
}

int integer(const Json& object, const char* key, int minimum, int maximum) {
    const auto& value = object.at(key);
    if (!value.is_number_integer() || value < minimum || value > maximum) {
        throw std::invalid_argument(std::string("数值超出范围：") + key);
    }
    return value.get<int>();
}

std::uint32_t ipv4(const std::string& text) {
    in_addr address{};
    if (text.size() > 15 || text.find('\0') != text.npos ||
        InetPtonA(AF_INET, text.c_str(), &address) != 1) {
        throw std::invalid_argument("请输入有效的 IPv4 地址");
    }
    const auto bytes = ntohl(address.S_un.S_addr);
    if ((bytes >> 24) == 0 || (bytes >> 24) >= 224) {
        throw std::invalid_argument("只允许指定单播 IPv4 地址");
    }
    return bytes;
}
} // namespace

bool uuid(std::string_view id) {
    if (id.size() != 36) {
        return false;
    }
    for (std::size_t i = 0; i < id.size(); ++i) {
        if (i == 8 || i == 13 || i == 18 || i == 23) {
            if (id[i] != '-') {
                return false;
            }
        } else if (!std::isxdigit(static_cast<unsigned char>(id[i]))) {
            return false;
        }
    }
    return true;
}

PlatformAddress platformAddress() {
    constexpr auto host = kPlatformOrigin.substr(std::string_view("https://").size());
    return { iotvpn::utf16(host.substr(0, host.size() - 1)), 443, true };
}

bool isPlatformOrigin(std::string_view origin) {
    if (!origin.ends_with('/')) {
        return origin == kPlatformOrigin.substr(0, kPlatformOrigin.size() - 1);
    }
    return origin == kPlatformOrigin;
}

Json defaultSettings() {
    return {
        { "unit", 1 },
        { "writeTimeout", 30 },
        { "tcp", { { "address", "127.0.0.1" }, { "port", 502 }, { "clients", Json::array() } } },
        { "points", Json::array() },
    };
}

Settings parseSettings(const Json& source) {
    if (!source.is_object() || source.size() != 4) {
        throw std::invalid_argument("网关配置格式无效");
    }
    Settings settings{};
    settings.platform = platformAddress();
    settings.unit = static_cast<unsigned char>(integer(source, "unit", 1, 247));
    settings.writeTimeout = static_cast<unsigned int>(integer(source, "writeTimeout", 1, 120));
    const auto& tcp = source.at("tcp");
    if (!tcp.is_object() || tcp.size() != 3) {
        throw std::invalid_argument("TCP 监听配置格式无效");
    }
    auto address = tcp.at("address").get<std::string>();
    const bool loopback = (ipv4(address) >> 24) == 127;
    const auto& clients = tcp.at("clients");
    if (!clients.is_array() || clients.size() > 32 || (!loopback && clients.empty())) {
        throw std::invalid_argument("绑定非回环地址时须填写 1 到 32 个允许连接的客户端 IPv4");
    }
    settings.tcp = TcpSettings{ std::move(address), static_cast<unsigned short>(integer(tcp, "port", 1, 65535)), {} };
    std::set<std::uint32_t> seen;
    for (const auto& client : clients) {
        const auto allowed = ipv4(client.get_ref<const std::string&>());
        if (!seen.insert(allowed).second) {
            throw std::invalid_argument("客户端 IPv4 不可重复");
        }
        settings.tcp.clients.push_back(allowed);
    }
    const auto& points = source.at("points");
    if (!points.is_array() || points.empty() || points.size() > 2048) {
        throw std::invalid_argument("请配置 1 至 2048 个点位映射");
    }
    std::set<std::string, std::less<>> deviceIds;
    for (const auto& point : points) {
        auto device = point.at("deviceId").get<std::string>();
        auto element = point.at("elementId").get<std::string>();
        if (!uuid(device) || element.empty() || element.size() > 128 || element.find('\0') != element.npos) {
            throw std::invalid_argument("设备 UUID 或点位 ID 无效");
        }
        std::ranges::transform(device, device.begin(), [](unsigned char c) {
            return static_cast<char>(std::tolower(c));
        });
        if (deviceIds.insert(device).second && deviceIds.size() > 128) {
            throw std::invalid_argument("最多映射 128 台设备");
        }
        std::string operation;
        if (point.contains("mqttMessageId")) {
            operation = point.at("mqttMessageId").get<std::string>();
        }
        const bool writable = point.at("writable").get<bool>();
        if (!operation.empty() && (!writable || !uuid(operation))) {
            throw std::invalid_argument("MQTT 控制消息 ID 无效");
        }
        settings.mappings.push_back({ std::move(device), std::move(element), option<RegisterArea>(point, "area", areas), static_cast<std::uint16_t>(integer(point, "address", 0, 65535)), option<ValueType>(point, "type", types), writable, std::move(operation) });
    }
    validateMappings(settings.mappings);
    return settings;
}
} // namespace modbus_server
