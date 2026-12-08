#include "modbus.config.h"

#include <algorithm>
#include <array>
#include <cctype>
#include <map>
#include <set>
#include <stdexcept>
#include <tuple>
#include <windows.h>
#include <ws2tcpip.h>

#include "../common/product.h"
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

void validateListenIpv4(const std::string& text) {
    in_addr address{};
    if (text.size() > 15 || text.find('\0') != text.npos ||
        InetPtonA(AF_INET, text.c_str(), &address) != 1) {
        throw std::invalid_argument("请输入有效的 IPv4 地址");
    }
    const auto bytes = ntohl(address.S_un.S_addr);
    if (bytes == 0) {
        return;
    }
    if ((bytes >> 24) == 0 || (bytes >> 24) >= 224) {
        throw std::invalid_argument("只允许指定单播 IPv4 地址或 0.0.0.0");
    }
}

void lowercaseUuid(std::string& id) {
    std::ranges::transform(id, id.begin(), [](unsigned char ch) {
        return static_cast<char>(std::tolower(ch));
    });
}

void parsePoints(const Json& points, SlaveSettings& slave, std::size_t& totalPoints, SettingsMode mode) {
    if (!points.is_array() || (points.empty() && mode == SettingsMode::Start) || points.size() > 2048) {
        throw std::invalid_argument("每个从站需配置 1 至 2048 个点位映射");
    }
    if (points.empty()) {
        if (slave.deviceId.empty()) {
            throw std::invalid_argument("从站「" + slave.name + "」必须绑定一台设备");
        }
        return;
    }
    totalPoints += points.size();
    if (totalPoints > 4096) {
        throw std::invalid_argument("所有从站合计最多映射 4096 个点位");
    }
    auto& mappings = slave.mappings;
    mappings.reserve(points.size());
    for (const auto& point : points) {
        const auto& device = point.at("deviceId").get_ref<const std::string&>();
        auto element = point.at("elementId").get<std::string>();
        if (!uuid(device) || element.empty() || element.size() > 128 || element.find('\0') != element.npos) {
            throw std::invalid_argument("设备 UUID 或点位 ID 无效");
        }
        if (slave.deviceId.empty()) {
            slave.deviceId = device;
            lowercaseUuid(slave.deviceId);
        } else if (!std::ranges::equal(device, slave.deviceId, [](unsigned char ch, char canonical) {
                       return std::tolower(ch) == canonical;
                   })) {
            throw std::invalid_argument("从站「" + slave.name + "」只能绑定一台设备，请将其他设备的点位拆到不同站号");
        }
        std::string operation;
        if (point.contains("mqttMessageId")) {
            operation = point.at("mqttMessageId").get<std::string>();
        }
        const bool writable = point.at("writable").get<bool>();
        if (!operation.empty()) {
            if (!writable || !uuid(operation)) {
                throw std::invalid_argument("MQTT 控制消息 ID 无效");
            }
            lowercaseUuid(operation);
        }
        mappings.push_back({ std::move(element), option<RegisterArea>(point, "area", areas),
                             static_cast<std::uint16_t>(integer(point, "address", 0, 65535)),
                             option<ValueType>(point, "type", types), writable, std::move(operation),
                             point.value("readable", true) });
    }
    validateMappings(mappings);
}

SlaveSettings parseSlave(const Json& source, std::size_t index, std::size_t& totalPoints, SettingsMode mode) {
    const bool hasDevice = source.contains("deviceId");
    if (!source.is_object() || source.size() != (hasDevice ? 6 : 5)) {
        throw std::invalid_argument("从站配置格式无效");
    }
    auto name = source.at("name").get<std::string>();
    if (name.empty()) {
        name = "从站 " + std::to_string(index + 1);
    }
    if (name.size() > 64 || name.find('\0') != name.npos) {
        throw std::invalid_argument("从站名称无效");
    }
    auto address = source.at("address").get<std::string>();
    validateListenIpv4(address);
    const auto port = static_cast<unsigned short>(integer(source, "port", 1, 65535));
    const auto unit = static_cast<unsigned char>(integer(source, "unit", 1, 247));
    SlaveSettings slave{ std::move(name), TcpSettings{ std::move(address), port }, unit, {}, {} };
    if (hasDevice) {
        slave.deviceId = source.at("deviceId").get<std::string>();
        if (!uuid(slave.deviceId)) {
            throw std::invalid_argument("从站设备 UUID 无效");
        }
        lowercaseUuid(slave.deviceId);
    }
    parsePoints(source.at("points"), slave, totalPoints, mode);
    return slave;
}

void validateSlaves(const std::vector<SlaveSettings>& slaves) {
    std::set<std::tuple<std::string, unsigned short, unsigned char>> uniqueUnits;
    std::map<unsigned short, std::set<std::string>> portAddresses;
    for (const auto& slave : slaves) {
        if (!uniqueUnits.emplace(slave.tcp.address, slave.tcp.port, slave.unit).second) {
            throw std::invalid_argument("同一监听地址和端口下的站号不可重复");
        }
        auto& addresses = portAddresses[slave.tcp.port];
        addresses.insert(slave.tcp.address);
        if (addresses.size() > 1 && addresses.contains("0.0.0.0")) {
            throw std::invalid_argument("同一端口不能同时监听 0.0.0.0 和指定 IP");
        }
    }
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
    return { iotvpn::PlatformHost, iotvpn::PlatformPort, iotvpn::PlatformTls };
}

bool isPlatformOrigin(std::string_view origin) {
    if (!origin.ends_with('/')) {
        return origin == iotvpn::PlatformUrl;
    }
    return origin == kPlatformOrigin;
}

Json defaultSettings() {
    return {
        { "writeTimeout", 30 },
        { "slaves", Json::array() },
    };
}

Settings parseSettings(const Json& source, SettingsMode mode) {
    if (!source.is_object() || source.size() != 2) {
        throw std::invalid_argument("网关配置格式无效");
    }
    Settings settings{};
    settings.platform = platformAddress();
    settings.writeTimeout = static_cast<unsigned int>(integer(source, "writeTimeout", 1, 120));

    const auto& slaves = source.at("slaves");
    if (!slaves.is_array() || (slaves.empty() && mode == SettingsMode::Start) || slaves.size() > 64) {
        throw std::invalid_argument("请配置 1 至 64 个 Modbus 从站");
    }
    std::size_t totalPoints = 0;
    settings.slaves.reserve(slaves.size());
    for (std::size_t i = 0; i < slaves.size(); ++i) {
        settings.slaves.push_back(parseSlave(slaves[i], i, totalPoints, mode));
    }
    validateSlaves(settings.slaves);
    return settings;
}
} // namespace modbus_server
