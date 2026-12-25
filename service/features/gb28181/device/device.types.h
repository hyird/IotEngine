#pragma once

#include <chrono>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace service::gb28181::device {

// This identity stays local to the accepting Worker. A datagram registration
// has no TCP connection, even when both transports use the same IP and port.
struct Registration {
    std::optional<std::uint64_t> tcpConnectionId;
    std::chrono::steady_clock::time_point expiresAt{ std::chrono::steady_clock::time_point::max() };
};

struct DeviceRouteSnapshot {
    bool online{ false };
    std::string remoteAddress;
    bool hasChannels{ false };
    bool channelExists{ false };
    std::uint64_t sessionGeneration{};
    Registration registration;
};

enum class DeviceChange {
    Registration,
    Status,
    Catalog,
};

struct Channel {
    std::string id;
    std::string name;
    std::string customName;
    std::string manufacturer;
    bool online{ false };
    int ptzType{ -1 };

    [[nodiscard]] std::string_view displayName() const noexcept {
        return customName.empty() ? std::string_view{ name }
                                  : std::string_view{ customName };
    }
};

struct Device {
    std::string id;
    std::string name;
    std::string customName;
    std::string manufacturer;
    std::string remoteAddress;
    std::string registrationSource{ "sip" };
    bool online{ false };
    std::chrono::system_clock::time_point lastSeen{};
    std::vector<Channel> channels;
    // Monotonic on the accepting SIP Worker; a same-peer refresh keeps it.
    std::uint64_t sessionGeneration{ 0 };
    Registration registration;

    [[nodiscard]] std::string_view displayName() const noexcept {
        return customName.empty() ? std::string_view{ name }
                                  : std::string_view{ customName };
    }
};

} // namespace service::gb28181::device
