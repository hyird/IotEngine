#pragma once

#include <cstdint>
#include <functional>
#include <set>
#include <string>
#include <string_view>

namespace service::open_access {

struct AccessSession final {
    std::string id;
    std::set<std::string, std::less<>> deviceIds;
    std::int64_t expiresAtMs{};

    [[nodiscard]] bool allowsDevice(std::string_view deviceId) const { return deviceIds.contains(deviceId); }
};

} // namespace service::open_access
