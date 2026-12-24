#pragma once

#include <chrono>
#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "service/features/gb28181/device/device.types.h"

namespace service::gb28181::device {

class DeviceRegistry {
  public:
    using Observer = std::function<void(const Device&, DeviceChange)>;

    explicit DeviceRegistry(Observer observer = {})
        : observer_(std::move(observer)) {}

    void upsertRegistration(const std::string& deviceId, const std::string& remoteAddress, Registration registration = {});
    bool updateKeepaliveAndNeedsCatalog(const std::string& deviceId, std::chrono::steady_clock::time_point expiresAt);
    [[nodiscard]] bool registered(const std::string& deviceId, std::uint64_t generation) const;
    void updateCatalog(const std::string& deviceId, std::vector<Channel> channels);
    [[nodiscard]] std::vector<std::string> onlineDeviceIds(std::optional<std::uint64_t> tcpConnectionId = {}) const;
    std::optional<Device> findDevice(const std::string& deviceId) const;
    std::optional<DeviceRouteSnapshot>
    findRouteSnapshot(const std::string& deviceId, const std::string& channelId = {}) const;
    void markOffline(const std::string& deviceId);
    bool updateDeviceName(const std::string& deviceId, std::string customName);
    bool updateChannelName(const std::string& deviceId, const std::string& channelId, std::string customName);

  private:
    void notify(const Device& device, DeviceChange change) const;

    std::unordered_map<std::string, Device> devices_;
    Observer observer_;
    std::uint64_t nextSessionGeneration_{ 1 };
};

} // namespace service::gb28181::device
