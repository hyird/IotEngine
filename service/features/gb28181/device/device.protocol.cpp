#include "service/features/gb28181/device/device.protocol.h"

#include <algorithm>
#include <chrono>
#include <utility>

namespace service::gb28181::device {

void DeviceRegistry::upsertRegistration(const std::string& deviceId, const std::string& remoteAddress, Registration registration) {
    auto& device = devices_[deviceId];
    const bool newSession = !device.online || device.remoteAddress != remoteAddress ||
        device.registration.tcpConnectionId != registration.tcpConnectionId ||
        device.registration.expiresAt <= std::chrono::steady_clock::now();
    device.id = deviceId;
    if (device.name.empty()) {
        device.name = deviceId;
    }
    device.remoteAddress = remoteAddress;
    device.registration = registration;
    device.online = true;
    device.lastSeen = std::chrono::system_clock::now();
    if (newSession) {
        device.sessionGeneration = nextSessionGeneration_++;
        // Operator metadata lives in PostgreSQL. A replacement cannot inherit
        // a displaced Worker's edits that may still be waiting for commit.
        device.customName.clear();
        for (auto& channel : device.channels) {
            channel.customName.clear();
        }
    }
    notify(device, newSession ? DeviceChange::Registration : DeviceChange::Status);
}

bool DeviceRegistry::registered(const std::string& deviceId, std::uint64_t generation) const {
    const auto it = devices_.find(deviceId);
    return it != devices_.end() && it->second.online && it->second.sessionGeneration == generation &&
        std::chrono::steady_clock::now() < it->second.registration.expiresAt;
}

bool DeviceRegistry::updateKeepaliveAndNeedsCatalog(
    const std::string& deviceId,
    std::chrono::steady_clock::time_point expiresAt
) {
    auto& device = devices_.at(deviceId);
    device.registration.expiresAt = expiresAt;
    device.lastSeen = std::chrono::system_clock::now();
    const bool needsCatalog = device.channels.empty();
    notify(device, DeviceChange::Status);
    return needsCatalog;
}

void DeviceRegistry::updateCatalog(const std::string& deviceId, std::vector<Channel> channels) {
    auto& device = devices_[deviceId];
    device.id = deviceId;
    if (device.name.empty()) {
        device.name = deviceId;
    }
    device.online = true;
    device.lastSeen = std::chrono::system_clock::now();
    for (auto& channel : channels) {
        const auto current = std::find_if(
            device.channels.begin(),
            device.channels.end(),
            [&](const Channel& value) {
                return value.id == channel.id;
            }
        );
        if (current != device.channels.end()) {
            channel.customName = current->customName;
        }
    }
    device.channels = std::move(channels);
    notify(device, DeviceChange::Catalog);
}

std::vector<std::string> DeviceRegistry::onlineDeviceIds(std::optional<std::uint64_t> tcpConnectionId) const {
    std::vector<std::string> result;
    for (const auto& [id, device] : devices_) {
        if (device.online && (!tcpConnectionId || device.registration.tcpConnectionId == tcpConnectionId)) {
            result.push_back(id);
        }
    }
    return result;
}

std::optional<Device>
DeviceRegistry::findDevice(const std::string& deviceId) const {
    const auto iter = devices_.find(deviceId);
    if (iter == devices_.end()) {
        return std::nullopt;
    }
    return iter->second;
}

std::optional<DeviceRouteSnapshot>
DeviceRegistry::findRouteSnapshot(const std::string& deviceId, const std::string& channelId) const {
    const auto iter = devices_.find(deviceId);
    if (iter == devices_.end()) {
        return std::nullopt;
    }

    const auto& device = iter->second;
    DeviceRouteSnapshot snapshot;
    snapshot.online = device.online;
    snapshot.sessionGeneration = device.sessionGeneration;
    snapshot.registration = device.registration;
    snapshot.remoteAddress = device.remoteAddress;
    snapshot.hasChannels = !device.channels.empty();
    if (!channelId.empty()) {
        snapshot.channelExists = std::any_of(
            device.channels.begin(),
            device.channels.end(),
            [&](const Channel& channel) {
                return channel.id == channelId;
            }
        );
    }
    return snapshot;
}

void DeviceRegistry::markOffline(const std::string& deviceId) {
    const auto iter = devices_.find(deviceId);
    if (iter != devices_.end()) {
        iter->second.online = false;
        notify(iter->second, DeviceChange::Status);
    }
}

bool DeviceRegistry::updateDeviceName(const std::string& deviceId, std::string customName) {
    const auto iter = devices_.find(deviceId);
    if (iter == devices_.end()) {
        return false;
    }
    iter->second.customName = std::move(customName);
    notify(iter->second, DeviceChange::DeviceName);
    return true;
}

bool DeviceRegistry::updateChannelName(const std::string& deviceId, const std::string& channelId, std::string customName) {
    const auto device = devices_.find(deviceId);
    if (device == devices_.end()) {
        return false;
    }
    const auto channel = std::find_if(
        device->second.channels.begin(),
        device->second.channels.end(),
        [&](const Channel& value) {
            return value.id == channelId;
        }
    );
    if (channel == device->second.channels.end()) {
        return false;
    }
    channel->customName = std::move(customName);
    notify(device->second, DeviceChange::ChannelName);
    return true;
}

void DeviceRegistry::notify(const Device& device, DeviceChange change) const {
    if (observer_) {
        observer_(device, change);
    }
}

} // namespace service::gb28181::device
