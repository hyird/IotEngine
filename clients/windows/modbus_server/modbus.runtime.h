#pragma once

#include <array>
#include <chrono>
#include <functional>
#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <string_view>
#include <thread>

#include "modbus.config.h"
#include "modbus.protocol.h"

namespace modbus_server {

struct Tokens {
    std::string access;
    std::string refresh;
};

Tokens login(const PlatformAddress& address, std::string_view user, std::string_view password, std::stop_token stop);
Tokens renewSession(const PlatformAddress& address, std::string_view refresh, std::stop_token stop);
void logoutSession(const PlatformAddress& address, const Tokens& tokens, std::stop_token stop) noexcept;
Json platformDevices(const PlatformAddress& address, std::string_view access, std::stop_token stop);
Json platformPoints(const PlatformAddress& address, std::string_view access, std::string_view device, std::stop_token stop);

class ModbusRuntime {
  public:
    using SaveRefresh = std::function<void(std::string_view)>;
    using ClearRefresh = std::function<void()>;

    ModbusRuntime(
        Settings settings,
        Tokens tokens,
        SaveRefresh saveRefresh,
        ClearRefresh clearRefresh = {},
        std::chrono::milliseconds sessionRenewalInterval = std::chrono::hours(12),
        std::function<void()> statusChanged = {}
    );
    ~ModbusRuntime();
    Json status() const;
    Tokens currentTokens() const;

  private:
    struct Device {
        std::optional<bool> online;
        bool canWrite = false;
        std::map<std::string, std::string, std::less<>> values;
    };

    struct SlaveKey {
        std::string_view address;
        unsigned short port;
        unsigned char unit;

        auto operator<=>(const SlaveKey&) const = default;
    };

    using RegisterTable = std::array<std::map<unsigned, const PointMapping*>, 4>;

    struct DeviceBinding {
        std::set<std::string_view, std::less<>> elements;
        std::mutex writeGate;
    };

    struct SlaveMapping {
        std::string_view deviceId;
        DeviceBinding& device;
        RegisterTable registers;

        SlaveMapping(std::string_view id, DeviceBinding& binding) : deviceId(id), device(binding) {}
    };

    using Result = std::variant<std::vector<unsigned char>, ModbusError>;
    std::string refreshAccessToken(std::string_view failedAccess);
    void markSessionExpired();
    void keepSessionAlive(std::stop_token stop);
    void subscribe(std::stop_token stop);
    void loadDeviceNames(std::string_view access, std::stop_token stop);
    void updateRealtime(std::string_view raw);
    void disconnect(std::string message);
    void notifyStatusChanged() const;
    void setStatusMessage(std::string& current, std::string message);
    std::vector<unsigned char> reply(
        const std::string& address,
        unsigned short port,
        unsigned char unit,
        std::span<const unsigned char> pdu,
        std::stop_token stop
    );
    Result read(const SlaveMapping& slave, const ModbusRequest& request, RegisterArea area);
    Result write(const SlaveMapping& slave, const ModbusRequest& request, RegisterArea area, std::stop_token stop);

    Settings settings_;
    SaveRefresh saveRefresh_;
    ClearRefresh clearRefresh_;
    std::chrono::milliseconds sessionRenewalInterval_;
    std::function<void()> statusChanged_;
    mutable std::mutex mutex_;
    std::mutex refreshMutex_;
    std::stop_source runtimeStop_;
    Tokens tokens_;
    bool ready_ = false;
    bool sessionExpired_ = false;
    std::string platformStatus_ = "正在连接平台";
    std::string fatalTransportError_;
    std::string transportError_;
    std::string writeError_;
    std::map<std::string, Device, std::less<>> devices_;
    std::map<std::string, std::string, std::less<>> deviceNames_;
    // Endpoint and point identifiers borrow the immutable settings_.
    std::map<std::string_view, DeviceBinding, std::less<>> bindings_;
    std::map<SlaveKey, SlaveMapping> slaves_;
    ModbusTransport transport_;
    std::jthread subscription_;
    std::jthread sessionRenewal_;
};

} // namespace modbus_server
