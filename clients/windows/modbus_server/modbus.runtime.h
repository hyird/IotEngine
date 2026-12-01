#pragma once

#include <functional>
#include <map>
#include <mutex>
#include <set>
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
Json platformDevices(const PlatformAddress& address, std::string_view access, std::stop_token stop);
Json platformPoints(const PlatformAddress& address, std::string_view access, std::string_view device, std::stop_token stop);

class ModbusRuntime {
  public:
    using SaveRefresh = std::function<void(std::string_view)>;

    ModbusRuntime(Settings settings, Tokens tokens, SaveRefresh saveRefresh);
    ~ModbusRuntime();
    Json status() const;

  private:
    struct Device {
        bool online = false;
        bool canWrite = false;
        std::map<std::string, std::string, std::less<>> values;
    };

    struct SlaveKey {
        std::string address;
        unsigned short port;
        unsigned char unit;

        auto operator<=>(const SlaveKey&) const = default;
    };

    using RegisterTable = std::array<std::map<unsigned, const PointMapping*>, 4>;
    using Result = std::variant<std::vector<unsigned char>, ModbusError>;
    void subscribe(std::stop_token stop);
    void updateRealtime(std::string_view raw);
    void disconnect(std::string message);
    std::vector<unsigned char> reply(
        const std::string& address,
        unsigned short port,
        unsigned char unit,
        std::span<const unsigned char> pdu,
        std::stop_token stop
    );
    Result read(const RegisterTable& table, const ModbusRequest& request, RegisterArea area);
    Result write(const RegisterTable& table, const ModbusRequest& request, RegisterArea area, std::stop_token stop);
    bool waitForExecution(const Json& commandIds, std::string_view device, std::string token, std::stop_token stop);
    Json request(std::string_view method, std::string_view path, std::string_view token, const Json& body, std::stop_token stop) const;

    Settings settings_;
    SaveRefresh saveRefresh_;
    mutable std::mutex mutex_;
    std::mutex writeGate_;
    Tokens tokens_;
    bool ready_ = false;
    std::string platformStatus_ = "正在连接平台";
    std::string transportError_;
    std::string writeError_;
    std::map<std::string, Device, std::less<>> devices_;
    std::map<std::string, std::set<std::string, std::less<>>, std::less<>> mappedElements_;
    std::map<SlaveKey, RegisterTable> slaves_;
    ModbusTransport transport_;
    std::jthread subscription_;
};

} // namespace modbus_server
