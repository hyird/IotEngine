#pragma once

#include <functional>
#include <memory>
#include <span>
#include <stop_token>
#include <string>
#include <vector>

namespace modbus_server {

struct TcpSettings {
    std::string address;
    unsigned short port;
};

using PduReceiver = std::function<std::vector<unsigned char>(
    const std::string&,
    unsigned short,
    unsigned char,
    std::span<const unsigned char>,
    std::stop_token
)>;
using TransportFailure = std::function<void(std::string, bool)>;

class ModbusTransport {
  public:
    explicit ModbusTransport(const std::vector<TcpSettings>& endpoints);
    ~ModbusTransport();
    void start(PduReceiver receive, TransportFailure failed);
    void stop() noexcept;

  private:
    struct State;
    std::unique_ptr<State> state_;
};

} // namespace modbus_server
