#pragma once

#include <cstdint>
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
    std::vector<std::uint32_t> clients;
};

using PduReceiver = std::function<std::vector<unsigned char>(std::span<const unsigned char>, std::stop_token)>;
using TransportFailure = std::function<void(std::string)>;

class ModbusTransport {
  public:
    ModbusTransport(const TcpSettings& tcp, unsigned char unit);
    ~ModbusTransport();
    void start(PduReceiver receive, TransportFailure failed);
    void stop() noexcept;

  private:
    struct State;
    std::unique_ptr<State> state_;
};

} // namespace modbus_server
