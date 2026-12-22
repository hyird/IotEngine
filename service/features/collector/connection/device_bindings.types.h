#pragma once

#include <cstdint>
#include <functional>
#include <map>
#include <optional>
#include <string>
#include <string_view>

namespace service::collector {

struct DeviceBinding final {
    std::string_view deviceId;
    std::string_view deviceCode;
    std::uint64_t sessionEpoch;
};

// 同一连接代次的设备归属。待确认的身份只用于清理，不能参与协议匹配或报文诊断。
class DeviceBindings final {
  public:
    [[nodiscard]] bool contains(std::string_view deviceId) const noexcept {
        const auto device = codesByDeviceId_.find(deviceId);
        return device != codesByDeviceId_.end() && device->second.has_value();
    }

    [[nodiscard]] std::string deviceCodes() const {
        std::string result;
        for (const auto& [deviceId, code] : codesByDeviceId_) {
            if (!code || code->empty()) {
                continue;
            }
            if (!result.empty()) {
                result.push_back(',');
            }
            result += *code;
        }
        return result;
    }

  private:
    friend class RouteRegistry;
    std::map<std::string, std::optional<std::string>, std::less<>> codesByDeviceId_;
};

} // namespace service::collector
