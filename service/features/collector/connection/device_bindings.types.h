#pragma once

#include <functional>
#include <map>
#include <string>
#include <string_view>

namespace service::collector {

// 同一协议代次的绑定信息，保留到断线前已接收的报文排空。
class DeviceBindings final {
  public:
    [[nodiscard]] bool contains(std::string_view deviceId) const noexcept {
        return codesByDeviceId_.contains(deviceId);
    }

    [[nodiscard]] std::string deviceCodes() const {
        std::string result;
        for (const auto& [deviceId, code] : codesByDeviceId_) {
            if (code.empty()) {
                continue;
            }
            if (!result.empty()) {
                result.push_back(',');
            }
            result += code;
        }
        return result;
    }

  private:
    friend class RouteRegistry;
    std::map<std::string, std::string, std::less<>> codesByDeviceId_;
    bool offline_ = false;
};

} // namespace service::collector
