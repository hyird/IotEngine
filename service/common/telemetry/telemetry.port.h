#pragma once

#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/context.h>
#include <ruvia/task.h>

#include "service/common/telemetry/latest.message.h"
#include "service/common/worker/port.h"

namespace service::common {

// 订阅归 SSE 连接所有。全量替换授权集合，增量只调整本次复查的设备。
struct LiveSubscription {
    virtual ~LiveSubscription() = default;
    virtual void updateVisible(std::span<const std::string_view> visible, const std::vector<std::string>* checked = nullptr) = 0;
};

struct TelemetryPort final {
    ruvia::task<void> (*projectDevice)(ruvia::context&, std::string_view){};
    ruvia::task<void> (*projectProtocol)(ruvia::context&, std::string_view){};
    ruvia::task<void> (*eraseDevice)(ruvia::context&, std::string_view){};
    ruvia::task<message::telemetry::LiveBatch> (*readLive)(ruvia::context&, std::span<const std::string_view>){};
    std::unique_ptr<LiveSubscription> (*subscribe)(ruvia::context&){};

    [[nodiscard]] explicit operator bool() const noexcept {
        return projectDevice && projectProtocol && eraseDevice && readLive && subscribe;
    }
};

} // namespace service::common
