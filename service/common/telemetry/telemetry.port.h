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

// 订阅归读者所有。可按需加入设备，或替换全量/本次复查的可见集合。
struct LiveSubscription {
    virtual ~LiveSubscription() = default;
    virtual void include(std::span<const std::string_view> visible) = 0;
    virtual void updateVisible(std::span<const std::string_view> visible, const std::vector<std::string>* checked = nullptr) = 0;
};

struct TelemetryPort final {
    ruvia::task<message::telemetry::LiveBatch> (*readLive)(ruvia::context&, std::span<const std::string_view>){};
    std::unique_ptr<LiveSubscription> (*subscribe)(ruvia::context&){};

    [[nodiscard]] explicit operator bool() const noexcept {
        return readLive && subscribe;
    }
};

} // namespace service::common
