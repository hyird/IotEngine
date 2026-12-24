#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "service/common/telemetry/telemetry.message.h"

namespace service::common {

struct CollectorRoute final {
    std::size_t workerIndex;
    std::string connectionId;
    std::uint64_t sessionEpoch;
};

struct CollectorLink final {
    struct Status {
        std::string state = "stopped";
        std::string reason;
        std::string error;
        std::int64_t lastActivityAtMs{};
    };

    Status status;
    std::vector<std::string> clients;
    std::map<std::string, Status, std::less<>> targets;
};

// 管理查询只返回值，不借出接入 Worker 的连接或协议对象。
struct CollectorPort final {
    std::function<std::optional<CollectorRoute>(std::string_view)> route;
    std::function<bool(std::string_view)> connected;
    std::function<CollectorLink(std::string_view)> link;
    std::function<std::shared_ptr<const message::realtime::Device>(std::string_view)> realtimeDevice;

    [[nodiscard]] explicit operator bool() const noexcept { return route && connected && link; }
};

} // namespace service::common
