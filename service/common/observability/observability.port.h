#pragma once

#include <cstddef>
#include <functional>
#include <string>

#include "service/common/observability/observability.message.h"

namespace service::common {

// 只返回独立的读数，不借出其他 Worker 的计数器或组件状态。
struct DiagnosticsPort final {
    std::size_t count{};
    std::function<message::worker_metrics::WorkerHealth(std::size_t)> health;
    std::function<std::string()> metrics;
};

} // namespace service::common
