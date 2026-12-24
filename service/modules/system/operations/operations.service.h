#pragma once

#include <cstddef>
#include <exception>
#include <string>
#include <utility>

#include <ruvia/context.h>
#include <ruvia/db_installer.h>
#include <ruvia/redis_executor.h>
#include <ruvia/task.h>

#include "service/common/observability/observability.port.h"
#include "service/modules/system/operations/operations.types.h"

namespace service::system {

class OperationsService final {
  public:
    static ruvia::task<OperationsReadiness> readiness(ruvia::context& context) {
        const auto& diagnostics = context.worker_state<common::DiagnosticsPort>();
        bool ready = false;
        try {
            const auto rows = co_await ruvia::db(context).query("SELECT 1");
            co_await ruvia::redis(context).ping();
            ready = !rows.empty() && diagnostics.count != 0;
        } catch (const std::exception&) {
            // 依赖不可用仍返回各 Worker 的诊断明细，HTTP 状态为 503。
            ready = false;
        }

        bool degraded = false;
        OperationsReadiness result;
        auto& workers = result.ensure<"workers">();
        workers.reserve(diagnostics.count);
        for (std::size_t index = 0; index < diagnostics.count; ++index) {
            auto health = diagnostics.health(index);
            const auto status = health.get<"status">().view();
            ready = ready && status != "not_ready";
            degraded = degraded || status == "degraded";
            // 顶层沿用首个有效 Worker 的明细，状态则覆盖全部 Worker。
            if (!result.has_value<"components">() && health.has_value<"alerts">()) {
                result.set<"components">(health.get<"components">().clone())
                    .set<"alerts">(health.get<"alerts">()->clone());
            }
            workers.insert_or_assign(std::to_string(index), std::move(health));
        }
        (void)result.ensure<"components">();
        (void)result.ensure<"alerts">();
        result.set<"status">(!ready ? "not_ready" : degraded ? "degraded"
                                                             : "ready");
        co_return result;
    }

    static std::string metrics(const ruvia::context& context) {
        const auto& diagnostics = context.worker_state<common::DiagnosticsPort>();
        return diagnostics.count ? diagnostics.metrics() : "# TYPE iot_engine_ready gauge\niot_engine_ready 0\n";
    }
};

} // namespace service::system
