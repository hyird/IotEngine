#pragma once

#include <cstddef>
#include <exception>
#include <optional>
#include <string>
#include <utility>

#include <ruvia/db_executor.h>
#include <ruvia/redis_executor.h>
#include <ruvia/task.h>

#include "service/common/observability/observability.port.h"
#include "service/modules/system/operations/operations.types.h"

namespace service::system {

class OperationsService final {
  public:
    static ruvia::task<OperationsReadiness> readiness(std::optional<ruvia::db_executor> database, std::optional<ruvia::redis_executor> redis, const common::DiagnosticsPort& diagnostics) {
        bool ready = false;
        if (database && redis) {
            try {
                const auto rows = co_await database->query("SELECT 1");
                co_await redis->ping();
                ready = !rows.empty();
            } catch (const std::exception&) {
                // 依赖不可用仍返回各 Worker 的诊断明细，HTTP 状态为 503。
                ready = false;
            }
        }

        bool degraded = false;
        OperationsReadiness result;
        auto& components = result.ensure<"components">();
        auto& alerts = result.ensure<"alerts">();
        auto& workers = result.ensure<"workers">();
        diagnostics.health(workers);
        ready = ready && !workers.empty();
        for (const auto& [index, health] : workers) {
            const auto status = health.get<"status">().view();
            ready = ready && status != "not_ready";
            degraded = degraded || status == "degraded";
            merge(components, health.get<"components">());
            if (const auto& issues = health.get<"alerts">()) {
                merge(alerts, *issues);
            }
        }
        result.set<"status">(!ready ? "not_ready" : degraded ? "degraded"
                                                             : "ready");
        co_return result;
    }

    static std::string metrics(const common::DiagnosticsPort& diagnostics) {
        return diagnostics.metrics();
    }

  private:
    // 同名条目优先显示故障或活动告警，同等严重时保留最近一次变化。
    static auto priority(const message::worker_metrics::ComponentHealth& component) {
        const auto state = component.get<"state">().view();
        const int severity = state == "failed" ? 3 : state == "stopped" ? 2
            : state == "starting"                                       ? 1
                                                                        : 0;
        return std::pair{ severity, component.get<"changed_at_ms">() };
    }

    static auto priority(const message::worker_metrics::AlertHealth& alert) {
        return std::pair{ alert.get<"active">(), alert.get<"changed_at_ms">() };
    }

    template <class Entry>
    static void merge(ruvia::model_map<Entry>& summary, const ruvia::model_map<Entry>& entries) {
        for (const auto& [name, entry] : entries) {
            const auto* current = summary.find(name.view());
            if (!current || priority(entry) > priority(*current)) {
                summary.insert_or_assign(name.view(), entry.clone());
            }
        }
    }
};

} // namespace service::system
