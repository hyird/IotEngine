#pragma once

#include <algorithm>
#include <array>
#include <cstddef>
#include <optional>
#include <set>
#include <sstream>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/context.h>
#include <ruvia/db_installer.h>
#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>
#include <ruvia/redis_repository.h>

#include "service/common/messaging/envelope.h"
#include "service/common/observability/observability.message.h"
#include "service/common/worker/identity.h"
#include "service/modules/system/operations/operations.entity.h"
#include "service/modules/system/operations/operations.types.h"

namespace service::system {

class OperationsService final {
    using Snapshots = std::vector<std::optional<entities::WorkerSnapshotEntity>>;

  public:
    static ruvia::task<OperationsReadiness> readiness(ruvia::context& context) {
        const auto expectedWorkers = workerCount(context);
        bool databaseReady = false;
        bool redisReady = false;
        try {
            const auto queryRows = co_await ruvia::db(context).query("SELECT 1");
            databaseReady = !queryRows.empty();
            co_await ruvia::redis(context).ping();
            redisReady = true;
        } catch (...) {
        }

        Snapshots snapshots;
        if (expectedWorkers != 0) {
            try {
                snapshots = co_await loadSnapshots(context, expectedWorkers, { "ready", "health" });
            } catch (...) {
                // 无快照时仍返回可解析的 not_ready 响应。
            }
        }

        bool ready = databaseReady && redisReady && !snapshots.empty();
        bool degraded = false;
        OperationsReadiness result;
        auto& workers = result.ensure<"workers">();
        workers.reserve(snapshots.size());
        for (std::size_t index = 0; index < snapshots.size(); ++index) {
            const auto& snapshot = snapshots[index];
            auto& worker = workers.insert_or_assign(std::to_string(index));
            if (snapshot) {
                auto health = ruvia::parse_json<service::message::worker_metrics::WorkerHealth>(snapshot->get<"health">().view());
                if (health && health->has_value<"alerts">()) {
                    const auto status = health->get<"status">().view();
                    ready = ready && snapshot->get<"ready">() && status != "not_ready";
                    degraded = degraded || status == "degraded";
                    // 顶层沿用首个有效 Worker 的明细，状态则覆盖全部 Worker。
                    if (!result.has_value<"components">()) {
                        result.set<"components">(health->get<"components">().clone())
                            .set<"alerts">(health->get<"alerts">()->clone());
                    }
                    worker = std::move(*health);
                    continue;
                }
            }
            ready = false;
            worker.set<"status">("not_ready");
            (void)worker.ensure<"components">();
        }
        (void)result.ensure<"components">();
        (void)result.ensure<"alerts">();
        result.set<"status">(!ready ? "not_ready" : degraded ? "degraded"
                                                             : "ready");
        co_return result;
    }

    static ruvia::task<std::string> metrics(ruvia::context& context) {
        const auto expectedWorkers = workerCount(context);
        if (expectedWorkers == 0) {
            co_return fallbackMetrics();
        }
        try {
            auto snapshots = co_await loadSnapshots(context, expectedWorkers, { "metrics", "outbox_oldest_at_ms" });
            std::set<std::string, std::less<>> typeLines;
            std::string output;
            for (auto& snapshot : snapshots) {
                if (!snapshot) {
                    continue;
                }
                const auto oldestAt = snapshot->get<"outbox_oldest_at_ms">();
                auto metrics = std::move(*snapshot).take<"metrics">().take_string();
                // Age advances at read time from the last real queue observation;
                // health lease renewal never performs a business aggregate query.
                constexpr std::string_view ageMetric{ "iot_engine_outbox_oldest_age_ms{" };
                if (const auto start = metrics.find(ageMetric); start != std::string::npos) {
                    const auto space = metrics.find(' ', start);
                    const auto end = metrics.find('\n', space);
                    if (space != std::string::npos && end != std::string::npos) {
                        const auto age = oldestAt == 0 ? 0 : std::max<std::int64_t>(0, service::message::utcNowMilliseconds() - oldestAt);
                        metrics.replace(space + 1, end - space - 1, std::to_string(age));
                    }
                }
                std::istringstream lines(std::move(metrics));
                for (std::string line; std::getline(lines, line);) {
                    if (line.starts_with("# TYPE ") && !typeLines.emplace(line).second) {
                        continue;
                    }
                    output.append(line);
                    output.push_back('\n');
                }
            }
            co_return output.empty() ? fallbackMetrics() : std::move(output);
        } catch (...) {
            co_return fallbackMetrics();
        }
    }

  private:
    static std::size_t workerCount(const ruvia::context& context) noexcept {
        try {
            const auto& identity = context.worker_state<std::optional<service::common::WorkerIdentity>>();
            return identity ? identity->count : 0;
        } catch (const std::logic_error&) {
            return 0;
        }
    }

    static ruvia::task<Snapshots> loadSnapshots(ruvia::context& context, std::size_t count, std::array<std::string_view, 2> fields) {
        const auto& identity = context.worker_state<std::optional<service::common::WorkerIdentity>>().value();
        auto snapshots = ruvia::redis(context).repository<entities::WorkerSnapshotEntity>();
        Snapshots result;
        result.reserve(count);
        for (std::size_t index = 0; index < count; ++index) {
            const auto snapshotId = service::message::worker_metrics::snapshotId(index, identity.instanceId);
            result.emplace_back(co_await snapshots.find_by_id(snapshotId, fields));
        }
        co_return result;
    }

    static std::string fallbackMetrics() {
        return "# TYPE iot_engine_ready gauge\n"
               "iot_engine_ready 0\n";
    }
};

} // namespace service::system
