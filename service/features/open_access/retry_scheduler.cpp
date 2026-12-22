#include "service/features/open_access/retry_scheduler.h"

#include <cstddef>
#include <exception>
#include <string_view>
#include <vector>

#include <ruvia/timeout_duration.h>
#include <ruvia/worker_timer.h>

#include "service/features/open_access/delivery_batch.h"
#include "service/features/open_access/delivery_catalog.h"
#include "service/features/open_access/delivery_store.h"
#include "service/features/open_access/target_delivery.h"

namespace service::access::delivery {

namespace {
const Target* currentTarget(const Catalog& catalog, const DeliveryRetryRecord& record) {
    const auto device = catalog.find(record.delivery.deviceId);
    if (device == catalog.end()) {
        return nullptr;
    }
    const auto targets = device->second.targets.find(record.delivery.eventType);
    if (targets == device->second.targets.end()) {
        return nullptr;
    }
    for (const auto& target : targets->second) {
        // 原有待办不含 access_key_id，仍需通过当前设备和事件授权；新待办不可跨 Key 转移。
        if (target.id == record.targetId && (record.accessKeyId.empty() || target.accessKeyId == record.accessKeyId)) {
            return &target;
        }
    }
    return nullptr;
}
} // namespace

ruvia::task<void> DeliveryRetryScheduler::runDue(ruvia::web_worker_context& context, ruvia::stop_token stop) {
    try {
        const auto claim = co_await claimRetries(context);
        if (claim.records.empty()) {
            deadline_.reset();
            if (claim.wait) {
                deadline_ = ruvia::deadline_after(*claim.wait);
            }
            co_return;
        }
        std::vector<std::string_view> deviceIds;
        std::vector<std::string_view> targetIds;
        deviceIds.reserve(claim.records.size());
        targetIds.reserve(claim.records.size());
        for (const auto& record : claim.records) {
            deviceIds.push_back(record.delivery.deviceId);
            targetIds.push_back(record.targetId);
        }
        const auto catalog = co_await loadCatalog(context, deviceIds, targetIds);
        co_await runBatch(context.worker(), claim.records.size(), stop, [&](std::size_t index, ruvia::stop_token token) -> ruvia::task<void> {
            const auto& record = claim.records[index];
            const auto* target = currentTarget(catalog, record);
            if (co_await prepareRetry(context, record, claim.token, target != nullptr)) {
                co_await targets_.attempt(context, *target, record.delivery, token, claim.token, record.attempts);
            }
        });
        // 一轮只取一批，让新事件和投递结果也有消费机会。
        deadline_ = std::chrono::steady_clock::now();
    } catch (const std::exception&) {
        deadline_ = ruvia::deadline_after(kRetryInitialDelay);
        throw;
    }
}

} // namespace service::access::delivery
