#include "service/features/open_access/retry_scheduler.h"

#include <array>
#include <cstddef>
#include <exception>
#include <span>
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
        if (target->id == record.targetId && target->kind() == record.targetKind && target->accessKeyId == record.accessKeyId) {
            return target.get();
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
        std::array<RetryTarget, kTargetConcurrency> targets;
        auto batch = std::span(targets).first(claim.records.size());
        for (std::size_t index = 0; index < batch.size(); ++index) {
            batch[index].target = currentTarget(catalog, claim.records[index]);
        }
        co_await prepareRetries(context, claim, batch);
        co_await runBatch(context.worker(), batch.size(), stop, [&](std::size_t index, ruvia::stop_token token) -> ruvia::task<void> {
            auto& item = batch[index];
            if (item.error || !item.target) {
                co_return;
            }
            const auto& record = claim.records[index];
            try {
                co_await targets_.attempt(context, *item.target, record.delivery, token, claim.token, record.attempts);
            } catch (...) {
                item.error = std::current_exception();
            }
        });
        for (const auto& item : batch) {
            if (item.error) {
                std::rethrow_exception(item.error);
            }
        }
        // 一轮只取一批，让新事件和投递结果也有消费机会。
        deadline_ = std::chrono::steady_clock::now();
    } catch (const std::exception&) {
        deadline_ = ruvia::deadline_after(kRetryInitialDelay);
        throw;
    }
}

} // namespace service::access::delivery
