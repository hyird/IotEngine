#include "service/features/collector/ownership/ownership.runtime.h"

#include <exception>
#include <utility>
#include <vector>

#include <ruvia/timeout_duration.h>

#include "service/features/collector/ownership/ownership.processor.h"
#include "service/infra/logging/log.h"

namespace service::collector {

TargetLeaseManager::TargetLeaseManager(ruvia::redis_executor redis, const common::WorkerIdentity& identity, DeadlineScheduler& scheduler, ruvia::task_group& scope, Revoked revoked)
    : redis_(std::move(redis)), ownerPrefix_(identity.instanceId + ":worker:" + std::to_string(identity.index) + ":"), scheduler_(scheduler), scope_(scope), revoked_(std::move(revoked)) {}

void TargetLeaseManager::request(ClientTargetKey target, std::string connectionId, std::function<void(bool)> completed) {
    if (stopped_) {
        completed(false);
        return;
    }
    scope_.spawn(claim(std::move(target), std::move(connectionId), std::move(completed)));
}

ruvia::task<void> TargetLeaseManager::claim(ClientTargetKey target, std::string connectionId, std::function<void(bool)> completed) {
    const auto began = Clock::now();
    bool granted = false;
    try {
        const auto retained = co_await ownership::retainTarget(redis_.with_options({ .timeout_ = std::chrono::seconds(3) }), target.first, target.second, ownerToken(connectionId));
        if (retained) {
            if (!stopped_ && Clock::now() - began < kValidity && !leases_.contains(target)) {
                auto current = leases_.try_emplace(target, std::move(connectionId)).first;
                arm(current->first, current->second, began);
                scheduleRenewal();
                granted = true;
            } else {
                co_await releaseRemote(std::move(target), std::move(connectionId));
            }
        }
    } catch (const std::exception& error) {
        LOG_WARN << "[Collector] target_claim_failed: " << error.what();
    } catch (...) {
        LOG_WARN << "[Collector] target_claim_failed: unknown error";
    }
    if (completed) {
        completed(granted);
    }
}

void TargetLeaseManager::release(ClientTargetKey target, std::string connectionId) {
    const auto current = leases_.find(target);
    if (stopped_ || current == leases_.end() || current->second.connectionId != connectionId) {
        return;
    }
    scheduler_.cancel(current->second.token);
    leases_.erase(current);
    scheduleRenewal();
    scope_.spawn(releaseRemote(std::move(target), std::move(connectionId)));
}

ruvia::task<void> TargetLeaseManager::releaseRemote(ClientTargetKey target, std::string connectionId) {
    try {
        co_await ownership::releaseTarget(redis_, target.first, target.second, ownerToken(connectionId));
    } catch (const std::exception& error) {
        LOG_WARN << "[Collector] target_release_failed: " << error.what();
    } catch (...) {
        LOG_WARN << "[Collector] target_release_failed: unknown error";
    }
}

ruvia::task<void> TargetLeaseManager::renew() {
    if (stopped_ || leases_.empty()) {
        co_return;
    }
    std::vector<ownership::TargetRenewal> items;
    items.reserve(leases_.size());
    for (const auto& [target, lease] : leases_) {
        items.push_back({ target, ownerToken(lease.connectionId), lease.token });
    }
    const auto began = Clock::now();
    std::vector<bool> results;
    try {
        results = co_await ownership::renewTargetsBatch(redis_.with_options({ .timeout_ = std::chrono::seconds(3) }), items);
    } catch (const std::exception& error) {
        LOG_WARN << "[Collector] target_renew_batch_failed: " << error.what();
    } catch (...) {
        LOG_WARN << "[Collector] target_renew_batch_failed: unknown error";
    }
    for (std::size_t index = 0; !stopped_ && index < items.size(); ++index) {
        const auto& item = items[index];
        const auto current = leases_.find(item.target);
        // 续约等待期间可能已经释放、重新认领或完成更新一轮续期。
        if (current == leases_.end() || current->second.token != item.generation) {
            continue;
        }
        const auto now = Clock::now();
        if (index < results.size() && results[index] && now - began < kValidity && now < current->second.expiresAt) {
            arm(current->first, current->second, began);
        } else {
            revoke(item.target, "target_ownership_lost");
        }
    }
}

void TargetLeaseManager::scheduleRenewal() {
    if (stopped_ || leases_.empty()) {
        scheduler_.cancel(std::exchange(renewal_, 0));
    } else if (!renewal_) {
        renewal_ = scheduler_.scheduleAfter(std::chrono::seconds(5), [this] {
            renewal_ = 0;
            scope_.spawn(renew());
            scheduleRenewal();
        });
    }
}

void TargetLeaseManager::arm(const ClientTargetKey& target, Lease& lease, Clock::time_point began) {
    scheduler_.cancel(lease.token);
    lease.expiresAt = ruvia::deadline_after(began, kValidity);
    lease.token = scheduler_.schedule(lease.expiresAt, [this, target] {
        revoke(target, "target_ownership_expired");
    });
}

void TargetLeaseManager::revoke(const ClientTargetKey& target, std::string reason) {
    // 先移除，再允许 TCP 关闭同步重入 release。
    auto removed = leases_.extract(target);
    scheduler_.cancel(removed.mapped().token);
    scheduleRenewal();
    revoked_(removed.key(), removed.mapped().connectionId, std::move(reason));
}

void TargetLeaseManager::stop() noexcept {
    stopped_ = true;
    scheduler_.cancel(std::exchange(renewal_, 0));
    for (auto& [target, lease] : leases_) {
        scheduler_.cancel(std::exchange(lease.token, 0));
    }
}

ruvia::task<void> TargetLeaseManager::releaseAll() {
    while (!leases_.empty()) {
        auto lease = leases_.extract(leases_.begin());
        co_await releaseRemote(std::move(lease.key()), std::move(lease.mapped().connectionId));
    }
}

} // namespace service::collector
