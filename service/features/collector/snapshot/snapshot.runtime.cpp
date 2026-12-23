#include "service/features/collector/snapshot/snapshot.runtime.h"

#include <algorithm>
#include <exception>
#include <memory>
#include <utility>

#include <ruvia/timeout_duration.h>

#include "service/common/messaging/envelope.h"
#include "service/features/collector/collector.processor.h"
#include "service/features/collector/ownership/ownership.processor.h"
#include "service/features/collector/session/session.runtime.h"
#include "service/features/collector/snapshot/snapshot.protocol.h"
#include "service/features/collector/state/state.processor.h"
#include "service/infra/logging/log.h"
#include "service/infra/worker/uuid_v7.h"

namespace service::collector {

SnapshotManager::SnapshotManager(ruvia::redis_executor redis, common::UuidV7State& uuidState, const common::WorkerIdentity& identity, const std::string& workerInstanceId, ruvia::task_group& scope, SessionRuntime& sessions)
    : redis_(std::move(redis)), uuidState_(uuidState), identity_(identity), workerInstanceId_(workerInstanceId), scope_(scope), sessions_(sessions) {}

ruvia::task<ownership::OwnedSnapshot> SnapshotManager::retainLinks(bool refresh) {
    auto owned = co_await ownership::retain(redis_, desiredSnapshot_, identity_.instanceId, linkLeases_, refresh ? nullptr : sessions_.snapshot());
    nextOwnershipRefresh_ = owned.nextLeaseWait ? std::optional{ ruvia::deadline_after(*owned.nextLeaseWait) } : std::nullopt;
    co_return owned;
}

ruvia::task<void> SnapshotManager::initialize() {
    loadedConfigVersion_ = co_await config::activeVersion(redis_);
    desiredConfigVersion_ = loadedConfigVersion_;
    desiredSnapshot_ = std::make_shared<const RuntimeSnapshot>(co_await config::load(redis_, desiredConfigVersion_, identity_.index, identity_.count));
    auto owned = co_await retainLinks(true);
    loadedSignature_ = config::signature(*owned.snapshot);
    sessions_.initialize(std::move(owned.snapshot));
    co_await CollectorStateProcessor::publishWorker(redis_, identity_.index, workerInstanceId_, loadedConfigVersion_, identity_.instanceId);
    // 首次续租分散在一个周期内，不让所有 Worker 同时向 Redis 提交整批设备路由。
    nextStateRefresh_ = ruvia::deadline_after(std::chrono::milliseconds(5000 * (identity_.index + 1) / identity_.count));
    nextConfigRecovery_ = ruvia::deadline_after(kConfigRecoveryWindow);
}

SnapshotManager::Clock::time_point SnapshotManager::nextDeadline() const noexcept {
    const auto deadline = (std::min)(nextStateRefresh_, nextConfigRecovery_);
    return nextOwnershipRefresh_ ? (std::min)(deadline, *nextOwnershipRefresh_) : deadline;
}

ruvia::task<bool> SnapshotManager::poll(bool notified) {
    const auto now = Clock::now();
    const bool recoverConfig = now >= nextConfigRecovery_;
    const bool readSnapshot = notified || needsConfigSnapshot_ || recoverConfig;
    const bool missedNotification = recoverConfig && !notified && !needsConfigSnapshot_;
    if (readSnapshot) {
        nextConfigRecovery_ = ruvia::deadline_after(now, kConfigRecoveryWindow);
    }
    bool changed = false;
    if (readSnapshot || (nextOwnershipRefresh_ && now >= *nextOwnershipRefresh_)) {
        changed = co_await refreshConfigState(readSnapshot);
    }
    if (changed && missedNotification) {
        LOG_WARN << "[Collector] runtime config recovered without a notification: version=" << loadedConfigVersion_;
    }
    if (now >= nextStateRefresh_) {
        co_await renewWorkerState();
    }
    co_return changed;
}

ruvia::task<void> SnapshotManager::onTimeout() {
    const auto now = std::chrono::steady_clock::now();
    if (nextOwnershipRefresh_ && now >= *nextOwnershipRefresh_) {
        (void)co_await refreshConfigState(false);
    }
    if (now >= nextConfigRecovery_) {
        nextConfigRecovery_ = ruvia::deadline_after(now, kConfigRecoveryWindow);
        if (co_await refreshConfigState(true)) {
            LOG_WARN << "[Collector] runtime config recovered without a notification: version=" << loadedConfigVersion_;
        }
    }
    if (now >= nextStateRefresh_) {
        co_await renewWorkerState();
    }
}

ruvia::task<bool> SnapshotManager::refreshConfigState(bool readSnapshot) {
    if (readSnapshot) {
        auto version = co_await config::activeVersion(redis_);
        if (version != desiredConfigVersion_) {
            desiredSnapshot_ = std::make_shared<const RuntimeSnapshot>(co_await config::load(redis_, version, identity_.index, identity_.count));
            desiredConfigVersion_ = std::move(version);
        }
        linkLeases_.clear();
    }
    auto owned = co_await retainLinks(readSnapshot);
    if (!readSnapshot && !owned.ownershipChanged) {
        co_return false;
    }
    auto signature = config::signature(*owned.snapshot);
    const bool changed = desiredConfigVersion_ != loadedConfigVersion_ || signature != loadedSignature_;
    if (changed) {
        std::vector<std::string> removedLinks;
        const auto previous = sessions_.snapshot();
        for (const auto& link : previous->links) {
            if (!owned.snapshot->findLink(link.id)) {
                removedLinks.push_back(link.id);
            }
        }
        // 在让出执行权前同步切换协议、传输、派生计算和入站诊断的配置。
        const auto plan = sessions_.reconcile(std::move(owned.snapshot));
        loadedSignature_ = std::move(signature);
        for (const auto& linkId : removedLinks) {
            dirtyLinkStates_.erase(linkId);
            linkStates_.erase(linkId);
            co_await CollectorStateProcessor::eraseLink(redis_, linkId, identity_.index, workerInstanceId_, identity_.instanceId);
        }
        co_await sessions_.refresh(plan);
        loadedConfigVersion_ = desiredConfigVersion_;
        co_await CollectorStateProcessor::publishWorker(redis_, identity_.index, workerInstanceId_, loadedConfigVersion_, identity_.instanceId);
    }
    needsConfigSnapshot_ = false;
    co_return changed;
}

ruvia::task<void> SnapshotManager::erase() {
    return CollectorStateProcessor::eraseWorker(redis_, identity_.index, workerInstanceId_, identity_.instanceId);
}

void SnapshotManager::update(LinkState state) {
    if (stopping_) {
        return;
    }
    dirtyLinkStates_.insert(state.linkId);
    linkStates_.insert_or_assign(state.linkId, std::move(state));
    if (ruvia::lane_lease lease{ flushingLinkStates_ }) {
        scope_.spawn(flushLinkStates(std::move(lease)));
    }
}

auto SnapshotManager::renewWorkerState() -> ruvia::task<void> {
    nextStateRefresh_ = ruvia::deadline_after(std::chrono::seconds(5));
    co_await sessions_.renewRoutes();
    co_await CollectorStateProcessor::renewWorkerSnapshot(redis_, identity_.index, workerInstanceId_, loadedConfigVersion_, identity_.instanceId);
    std::vector<message::StreamMessage> snapshots;
    const auto snapshot = sessions_.snapshot();
    snapshots.reserve(snapshot->links.size());
    for (const auto& link : snapshot->links) {
        const auto state = linkStates_.find(link.id);
        if (state == linkStates_.end()) {
            continue;
        }
        snapshots.push_back({ {}, linkStateFields(state->second) });
    }
    co_await CollectorStateProcessor::retainLinkSnapshotsBatch(redis_, snapshots, identity_.index, identity_.instanceId);
}

auto SnapshotManager::linkStateFields(const LinkState& state) -> std::vector<message::StreamField> {
    std::string endpoints;
    for (const auto& endpoint : state.remoteEndpoints) {
        if (!endpoints.empty()) {
            endpoints.push_back(',');
        }
        endpoints += endpoint;
    }
    std::vector<message::StreamField> fields{
        { "message_id", service::infra::nextUuidV7(uuidState_) },
        { "worker_instance_id", workerInstanceId_ },
        { "link_id", state.linkId },
        { "worker_id", std::to_string(state.workerIndex) },
        { "state", state.state },
        { "state_reason", state.reason },
        { "error", state.error },
        { "connection_count", std::to_string(state.remoteEndpoints.size()) },
        { "remote_endpoints", endpoints },
        { "last_activity_at_ms", std::to_string(state.lastActivityAtMs) },
        { "created_at_ms", std::to_string(message::utcNowMilliseconds()) }
    };
    for (const auto& target : state.targets) {
        const auto prefix = "target:" + target.id + ':';
        fields.push_back({ prefix + "state", target.state });
        fields.push_back({ prefix + "reason", target.reason });
        fields.push_back({ prefix + "error", target.error });
        fields.push_back(
            { prefix + "last_activity_at_ms", std::to_string(target.lastActivityAtMs) }
        );
    }
    return fields;
}

auto SnapshotManager::flushLinkStates(ruvia::lane_lease lease) -> ruvia::task<void> {
    const auto active = std::move(lease);
    while (!stopping_ && !dirtyLinkStates_.empty()) {
        const auto next = dirtyLinkStates_.begin();
        const auto linkId = *next;
        dirtyLinkStates_.erase(next);
        const auto state = linkStates_.find(linkId);
        if (state == linkStates_.end()) {
            continue;
        }
        try {
            const message::StreamMessage event{ {}, linkStateFields(state->second) };
            co_await CollectorStateProcessor::storeLinkEvent(redis_, event, identity_.index, identity_.instanceId);
        } catch (const std::exception& error) {
            if (!stopping_) {
                LOG_WARN << "[Collector] link state write failed for " << linkId << ": " << error.what();
            }
        }
    }
}

} // namespace service::collector
