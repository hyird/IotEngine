#include "service/features/collector/snapshot/snapshot.runtime.h"

#include <algorithm>
#include <exception>
#include <memory>
#include <utility>
#include <vector>

#include <ruvia/timeout_duration.h>

#include "service/features/collector/collector.processor.h"
#include "service/features/collector/session/session.runtime.h"
#include "service/features/collector/state/state.processor.h"
#include "service/features/collector/tcp/tcp.transport.h"
#include "service/infra/logging/log.h"

namespace service::collector {

namespace {
constexpr std::size_t kLinkBatch = 128;
}

SnapshotManager::SnapshotManager(ruvia::redis_executor redis, const common::WorkerIdentity& identity, const std::string& workerInstanceId, ruvia::task_group& scope, SessionRuntime& sessions, const TcpTransport& tcp)
    : redis_(std::move(redis)), identity_(identity), workerInstanceId_(workerInstanceId), scope_(scope), sessions_(sessions), tcp_(tcp) {}

ruvia::task<void> SnapshotManager::initialize() {
    loadedConfigVersion_ = co_await config::activeVersion(redis_);
    sessions_.initialize(std::make_shared<const RuntimeSnapshot>(co_await config::load(redis_, loadedConfigVersion_, identity_.index, identity_.count)));
    co_await CollectorStateProcessor::publishWorker(redis_, identity_.index, workerInstanceId_, loadedConfigVersion_, identity_.instanceId);
    // 首次续租分散在一个周期内，不让所有 Worker 同时向 Redis 提交整批设备路由。
    nextStateRefresh_ = ruvia::deadline_after(std::chrono::milliseconds(5000 * (identity_.index + 1) / identity_.count));
}

ruvia::task<void> SnapshotManager::refresh() {
    // 加载期间收到的下一次变更留到下一轮。
    if (std::exchange(needsConfigSnapshot_, false)) {
        co_await refreshConfigState();
    }
    if (Clock::now() >= nextStateRefresh_) {
        co_await renewWorkerState();
    }
}

ruvia::task<void> SnapshotManager::refreshConfigState() {
    auto version = co_await config::activeVersion(redis_);
    if (version == loadedConfigVersion_) {
        co_return;
    }
    auto snapshot = std::make_shared<const RuntimeSnapshot>(co_await config::load(redis_, version, identity_.index, identity_.count));
    const auto previous = sessions_.snapshot();
    const auto plan = sessions_.reconcile(snapshot);
    co_await sessions_.refresh(plan);
    for (const auto& link : previous->links) {
        if (!snapshot->findLink(link.id)) {
            dirtyLinkStates_.erase(link.id);
            co_await CollectorStateProcessor::eraseLink(redis_, link.id, identity_.index, workerInstanceId_, identity_.instanceId);
        }
    }
    co_await CollectorStateProcessor::publishWorker(redis_, identity_.index, workerInstanceId_, version, identity_.instanceId);
    loadedConfigVersion_ = std::move(version);
}

ruvia::task<void> SnapshotManager::erase() {
    return CollectorStateProcessor::eraseWorker(redis_, identity_.index, workerInstanceId_, identity_.instanceId);
}

void SnapshotManager::update(const std::string& linkId) {
    if (stopping_) {
        return;
    }
    dirtyLinkStates_.insert(linkId);
    if (ruvia::lane_lease lease{ flushingLinkStates_ }) {
        scope_.spawn(flushLinkStates(std::move(lease)));
    }
}

auto SnapshotManager::renewWorkerState() -> ruvia::task<void> {
    nextStateRefresh_ = ruvia::deadline_after(std::chrono::seconds(5));
    co_await sessions_.renewRoutes();
    co_await CollectorStateProcessor::renewWorkerSnapshot(redis_, identity_.index, workerInstanceId_, loadedConfigVersion_, identity_.instanceId);
    const auto snapshot = sessions_.snapshot();
    std::vector<CollectorLinkRecord> batch;
    batch.reserve((std::min)(kLinkBatch, snapshot->links.size()));
    for (const auto& link : snapshot->links) {
        // 报文只更新 TCP 本地时间戳，随已有租约批次同步，不另设逐链路定时器。
        const auto state = tcp_.linkState(link.id);
        if (!state) {
            continue;
        }
        batch.push_back(CollectorLinkRecord::fromState(*state, identity_.instanceId));
        if (batch.size() == kLinkBatch) {
            co_await CollectorStateProcessor::writeLinkSnapshots(redis_, batch, workerInstanceId_, LinkWrite::Retain);
            batch.clear();
        }
    }
    if (!batch.empty()) {
        co_await CollectorStateProcessor::writeLinkSnapshots(redis_, batch, workerInstanceId_, LinkWrite::Retain);
    }
}

auto SnapshotManager::flushLinkStates(ruvia::lane_lease lease) -> ruvia::task<void> {
    const auto active = std::move(lease);
    std::vector<CollectorLinkRecord> batch;
    while (!stopping_ && !dirtyLinkStates_.empty()) {
        // 挂起后的新变化进入下一轮，热点链路不能反复插队。
        auto dirty = std::exchange(dirtyLinkStates_, {});
        auto next = dirty.begin();
        while (!stopping_ && next != dirty.end()) {
            batch.clear();
            for (; next != dirty.end() && batch.size() < kLinkBatch; ++next) {
                if (const auto state = tcp_.linkState(*next)) {
                    batch.push_back(CollectorLinkRecord::fromState(*state, identity_.instanceId));
                }
            }
            if (batch.empty()) {
                break;
            }
            try {
                co_await CollectorStateProcessor::writeLinkSnapshots(redis_, batch, workerInstanceId_, LinkWrite::Publish);
            } catch (const std::exception& error) {
                if (!stopping_) {
                    LOG_WARN << "[Collector] link snapshot batch failed: count=" << batch.size() << " " << error.what();
                }
            }
        }
    }
}

} // namespace service::collector
