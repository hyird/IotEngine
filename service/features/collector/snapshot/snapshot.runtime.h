#pragma once

#include <chrono>
#include <set>
#include <string>

#include <ruvia/lane_lease.h>
#include <ruvia/redis_executor.h>
#include <ruvia/task.h>
#include <ruvia/task_group.h>

#include "service/common/worker/identity.h"

namespace service::collector {

class SessionRuntime;
class TcpTransport;

// 各 Collector 读取本分片的配置；协议引擎持有唯一生效快照。
class SnapshotManager final {
  public:
    using Clock = std::chrono::steady_clock;
    SnapshotManager(ruvia::redis_executor redis, const common::WorkerIdentity& identity, const std::string& workerInstanceId, ruvia::task_group& scope, SessionRuntime& sessions, const TcpTransport& tcp);
    SnapshotManager(const SnapshotManager&) = delete;
    SnapshotManager& operator=(const SnapshotManager&) = delete;

    ruvia::task<void> initialize();

    void requestRecovery() noexcept { needsConfigSnapshot_ = true; }

    [[nodiscard]] Clock::time_point nextDeadline() const noexcept { return nextStateRefresh_; }

    ruvia::task<void> refresh();
    void update(const std::string& linkId);

    void stop() noexcept { stopping_ = true; }

    ruvia::task<void> erase();

  private:
    ruvia::task<void> refreshConfigState();
    ruvia::task<void> renewWorkerState();
    ruvia::task<void> flushLinkStates(ruvia::lane_lease lease);

    ruvia::redis_executor redis_;
    const common::WorkerIdentity& identity_;
    const std::string& workerInstanceId_;
    ruvia::task_group& scope_;
    SessionRuntime& sessions_;
    const TcpTransport& tcp_;
    std::string loadedConfigVersion_;
    Clock::time_point nextStateRefresh_{};
    std::set<std::string, std::less<>> dirtyLinkStates_;
    bool flushingLinkStates_ = false;
    bool needsConfigSnapshot_ = false;
    bool stopping_ = false;
};

} // namespace service::collector
