#pragma once

#include <chrono>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <vector>

#include <ruvia/lane_lease.h>
#include <ruvia/redis_executor.h>
#include <ruvia/task.h>
#include <ruvia/task_group.h>

#include "service/common/messaging/stream.h"
#include "service/common/types/uuid.h"
#include "service/common/worker/identity.h"
#include "service/features/collector/collector.types.h"
#include "service/features/collector/tcp/tcp.types.h"

namespace service::collector {

class SessionRuntime;

// 保留本 Worker 的期望配置和链路租约；实际启用的不可变快照只由协议引擎发布。
class SnapshotManager final {
  public:
    using Clock = std::chrono::steady_clock;
    SnapshotManager(ruvia::redis_executor redis, common::UuidV7State& uuidState, const common::WorkerIdentity& identity, const std::string& workerInstanceId, ruvia::task_group& scope, SessionRuntime& sessions);
    SnapshotManager(const SnapshotManager&) = delete;
    SnapshotManager& operator=(const SnapshotManager&) = delete;

    ruvia::task<void> initialize();

    void requestRecovery() noexcept { needsConfigSnapshot_ = true; }

    [[nodiscard]] Clock::time_point nextDeadline() const noexcept;
    ruvia::task<bool> poll(bool notified);
    ruvia::task<void> onTimeout();
    void update(LinkState state);

    void stop() noexcept { stopping_ = true; }

    ruvia::task<void> erase();

  private:
    ruvia::task<bool> refreshConfigState(bool readSnapshot);
    ruvia::task<ownership::OwnedSnapshot> retainLinks(bool refresh);
    ruvia::task<void> renewWorkerState();
    [[nodiscard]] std::vector<message::StreamField> linkStateFields(const LinkState& state);
    ruvia::task<void> flushLinkStates(ruvia::lane_lease lease);

    static constexpr auto kConfigRecoveryWindow = std::chrono::seconds(60);
    ruvia::redis_executor redis_;
    common::UuidV7State& uuidState_;
    const common::WorkerIdentity& identity_;
    const std::string& workerInstanceId_;
    ruvia::task_group& scope_;
    SessionRuntime& sessions_;
    std::shared_ptr<const RuntimeSnapshot> desiredSnapshot_;
    std::string desiredConfigVersion_;
    std::string loadedConfigVersion_;
    std::string loadedSignature_;
    std::map<std::string, ownership::LinkLease, std::less<>> linkLeases_;
    std::optional<Clock::time_point> nextOwnershipRefresh_;
    Clock::time_point nextConfigRecovery_{};
    Clock::time_point nextStateRefresh_{};
    std::map<std::string, LinkState, std::less<>> linkStates_;
    std::set<std::string, std::less<>> dirtyLinkStates_;
    bool flushingLinkStates_ = false;
    bool needsConfigSnapshot_ = false;
    bool stopping_ = false;
};

} // namespace service::collector
