#pragma once

#include <chrono>
#include <cstddef>
#include <exception>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/event_loop_ref.h>
#include <ruvia/redis_executor.h>
#include <ruvia/task.h>
#include <ruvia/task_group.h>

#include "service/common/live/live.port.h"
#include "service/common/messaging/stream.h"
#include "service/common/types/uuid.h"
#include "service/common/worker/identity.h"
#include "service/features/collector/ownership/ownership.runtime.h"
#include "service/features/collector/scheduling/scheduling.runtime.h"
#include "service/features/collector/session/session.runtime.h"
#include "service/features/collector/snapshot/snapshot.runtime.h"
#include "service/features/collector/tcp/tcp.transport.h"
#include "service/infra/logging/log.h"
#include "service/infra/worker/wake.h"

namespace service::collector {

// 停机步骤失败只记录后继续后续步骤；只能在 catch 块内调用。
inline void logShutdownFailure(std::string_view step) noexcept {
    try {
        throw;
    } catch (const std::exception& error) {
        LOG_ERROR << "[Collector] shutdown_" << step << "_failed: " << error.what();
    } catch (...) {
        LOG_ERROR << "[Collector] shutdown_" << step << "_failed: unknown error";
    }
}

class CollectorWorker final {
  public:
    CollectorWorker(ruvia::event_loop_ref loop, std::unique_ptr<ruvia::redis_client> redisClient, common::WorkerIdentity identity, std::shared_ptr<service::common::LivePort> hub, std::shared_ptr<const telemetry::Router> router);
    ~CollectorWorker();

    CollectorWorker(const CollectorWorker&) = delete;
    CollectorWorker& operator=(const CollectorWorker&) = delete;

    [[nodiscard]] ruvia::task<void> initialize();

    // 停止本组件业务；装配方在所有共用本 Worker Redis 的业务停止后调用 shutdownRedis()。
    [[nodiscard]] ruvia::task<void> shutdown();

    [[nodiscard]] std::size_t index() const noexcept { return identity_.index; }

    [[nodiscard]] ruvia::event_loop_ref eventLoop() const { return loop_; }

    [[nodiscard]] ruvia::redis_executor redisExecutor() const { return redisClient_->executor(); }

    [[nodiscard]] ruvia::task<void> shutdownRedis() {
        return redisClient_->shutdown();
    }

  private:
    struct Input {
        std::string stream;
        bool recovering = true;
    };

    void stop() noexcept;
    void scheduleTick(std::chrono::milliseconds delay = std::chrono::milliseconds(0));
    void recoverInputs() noexcept;
    void recoverClaimedMessages(std::string_view error);
    ruvia::task<void> tick();
    ruvia::task<void> waitForWork();
    ruvia::task<bool> consumeConfig();
    ruvia::task<bool> consumeControl();
    ruvia::task<bool> consumeCommand(bool high);
    ruvia::task<std::vector<message::StreamMessage>> readAvailable(Input& input, std::size_t count);

    static constexpr auto kFailureDelay = std::chrono::milliseconds(250);
    static constexpr std::size_t kCommandConsumeBatch = 16;
    const common::WorkerIdentity identity_;
    common::UuidV7State uuidState_;
    const std::string workerInstanceId_;
    const std::string group_{ "iot-engine:collector" };
    const std::string consumer_;
    Input config_;
    Input control_;
    Input high_;
    Input normal_;
    ruvia::event_loop_ref loop_;
    ruvia::worker_ref workerHandle_;
    std::unique_ptr<ruvia::redis_client> redisClient_;
    ruvia::redis_executor redis_;
    std::shared_ptr<common::LivePort> hub_;
    service::infra::WakeLatch workWake_;
    DeadlineScheduler scheduler_;
    DeadlineScheduler::Token tickToken_ = 0;
    bool stopping_ = false;
    ruvia::task_group scope_;
    TcpTransport tcp_;
    TargetLeaseManager targets_;
    SessionRuntime sessions_;
    SnapshotManager snapshots_;
    std::shared_ptr<common::LivePort::Watcher> workWatcher_;
};

} // namespace service::collector
