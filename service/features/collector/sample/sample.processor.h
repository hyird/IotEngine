#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

#include <ruvia/redis_executor.h>
#include <ruvia/task.h>
#include <ruvia/task_group.h>
#include <ruvia/worker_ref.h>
#include <ruvia/worker_wait.h>

#include "service/common/telemetry/parsed.message.h"
#include "service/common/worker/identity.h"
#include "service/features/collector/collector.types.h"

namespace service::collector {

// 只投影配置和发布原始样本；派生计算与过期统一由设备分区的消费者推进。
class CollectorSampleProcessor final {
  public:
    using PollFailure = std::function<void(const message::ParsedDeviceMessage&, std::uint64_t, std::string_view)>;

    CollectorSampleProcessor(ruvia::redis_executor redis, const common::WorkerIdentity& identity, ruvia::worker_ref worker, ruvia::task_group& scope, PollFailure pollFailure);

    CollectorSampleProcessor(const CollectorSampleProcessor&) = delete;
    CollectorSampleProcessor& operator=(const CollectorSampleProcessor&) = delete;

    void reload(const RuntimeSnapshot& snapshot);

    // 只接管无确认依赖的完整轮询。未取得窗口时不移动样本，由原连接等待 append。
    [[nodiscard]] bool trySubmitPoll(ProtocolAction& action, std::uint64_t sessionEpoch);
    ruvia::task<void> flushPolls(std::optional<std::string_view> connectionId = std::nullopt);

    // 在本 Worker 内合批，等到 Redis 确认才返回。
    ruvia::task<void> append(message::ParsedDeviceMessage& parsed, bool deduplicate);

  private:
    void attachPlan(message::ParsedDeviceMessage& parsed) const;
    struct Batch;
    struct Admission;

    bool canAdmit(std::size_t bytes);
    void wakeNext();
    void stage(Batch& batch, const message::ParsedDeviceMessage& sample, bool deduplicate, std::size_t bytes);
    ruvia::task<void> publish(std::shared_ptr<Batch> batch);

    ruvia::redis_executor redis_;
    const common::WorkerIdentity& identity_;
    ruvia::worker_ref worker_;
    ruvia::task_group& scope_;
    PollFailure pollFailure_;
    std::shared_ptr<Batch> collecting_;

    struct Window {
        std::shared_ptr<Batch> batch;
        std::uint64_t epoch;
        std::size_t count = 0;
    };

    std::map<std::string, Window, std::less<>> pendingPolls_;
    ruvia::intrusive_waiter_fifo<Admission> blocked_;
    std::size_t activeBatches_ = 0;
    std::size_t activeBytes_ = 0;
    std::map<std::string, std::string, std::less<>> plans_;
};

} // namespace service::collector
