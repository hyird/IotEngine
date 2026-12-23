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
#include "service/common/types/uuid.h"
#include "service/common/worker/identity.h"
#include "service/features/collector/collector.types.h"

namespace service::derived {
struct DeviceCalculation;
}

namespace service::collector {

// 派生值计算：按设备缓存已解析的派生配置（快照更新时只重建原文变化的设备），
// 对采集样本追加派生值，并在到期时为设备生成派生样本。实例归所属 Collector Worker；
// 到期时刻的调度与取消由会话调度器驱动。
class CollectorDerivedProcessor final {
  public:
    struct Outcome {
        std::optional<std::int64_t> nextDeadline;
        // 生成本结果的配置版本；0 表示设备没有生效的派生配置，不再调度到期。
        std::uint64_t revision = 0;
    };

    using PollFailure = std::function<void(const message::ParsedDeviceMessage&, std::uint64_t, std::string_view)>;

    CollectorDerivedProcessor(ruvia::redis_executor redis, service::common::UuidV7State& uuidState, const common::WorkerIdentity& identity, ruvia::worker_ref worker, ruvia::task_group& scope, PollFailure pollFailure);

    CollectorDerivedProcessor(const CollectorDerivedProcessor&) = delete;
    CollectorDerivedProcessor& operator=(const CollectorDerivedProcessor&) = delete;

    void reload(const RuntimeSnapshot& snapshot);

    // 只接管无确认依赖的完整轮询。未取得窗口时不移动样本，由原连接等待 append。
    [[nodiscard]] bool trySubmitPoll(ProtocolAction& action, std::uint64_t sessionEpoch);
    ruvia::task<void> flushPolls(std::optional<std::string_view> connectionId = std::nullopt);

    // 有派生配置时与计算状态一起发布，否则在本 Worker 内合批；两者均等到 Redis 确认才返回。
    ruvia::task<Outcome> append(message::ParsedDeviceMessage& parsed, bool deduplicate);

    // 输入或窗口到期时为设备生成派生样本；revision 与当前配置不一致（配置已更新）时不再生效。
    ruvia::task<Outcome> expire(const DeviceDefinition& device, std::string_view connectionId, std::optional<std::uint64_t> revision);

  private:
    struct Entry {
        std::shared_ptr<const service::derived::DeviceCalculation> calculation;
        std::uint64_t revision = 0;
    };

    struct Batch;
    struct Admission;

    bool canAdmit(std::size_t bytes);
    void wakeNext();
    void stage(Batch& batch, const message::ParsedDeviceMessage& sample, bool deduplicate, std::size_t bytes);
    ruvia::task<void> publish(std::shared_ptr<Batch> batch);

    ruvia::redis_executor redis_;
    service::common::UuidV7State& uuidState_;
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
    std::map<std::string, Entry, std::less<>> calculations_;
    std::uint64_t revision_ = 0;
};

} // namespace service::collector
