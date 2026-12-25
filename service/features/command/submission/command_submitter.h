#pragma once

#include <exception>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_installer.h>
#include <ruvia/redis_executor.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>

#include "service/common/collector/collector.port.h"
#include "service/common/command/command.port.h"
#include "service/common/edge/operations.port.h"
#include "service/common/http/http.h"
#include "service/common/live/change.port.h"
#include "service/common/types/uuid.h"
#include "service/common/worker/identity.h"
#include "service/features/collector/command/inbox.h"
#include "service/features/command/command.types.h"
#include "service/features/configuration/configuration.types.h"
#include "service/features/edge/edge.config.h"

namespace service::command {

// 管理接口和数据同步分别从请求和 Worker 借用资源。预取目标在事务外完成，
// 设备顺序锁、配置共享锁、幂等校验、协议编译和命令写入在同一事务内完成。
class CommandSubmitter final {
  public:
    template <typename Context>
    CommandSubmitter(Context& context, ruvia::stop_token stop)
        : database_(ruvia::db(context)),
          redis_(ruvia::redis(context)),
          collector_(context.template worker_state<common::CollectorPort>()),
          edge_(context.template worker_state<common::EdgeNodePort>()),
          commands_(*context.template worker_state<std::shared_ptr<collector::Commands>>()),
          changes_(context.template worker_state<common::ChangePort>()),
          identity_(context.template worker_state<std::optional<common::WorkerIdentity>>()),
          uuidState_(context.template worker_state<common::UuidV7State>()),
          platformId_(context.template worker_state<edge::config::PlatformIdentity>().id),
          stop_(stop) {}

    struct PrefetchedTarget final {
        std::optional<common::CollectorRoute> collectorRoute;
        std::string edgeNodeId;
        bool edgeOnline{ false };
        std::exception_ptr routeError;
    };

    struct Accepted final {
        std::vector<std::string> ids;
        std::string idempotencyLock;
    };

    // 输入是本次提交中按 UUID 排序、去重的设备，结果与输入一一对应。
    ruvia::task<std::vector<PrefetchedTarget>> prefetchTargets(std::span<const std::string_view> deviceIds) const;
    // 同步的转换与编译必须使用同一份事务内模型；HTTP 重放则在查到旧 ID 时跳过加载。
    ruvia::task<common::Result<configuration::DeviceModel>> lockTarget(ruvia::db_transaction& transaction, std::string_view deviceId) const;
    ruvia::task<common::Result<Accepted>> submitInTransaction(ruvia::db_transaction& transaction, const CommandSubmission& submission, const PrefetchedTarget& prefetched, const configuration::DeviceModel* locked = nullptr) const;
    void announce(std::string_view ids, std::string_view deviceId) const;
    void uncertain(std::string ids, std::string idempotencyLock) const;
    ruvia::task<common::Result<Accepted>> submit(const CommandSubmission& submission);

  private:
    ruvia::db_executor database_;
    ruvia::redis_executor redis_;
    const common::CollectorPort& collector_;
    const common::EdgeNodePort& edge_;
    collector::Commands& commands_;
    const common::ChangePort& changes_;
    const std::optional<common::WorkerIdentity>& identity_;
    common::UuidV7State& uuidState_;
    std::string_view platformId_;
    ruvia::stop_token stop_;
};

[[nodiscard]] common::CommandDispatchPort dispatchPort();

} // namespace service::command
