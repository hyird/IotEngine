#pragma once

#include <chrono>
#include <cstddef>
#include <optional>
#include <span>
#include <string_view>

#include <ruvia/redis_executor.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/messaging/redis_scope.h"
#include "service/features/command/command.types.h"

namespace service::command {

class CommandDispatcher final {
  public:
    // 认领、投递、过期处理后返回下轮等待时长；没有在途命令时只等唤醒。
    static ruvia::task<std::optional<std::chrono::milliseconds>> dispatch(ruvia::web_worker_context& context);
    [[nodiscard]] static std::string_view expiredState(bool claimPersisted) noexcept;
    static ruvia::task<bool> enqueue(const ruvia::redis_executor& redis, const message::RedisChannelScope& scope, std::string_view queueKey, PendingQueueKind kind, std::span<const PendingDispatch> dispatches, std::size_t maxLength);
};

} // namespace service::command
