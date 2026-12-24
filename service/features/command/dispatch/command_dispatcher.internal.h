#pragma once

#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/redis_executor.h>
#include <ruvia/task.h>

#include "service/features/collector/command/inbox.h"
#include "service/features/command/command.entity.h"

namespace service::command::detail {

struct DispatchOutcome final {
    std::string id;
    std::string_view status{ "UNKNOWN" };
    std::string failure;
};

// 节点只借用到唤醒结束；命令 ID 随结算结果持有，重试不携带物理帧。
struct DispatchResult final {
    std::vector<DispatchOutcome> outcomes;
    std::vector<std::string_view> wakeNodes;
};

ruvia::task<DispatchResult> deliverClaimedCommands(const ruvia::redis_executor& redis, collector::Commands& commands, std::string_view instanceId, std::span<const persistence::ClaimedCommand> claimed);

} // namespace service::command::detail
