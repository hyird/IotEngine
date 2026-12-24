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
    std::string_view id;
    std::string_view status{ "UNKNOWN" };
    std::string failure;
};

// 命令和节点标识借用已落盘的认领行，结算及唤醒结束前由派发方持有。
struct DispatchResult final {
    std::vector<DispatchOutcome> outcomes;
    std::vector<std::string_view> wakeNodes;
};

ruvia::task<DispatchResult> deliverClaimedCommands(const ruvia::redis_executor& redis, collector::Commands& commands, std::string_view instanceId, std::span<const persistence::ClaimedCommand> claimed);

} // namespace service::command::detail
