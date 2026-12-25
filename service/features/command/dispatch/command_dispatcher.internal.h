#pragma once

#include <functional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/model_scalars.h>
#include <ruvia/redis_executor.h>
#include <ruvia/task.h>

#include "service/features/collector/command/inbox.h"
#include "service/features/command/command.entity.h"

namespace service::command::detail {

struct DispatchOutcome final {
    std::string id;
    ruvia::uuid device;
    std::string_view status{ "UNKNOWN" };
    std::string failure;
};

// 每次成功写入即通知节点，重试只保留结算事实，不携带物理帧。
ruvia::task<std::vector<DispatchOutcome>> deliverClaimedCommands(const ruvia::redis_executor& redis, collector::Commands& commands, std::string_view instanceId, std::span<const persistence::ClaimedCommand> claimed, std::function<void(std::string_view)> notifyNode);

} // namespace service::command::detail
