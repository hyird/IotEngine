#pragma once

#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/task.h>

#include "service/common/types/uuid.h"

namespace service::command {

// 与状态写入共用事务；外发事件使用命令当前行的快照。
ruvia::task<void> appendAcceptedEvents(ruvia::db_transaction& transaction, common::UuidV7State& uuidState, std::span<const std::string> ids);
ruvia::task<void> appendUpdatedEvents(ruvia::db_transaction& transaction, common::UuidV7State& uuidState, const std::vector<std::string_view>& ids);
ruvia::task<void> appendDiscardEvents(ruvia::db_transaction& transaction, common::UuidV7State& uuidState, std::span<const std::string_view> ids);

} // namespace service::command
