#pragma once

#include <string_view>
#include <vector>

#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/access/access.port.h"
#include "service/common/messaging/stream.h"

namespace service::access {

[[nodiscard]] common::AccessControlPort controlPort() noexcept;

namespace session {
ruvia::task<void> ensure(ruvia::web_worker_context& context);
// 消费访问会话变更：存在未处理且影响会话的事件（access_key、device）时重建会话投影，随后持久化消费回执。
ruvia::task<void> applyChanges(ruvia::web_worker_context& context, std::string_view receiptConsumer, const std::vector<message::StreamMessage>& messages);
} // namespace session

} // namespace service::access
