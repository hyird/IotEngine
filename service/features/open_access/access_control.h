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
// 访问密钥或设备变更时从库重建会话投影，重复消费结果不变。
ruvia::task<void> applyChanges(ruvia::web_worker_context& context, const std::vector<message::StreamMessage>& messages);
} // namespace session

} // namespace service::access
