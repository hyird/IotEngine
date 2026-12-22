#pragma once

#include <set>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/messaging/envelope.h"

namespace service::messaging::idempotency {

std::vector<std::string>
eventIds(const std::vector<service::message::StreamMessage>& messages);
ruvia::task<std::set<std::string, std::less<>>>
pending(ruvia::web_worker_context& context, std::string_view consumer, const std::vector<std::string>& eventIds);
bool shouldProcess(const service::message::StreamMessage& message, const std::set<std::string, std::less<>>& pendingIds);
ruvia::task<void>
markProcessed(ruvia::web_worker_context& context, std::string_view consumer, const std::vector<std::string>& eventIds);

} // namespace service::messaging::idempotency
