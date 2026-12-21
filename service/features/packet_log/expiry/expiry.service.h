#pragma once

#include <string_view>

#include <ruvia/task.h>
#include <ruvia/web_worker.h>

namespace service::packet_log {

// Called only by the Worker holding this outbox claim. Extending an active
// lease moves the deadline of this same event, invalidating the old claim.
ruvia::task<void> expireDebug(ruvia::web_worker_context& context, std::string_view eventId, std::string_view claimId, std::string_view kind, std::string_view id);

} // namespace service::packet_log
