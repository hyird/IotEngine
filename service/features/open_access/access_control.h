#pragma once

#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/access/access.port.h"

namespace service::access {

[[nodiscard]] common::AccessControlPort controlPort() noexcept;

namespace session {
ruvia::task<void> refresh(ruvia::web_worker_context& context);
} // namespace session

} // namespace service::access
