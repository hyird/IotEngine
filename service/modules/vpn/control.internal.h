#pragma once

#include <ruvia/task.h>

#include "service/middleware/request_context.h"

namespace service::vpn {

ruvia::task<void> reconcileHub(service::middleware::RequestContext& c);

} // namespace service::vpn
