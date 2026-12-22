#pragma once

#include <string>
#include <string_view>

#include <ruvia/task.h>

#include "service/middleware/request_context.h"

namespace service::vpn {

ruvia::task<void> reconcileHub(service::middleware::RequestContext& c);
ruvia::task<void> queueEdgeConfig(service::middleware::RequestContext& c, std::string_view peerId);

} // namespace service::vpn
