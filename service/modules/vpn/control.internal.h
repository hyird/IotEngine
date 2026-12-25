#pragma once

#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/middleware/request_context.h"

namespace service::vpn {

ruvia::task<service::common::Result<void>> reconcileHub(service::middleware::RequestContext& c);

} // namespace service::vpn
