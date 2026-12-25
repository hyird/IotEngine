#pragma once

#include <string_view>

#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/middleware/request_context.h"
#include "service/modules/protocol/protocol.types.h"

namespace service::protocol {

class ProtocolPointService final {
  public:
    static ruvia::task<service::common::Result<void>> createDlt645Point(service::middleware::RequestContext& c, std::string_view id, const CreateDlt645PointBody& body);
};

} // namespace service::protocol
