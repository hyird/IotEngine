#pragma once

#include <string_view>

#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/middleware/request_context.h"
#include "service/modules/protocol/protocol.types.h"

namespace service::protocol {

class ProtocolConfigService final {
  public:
    static ruvia::task<service::common::Result<void>> create(service::middleware::RequestContext& c, const CreateProtocolBody& body);
    static ruvia::task<service::common::Result<void>> update(service::middleware::RequestContext& c, std::string_view id, const UpdateProtocolBody& body);
    static ruvia::task<service::common::Result<void>> remove(service::middleware::RequestContext& c, std::string_view id);
};

} // namespace service::protocol
