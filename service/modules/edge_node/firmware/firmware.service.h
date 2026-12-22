#pragma once

#include <string_view>

#include <ruvia/task.h>

#include "service/middleware/request_context.h"
#include "service/modules/edge_node/edge_node.types.h"

namespace service::edge_node {

class FirmwareService final {
  public:
    static ruvia::task<bool> reuseFirmware(service::middleware::RequestContext& c, std::string_view nodeId, const FirmwareReuseBody& body);

    static ruvia::task<void> uploadFirmware(service::middleware::RequestContext& c, std::string_view nodeId, const FirmwareUploadBody& configuration);

    static ruvia::task<void> scheduleFirmwareCleanup(service::middleware::RequestContext& c, std::string_view stage);
};

} // namespace service::edge_node
