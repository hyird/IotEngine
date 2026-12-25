#pragma once

#include <cstddef>
#include <filesystem>
#include <string_view>

#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/worker_ref.h>

#include "service/common/http/http.h"
#include "service/middleware/request_context.h"
#include "service/modules/edge_node/edge_node.types.h"

namespace service::edge_node {

class FirmwareService final {
  public:
    static ruvia::task<std::size_t> recoverUploads(ruvia::worker_ref worker, std::filesystem::path directory, ruvia::stop_token stop);

    static ruvia::task<service::common::Result<bool>> reuseFirmware(service::middleware::RequestContext& c, std::string_view nodeId, const FirmwareReuseBody& body);

    static ruvia::task<service::common::Result<void>> uploadFirmware(service::middleware::RequestContext& c, std::string_view nodeId, const FirmwareUploadBody& configuration);

    static void scheduleFirmwareCleanup(service::middleware::RequestContext& c, std::string_view stage);
};

} // namespace service::edge_node
