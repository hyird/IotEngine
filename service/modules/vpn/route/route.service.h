#pragma once

#include <optional>
#include <string>
#include <string_view>

#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/middleware/request_context.h"
#include "service/modules/vpn/vpn.types.h"

namespace service::vpn {

class VpnRouteService final {
  public:
    static ruvia::task<service::common::Result<ruvia::model_array<ruvia::json_value>>> list(service::middleware::RequestContext& c, std::optional<std::string_view> networkId, std::optional<std::string_view> edgeNodeId = std::nullopt);
    static ruvia::task<service::common::Result<void>> update(service::middleware::RequestContext& c, std::string_view id, const VpnRoutePatchBody& payload);
};

} // namespace service::vpn
