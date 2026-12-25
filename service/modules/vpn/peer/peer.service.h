#pragma once

#include <optional>
#include <string>
#include <string_view>

#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/middleware/request_context.h"
#include "service/modules/vpn/vpn.types.h"

namespace service::vpn {

class VpnPeerService final {
  public:
    static ruvia::task<service::common::Result<ruvia::model_array<ruvia::json_value>>> list(service::middleware::RequestContext& c, std::optional<std::string_view> networkId, std::optional<std::string_view> edgeNodeId = std::nullopt);
    static ruvia::task<service::common::Result<std::string>> create(service::middleware::RequestContext& c, const VpnPeerBody& payload);
    static ruvia::task<service::common::Result<void>> revoke(service::middleware::RequestContext& c, std::string_view id);
    static ruvia::task<service::common::Result<void>> sync(service::middleware::RequestContext& c, std::string_view id);
};

} // namespace service::vpn
