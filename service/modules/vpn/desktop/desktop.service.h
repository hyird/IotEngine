#pragma once

#include <string>
#include <string_view>

#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/middleware/request_context.h"
#include "service/modules/vpn/vpn.types.h"

namespace service::vpn {

class VpnDesktopService final {
  public:
    static ruvia::task<service::common::Result<VpnDesktopConfig>> enroll(service::middleware::RequestContext& c, const VpnDesktopPeerBody& payload);
    static ruvia::task<service::common::Result<VpnDesktopConfig>> updateSelection(service::middleware::RequestContext& c, std::string_view id, const VpnDesktopSelectionBody& payload);
    static ruvia::task<service::common::Result<void>> revoke(service::middleware::RequestContext& c, std::string_view id);
};

} // namespace service::vpn
