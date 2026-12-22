#pragma once

#include <string>
#include <string_view>

#include <ruvia/task.h>

#include "service/middleware/request_context.h"
#include "service/modules/vpn/vpn.types.h"

namespace service::vpn {

class VpnDesktopService final {
  public:
    static ruvia::task<std::string> enroll(service::middleware::RequestContext& c, const VpnDesktopPeerBody& payload);
    static ruvia::task<std::string> updateSelection(service::middleware::RequestContext& c, std::string_view id, const VpnDesktopSelectionBody& payload);
    static ruvia::task<void> revoke(service::middleware::RequestContext& c, std::string_view id);
};

} // namespace service::vpn
