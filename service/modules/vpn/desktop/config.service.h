#pragma once

#include <string>
#include <string_view>

#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/middleware/request_context.h"
#include "service/modules/vpn/vpn.types.h"

namespace service::vpn {

class VpnDesktopConfigService final {
  public:
    struct Config final {
        VpnDesktopConfig document;
        std::string networkId;
    };

    static ruvia::task<service::common::Result<ruvia::model_boxed_array<VpnDesktopDevice>>> devices(service::middleware::RequestContext& c);
    static ruvia::task<service::common::Result<Config>> config(service::middleware::RequestContext& c, std::string_view id);
    static ruvia::task<service::common::Result<void>> requireReady(service::middleware::RequestContext& c, std::string_view id);
};

} // namespace service::vpn
