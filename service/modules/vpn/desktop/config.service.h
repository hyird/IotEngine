#pragma once

#include <string>
#include <string_view>

#include <ruvia/task.h>

#include "service/middleware/request_context.h"

namespace service::vpn {

class VpnDesktopConfigService final {
  public:
    struct Config final {
        std::string document;
        std::string networkId;
    };

    static ruvia::task<std::string> devices(service::middleware::RequestContext& c);
    static ruvia::task<Config> config(service::middleware::RequestContext& c, std::string_view id);
    static ruvia::task<void> requireReady(service::middleware::RequestContext& c, std::string_view id);
};

} // namespace service::vpn
