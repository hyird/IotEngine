#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include <ruvia/task.h>

#include "service/middleware/request_context.h"

namespace service::vpn {

class VpnNetworkService final {
  public:
    static ruvia::task<std::string> list(service::middleware::RequestContext& c, std::int64_t page, std::int64_t pageSize, std::optional<std::string_view> keyword, std::optional<std::string_view> status);
};

} // namespace service::vpn
