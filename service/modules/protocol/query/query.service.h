#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include <ruvia/task.h>

#include "service/middleware/request_context.h"

namespace service::protocol {

class ProtocolQueryService final {
  public:
    static ruvia::task<std::string> list(
        service::middleware::RequestContext& c,
        std::int64_t page,
        std::int64_t pageSize,
        std::optional<std::string_view> protocol
    );
    static ruvia::task<std::string> detail(service::middleware::RequestContext& c, std::string_view id);
    static ruvia::task<std::string> options(service::middleware::RequestContext& c, std::string_view protocol, std::int64_t page, std::int64_t pageSize);
};

} // namespace service::protocol
