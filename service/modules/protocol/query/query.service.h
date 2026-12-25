#pragma once

#include <cstdint>
#include <optional>
#include <string_view>

#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/middleware/request_context.h"
#include "service/modules/protocol/protocol.types.h"

namespace service::protocol {

class ProtocolQueryService final {
  public:
    static ruvia::task<service::common::Result<ProtocolPageDto>> list(
        service::middleware::RequestContext& c,
        std::int64_t page,
        std::int64_t pageSize,
        std::optional<std::string_view> protocol
    );
    static ruvia::task<service::common::Result<ProtocolItemDto>> detail(service::middleware::RequestContext& c, std::string_view id);
    static ruvia::task<service::common::Result<ProtocolOptionsDto>> options(service::middleware::RequestContext& c, std::string_view protocol, std::int64_t page, std::int64_t pageSize);
};

} // namespace service::protocol
