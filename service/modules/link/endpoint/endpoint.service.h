#pragma once

#include <string>
#include <string_view>

#include <ruvia/db_executor.h>
#include <ruvia/task.h>

#include "service/middleware/request_context.h"
#include "service/modules/link/link.types.h"

namespace service::link {

// 边缘连接随设备配置在调用方事务中创建、复用或停用。
class LinkEndpointService final {
  public:
    static ruvia::task<std::string> configure(
        service::middleware::RequestContext& c,
        ruvia::db_transaction& tx,
        const SaveLinkBody& body,
        std::string_view deviceId = {}
    );
    static ruvia::task<void> retireUnused(ruvia::db_transaction& tx, std::string_view id);
};

} // namespace service::link
