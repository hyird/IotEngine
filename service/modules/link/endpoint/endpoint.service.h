#pragma once

#include <string>
#include <string_view>

#include <ruvia/db_executor.h>
#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/middleware/request_context.h"
#include "service/modules/link/link.types.h"

namespace service::link {

// 调用方按 UUID 顺序锁定原、新节点后，才检查能力、创建、复用或停用边缘连接。
class LinkEndpointService final {
  public:
    struct Endpoint final {
        std::string id;
        bool changed;
    };

    static ruvia::task<service::common::Result<Endpoint>> configure(
        service::middleware::RequestContext& c,
        ruvia::db_transaction& tx,
        const SaveLinkBody& body,
        std::string_view deviceId = {}
    );
    static ruvia::task<bool> retireUnused(ruvia::db_transaction& tx, std::string_view id);
};

} // namespace service::link
