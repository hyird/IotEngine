#pragma once

#include <string_view>

#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/middleware/request_context.h"
#include "service/modules/link/link.types.h"

namespace service::link {

// 手工配置的 Collector 链路；边缘链路由设备事务管理。
class LinkService final {
  public:
    static ruvia::task<service::common::Result<void>> create(service::middleware::RequestContext& c, const SaveLinkBody& body);
    static ruvia::task<service::common::Result<void>> update(service::middleware::RequestContext& c, std::string_view id, const SaveLinkBody& body);
    static ruvia::task<service::common::Result<void>> remove(service::middleware::RequestContext& c, std::string_view id);
};

} // namespace service::link
