#pragma once

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/common/live/live.message.h"
#include "service/middleware/request_context.h"
#include "service/modules/link/link.types.h"

namespace service::link {

struct LinkFilter final {
    explicit LinkFilter(const LinkListQuery& query);
    std::int64_t page;
    std::int64_t pageSize;
    std::string keyword;
    std::string mode;
    std::string protocol;
    std::string status;
};

class LinkQueryService final {
  public:
    static ruvia::task<service::common::Result<LinkPageDataDto>> list(service::middleware::RequestContext& c, const LinkFilter& filter);
    static ruvia::task<service::common::Result<ruvia::model_boxed_array<LinkItemDto>>> listByIds(service::middleware::RequestContext& c, const service::message::live::ChangeSet::Ids& ids, const LinkFilter& filter);
    // 已删除设备也需要回查：最后一台设备解绑会改变边缘链路可见性。
    static ruvia::task<std::vector<std::string>> linksOfDevices(service::middleware::RequestContext& c, const service::message::live::ChangeSet::Ids& deviceIds);
    static ruvia::task<service::common::Result<LinkItemDto>> detail(service::middleware::RequestContext& c, std::string_view id);
    static LinkEnumsDto enums();
};

} // namespace service::link
