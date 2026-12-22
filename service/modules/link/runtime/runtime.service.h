#pragma once

#include <optional>
#include <span>
#include <string_view>
#include <vector>

#include <ruvia/task.h>

#include "service/middleware/request_context.h"
#include "service/modules/link/link.entity.h"
#include "service/modules/link/link.types.h"

namespace service::link {

class LinkRuntimeService final {
  public:
    // 与输入行按序对应，一次读取本批链路所有 Collector 的状态。
    static ruvia::task<std::vector<entities::LinkRuntimeRecord>> load(service::middleware::RequestContext& c, std::span<const entities::LinkDetails> rows);
    static RuntimeDto describe(const entities::LinkRuntimeRecord& runtime, std::optional<std::string_view> targetId = std::nullopt);
};

} // namespace service::link
