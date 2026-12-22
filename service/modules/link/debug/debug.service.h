#pragma once

#include <string_view>

#include <ruvia/context.h>
#include <ruvia/task.h>

#include "service/middleware/request_context.h"
#include "service/modules/link/link.types.h"

namespace service::link {

class LinkDebugService final {
  public:
    static ruvia::task<ruvia::model_boxed_array<service::debug::DebugAcquisitionDto>> packets(service::middleware::RequestContext& c, std::string_view id);
    static ruvia::task<void> setEnabled(service::middleware::RequestContext& c, std::string_view id, bool enabled);
    // 仅已授权的订阅续租；租约已清除时不重新建立。
    static ruvia::task<void> extendLease(ruvia::context& c, std::string_view id);
};

} // namespace service::link
