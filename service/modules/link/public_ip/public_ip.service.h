#pragma once

#include <chrono>
#include <string>

#include <ruvia/task.h>

#include "service/middleware/request_context.h"

namespace service::link {

struct PublicIpCache final {
    std::string ip;
    std::chrono::steady_clock::time_point cachedAt{};
};

class PublicIpService final {
  public:
    // 客户端、请求和缓存均由接入请求的 Service Worker 持有。
    static ruvia::task<std::string> lookup(service::middleware::RequestContext& c);
};

} // namespace service::link
