#pragma once

#include <string>
#include <string_view>

#include <ruvia/context.h>
#include <ruvia/task.h>

#include "service/common/gb28181/gb28181.message.h"

namespace service::gb28181 {

class Directory;

class StatusQuery final {
  public:
    [[nodiscard]] static ruvia::task<service::message::gb28181::Health> health(ruvia::context& context);
    [[nodiscard]] static ruvia::task<service::message::gb28181::DeviceList> devices(ruvia::context& context);
    [[nodiscard]] static bool mediaStarted(ruvia::context& context);
    [[nodiscard]] static std::string sessionDevice(ruvia::context& context, const std::string& sessionId);
    [[nodiscard]] static std::string streamDevice(ruvia::context& context, const std::string& streamId);
    static const Directory& requireEnabled(ruvia::context& context);
};

} // namespace service::gb28181
