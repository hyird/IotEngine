#pragma once

#include <string>
#include <string_view>

#include <ruvia/context.h>
#include <ruvia/task.h>

#include "service/common/gb28181/gb28181.message.h"
#include "service/common/http/http.h"

namespace service::gb28181 {

class Directory;

class StatusQuery final {
  public:
    [[nodiscard]] static ruvia::task<common::Result<service::message::gb28181::Health>> health(ruvia::context& context);
    [[nodiscard]] static ruvia::task<common::Result<service::message::gb28181::DeviceList>> devices(ruvia::context& context);
    [[nodiscard]] static common::Result<bool> mediaStarted(ruvia::context& context);
    [[nodiscard]] static common::Result<std::string> sessionDevice(ruvia::context& context, const std::string& sessionId);
    [[nodiscard]] static common::Result<std::string> streamDevice(ruvia::context& context, const std::string& streamId);
    [[nodiscard]] static common::Result<const Directory*> requireEnabled(ruvia::context& context);
};

} // namespace service::gb28181
