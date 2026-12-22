#pragma once

#include <string>
#include <string_view>

#include <ruvia/context.h>
#include <ruvia/task.h>

#include "service/common/gb28181/gb28181.message.h"

namespace service::gb28181 {

class StatusQuery final {
  public:
    [[nodiscard]] static ruvia::task<service::message::gb28181::Health> health(ruvia::context& context);
    [[nodiscard]] static ruvia::task<service::message::gb28181::DeviceList> devices(ruvia::context& context);
    [[nodiscard]] static ruvia::task<service::message::gb28181::Action> resolveStream(ruvia::context& context, std::string_view streamId);

    [[nodiscard]] static ruvia::task<void> requireEnabled(ruvia::context& context);
    [[nodiscard]] static ruvia::task<std::string> recordingOwnerKey(ruvia::context& context, const std::string& streamId);
};

} // namespace service::gb28181
