#pragma once

#include <string>
#include <string_view>

#include <ruvia/context.h>
#include <ruvia/task.h>

#include "service/common/gb28181/gb28181.message.h"
#include "service/common/worker/port.h"

namespace service::common {

struct Gb28181ControlPort final {
    ruvia::task<service::message::gb28181::Health> (*health)(ruvia::context&){};
    ruvia::task<service::message::gb28181::DeviceList> (*devices)(ruvia::context&){};
    ruvia::task<service::message::gb28181::Action> (*streamResolve)(ruvia::context&, std::string_view){};
    ruvia::task<std::string> (*executeControl)(ruvia::context&, std::string_view, const service::message::gb28181::ControlRequest&){};

    [[nodiscard]] explicit operator bool() const noexcept {
        return health && devices && streamResolve && executeControl;
    }
};

} // namespace service::common
