#pragma once

#include <string>
#include <string_view>

#include <ruvia/context.h>
#include <ruvia/task.h>

#include "service/common/gb28181/gb28181.message.h"
#include "service/common/http/http.h"
#include "service/common/worker/port.h"

namespace service::common {

struct Gb28181ControlPort final {
    ruvia::task<Result<service::message::gb28181::Health>> (*health)(ruvia::context&){};
    ruvia::task<Result<service::message::gb28181::DeviceList>> (*devices)(ruvia::context&){};
    Result<bool> (*mediaStarted)(ruvia::context&){};
    Result<std::string> (*sessionDevice)(ruvia::context&, const std::string&){};
    Result<std::string> (*streamDevice)(ruvia::context&, const std::string&){};
    ruvia::task<Result<service::message::gb28181::ControlResult>> (*executeControl)(ruvia::context&, service::message::gb28181::ControlRequest){};

    [[nodiscard]] explicit operator bool() const noexcept {
        return health && devices && mediaStarted && sessionDevice && streamDevice && executeControl;
    }
};

} // namespace service::common
