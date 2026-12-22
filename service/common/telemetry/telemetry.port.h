#pragma once

#include <string>
#include <string_view>

#include <ruvia/context.h>
#include <ruvia/task.h>

#include "service/common/worker/port.h"

namespace service::common {

struct TelemetryPort final {
    ruvia::task<void> (*initializeDevice)(ruvia::context&, std::string_view, std::string_view){};
    ruvia::task<void> (*projectDevice)(ruvia::context&, std::string_view){};
    ruvia::task<void> (*projectProtocol)(ruvia::context&, std::string_view){};
    ruvia::task<void> (*eraseDevice)(ruvia::context&, std::string_view){};

    [[nodiscard]] explicit operator bool() const noexcept {
        return initializeDevice && projectDevice && projectProtocol && eraseDevice;
    }
};

} // namespace service::common
