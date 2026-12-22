#pragma once

#include <ruvia/context.h>
#include <ruvia/task.h>

#include "service/common/port.h"

namespace service::common {

struct AlertControlPort final {
    ruvia::task<void> (*refresh)(ruvia::context&){};

    [[nodiscard]] explicit operator bool() const noexcept {
        return refresh != nullptr;
    }
};

} // namespace service::common
