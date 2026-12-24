#pragma once

#include <string_view>

#include <ruvia/context.h>
#include <ruvia/task.h>

#include "service/common/access/access.message.h"
#include "service/common/worker/port.h"

namespace service::common {

struct AccessControlPort final {
    ruvia::task<void> (*refresh)(ruvia::context&, std::string_view eventId){};
    ruvia::task<void> (*audit)(ruvia::context&, const service::message::access::AuditRequest&){};

    [[nodiscard]] explicit operator bool() const noexcept {
        return refresh != nullptr && audit != nullptr;
    }
};

} // namespace service::common
