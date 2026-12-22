#pragma once

#include <concepts>
#include <string_view>
#include <type_traits>

#include <ruvia/context.h>

#include "service/common/http/http.h"

namespace service::common {

template <typename Context>
[[nodiscard]] inline ruvia::context& connectionContext(Context& context) {
    if constexpr (std::is_same_v<std::remove_cvref_t<Context>, ruvia::context>) {
        return context;
    } else if constexpr (requires { { context.connection } -> std::convertible_to<ruvia::context&>; }) {
        return context.connection;
    } else {
        return context.connection();
    }
}

template <typename Port, typename Context>
[[nodiscard]] inline const Port& requirePort(Context& context, std::string_view unavailableMessage) {
    const auto& port = context.template worker_state<Port>();
    if (!port) {
        fail(kServiceUnavailableErrorCode, unavailableMessage, 503);
    }
    return port;
}

} // namespace service::common
