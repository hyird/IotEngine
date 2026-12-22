#pragma once

#include <optional>
#include <string>
#include <string_view>

#include <ruvia/context.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>

namespace service::common {

// Borrowed from the request for the duration of initialize or publishScope.
struct LiveSessionRef final {
    std::string_view id;
    std::string_view userId;
    std::string_view endpoint;
};

struct LiveSessionPort final {
    ruvia::task<void> (*initialize)(ruvia::context&, LiveSessionRef, ruvia::stop_token){};
    ruvia::task<std::optional<std::string>> (*loadScope)(ruvia::context&, std::string_view sessionId, ruvia::stop_token){};
    ruvia::task<bool> (*renew)(ruvia::context&, std::string_view sessionId, ruvia::stop_token){};
    ruvia::task<void> (*close)(ruvia::context&, std::string_view sessionId){};
    // A PUT may arrive on a different Worker. Only notify an existing session
    // whose owner and endpoint both match the authenticated request.
    ruvia::task<bool> (*publishScope)(ruvia::context&, LiveSessionRef, std::string scopeJson){};

    [[nodiscard]] explicit operator bool() const noexcept {
        return initialize && loadScope && renew && close && publishScope;
    }
};

} // namespace service::common
