#pragma once

#include <functional>
#include <memory>
#include <string>
#include <string_view>

#include <ruvia/context.h>
#include <ruvia/task.h>

namespace service::common {

// Borrowed only while registering a stream or addressing a scope update.
struct LiveSessionRef final {
    std::string_view id;
    std::string_view userId;
    std::string_view endpoint;
};

struct LiveSessionPort final {
    // Owned by the stream. Destruction withdraws the route before its callback
    // or any connection-bound state can be released.
    struct Registration {
        virtual ~Registration() = default;
    };

    using AcceptScope = std::function<bool(std::string)>;
    std::shared_ptr<Registration> (*open)(ruvia::context&, LiveSessionRef, AcceptScope){};
    // Success means this exact connection accepted the replacement scope.
    ruvia::task<bool> (*publishScope)(ruvia::context&, LiveSessionRef, std::string scopeJson){};

    [[nodiscard]] explicit operator bool() const noexcept {
        return open && publishScope;
    }
};

} // namespace service::common
