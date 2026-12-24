#pragma once

#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <string>

#include <ruvia/stop_token.h>
#include <ruvia/worker_ref.h>

#include "service/common/live/session.port.h"

namespace service::live::session {

// The directory indexes addresses, not connection state. Only the accepting
// Worker can promote the weak registration and replace a stream's scope.
class Directory final {
  public:
    [[nodiscard]] std::shared_ptr<common::LiveSessionPort::Registration> open(
        ruvia::worker_ref owner,
        common::LiveSessionRef session,
        common::LiveSessionPort::AcceptScope accept
    );

    [[nodiscard]] ruvia::task<bool> publishScope(
        ruvia::worker_ref caller,
        common::LiveSessionRef session,
        std::string scope,
        ruvia::stop_token stop
    );

  private:
    struct Binding;

    struct Route {
        ruvia::worker_ref owner;
        std::weak_ptr<Binding> binding;
        std::uint64_t version{};
    };

    using Routes = std::map<std::string, Route, std::less<>>;

    static ruvia::task<bool> deliver(
        ruvia::worker_ref caller,
        Route route,
        std::string userId,
        std::string endpoint,
        std::string scope,
        ruvia::stop_token stop
    );

    std::mutex mutex_;
    Routes routes_;
};

[[nodiscard]] service::common::LiveSessionPort port() noexcept;

} // namespace service::live::session
