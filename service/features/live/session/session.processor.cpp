#include "service/features/live/session/session.processor.h"

#include <chrono>
#include <optional>
#include <stdexcept>
#include <utility>

#include <ruvia/task_combinators.h>

namespace service::live::session {

struct Directory::Binding final : common::LiveSessionPort::Registration {
    Directory& directory;
    std::optional<Routes::iterator> slot;
    std::string userId;
    std::string endpoint;
    common::LiveSessionPort::AcceptScope accept;
    std::uint64_t applied{};

    Binding(Directory& registry, common::LiveSessionRef session, common::LiveSessionPort::AcceptScope callback)
        : directory(registry), userId(session.userId), endpoint(session.endpoint), accept(std::move(callback)) {}

    ~Binding() override {
        if (slot) {
            const std::lock_guard lock(directory.mutex_);
            directory.routes_.erase(*slot);
        }
    }
};

std::shared_ptr<common::LiveSessionPort::Registration> Directory::open(
    ruvia::worker_ref owner,
    common::LiveSessionRef session,
    common::LiveSessionPort::AcceptScope accept
) {
    auto binding = std::make_shared<Binding>(*this, session, std::move(accept));
    const std::lock_guard lock(mutex_);
    const auto [slot, inserted] = routes_.try_emplace(std::string(session.id), Route{ std::move(owner), binding });
    if (!inserted) {
        throw std::logic_error("duplicate live session id");
    }
    binding->slot = slot;
    return binding;
}

ruvia::task<bool> Directory::publishScope(ruvia::worker_ref caller, common::LiveSessionRef session, std::string scope, ruvia::stop_token stop) {
    // Pin the address and issue order before the cold call can be delayed. The
    // weak registration is the connection generation, even if an id is reused.
    Route route;
    {
        const std::lock_guard lock(mutex_);
        if (const auto found = routes_.find(session.id); found != routes_.end()) {
            ++found->second.version;
            route = found->second;
        }
    }
    return deliver(std::move(caller), std::move(route), std::string(session.userId), std::string(session.endpoint), std::move(scope), std::move(stop));
}

ruvia::task<bool> Directory::deliver(
    ruvia::worker_ref caller,
    Route route,
    std::string userId,
    std::string endpoint,
    std::string scope,
    ruvia::stop_token stop
) {
    if (route.binding.expired() || stop.stop_requested()) {
        co_return false;
    }
    auto apply = [target = std::move(route.binding), version = route.version, userId = std::move(userId), endpoint = std::move(endpoint), scope = std::move(scope)]() mutable {
        const auto binding = target.lock();
        if (!binding || binding->userId != userId || binding->endpoint != endpoint || version <= binding->applied) {
            return false;
        }
        binding->applied = version;
        return binding->accept(std::move(scope));
    };
    if (route.owner.is_current()) {
        co_return apply();
    }
    co_return co_await ruvia::call_on(std::move(caller), std::move(route.owner), std::move(apply), { .timeout_ = std::chrono::seconds(2), .stop_token_ = std::move(stop) });
}

common::LiveSessionPort port() noexcept {
    return {
        .open = [](ruvia::context& context, common::LiveSessionRef session, common::LiveSessionPort::AcceptScope accept) {
            return context.worker_state<std::shared_ptr<Directory>>()->open(context.worker(), session, std::move(accept));
        },
        .publishScope = [](ruvia::context& context, common::LiveSessionRef session, std::string scope) {
            return context.worker_state<std::shared_ptr<Directory>>()->publishScope(context.worker(), session, std::move(scope), context.stop_token());
        },
    };
}

} // namespace service::live::session
