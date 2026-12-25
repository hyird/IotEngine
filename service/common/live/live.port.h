#pragma once

#include <cstddef>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace service::common {

// Bind and release handles on the accepting Worker. Callbacks are synchronous;
// channel and payload views are valid only for the duration of the callback.
struct LivePort {
    struct Watcher {
        virtual ~Watcher() = default;
        [[nodiscard]] virtual bool confirmed() const noexcept = 0;
    };

    struct Subscription {
        virtual ~Subscription() = default;
        [[nodiscard]] virtual bool revoked() const noexcept = 0;
        [[nodiscard]] virtual bool consumeOverflow() noexcept = 0;
        [[nodiscard]] virtual std::vector<std::pair<std::string, std::string>> drain() = 0;
    };

    virtual ~LivePort() = default;
    [[nodiscard]] virtual bool ready() const noexcept = 0;

    // Check confirmed() on registration. Subsequent transitions include loss
    // and re-confirmation of all watched channels after a reconnect.
    [[nodiscard]] virtual std::shared_ptr<Watcher> watch(
        std::vector<std::string> channels,
        std::function<void(std::string_view, std::string_view)> onMessage,
        std::function<void(bool)> onStateChanged = {}
    ) = 0;

    // Test the current connection scope before charging queue capacity.
    // The index refers to the supplied channel order; payload is borrowed.
    using Interest = std::function<bool(std::size_t, std::string_view)>;
    [[nodiscard]] virtual std::shared_ptr<Subscription> subscribe(
        std::vector<std::string> channels,
        std::string userId,
        std::string sessionId,
        std::function<void()> wake,
        Interest interested = {}
    ) = 0;
};

} // namespace service::common
