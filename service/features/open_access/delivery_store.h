#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <list>
#include <memory>
#include <optional>
#include <string>

#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/telemetry/telemetry.port.h"
#include "service/features/open_access/access.types.h"

namespace service::access::delivery {

struct Attempt final {
    std::shared_ptr<const Delivery> event;
    Target target;
    std::int64_t previousAttempts{};
    bool lastTarget{};
    DeliveryResponse response;
    std::int64_t completedAtMs{};
    std::string logId;
    std::size_t slot{};

    std::size_t bytes() const noexcept {
        return event->body.size() + target.headers.size() + target.url.size() + target.secret.size() +
            (target.mqtt ? target.mqtt->username.size() + target.mqtt->password.size() : 0);
    }
};

// 进程共享一个投递窗口，每台设备一轮最多四个；重试单独保留四个名额。
inline constexpr int kInitialLimit = 128;
inline constexpr int kRetryLimit = 4;
inline constexpr std::size_t kDeliveryBytes = 4 * 1024 * 1024;

struct Batch final {
    std::list<Attempt> attempts;
    std::uint64_t published{};
    bool retired{};
    std::optional<std::chrono::milliseconds> delay;
};

// 选批时只需在途标识和剩余名额，不借用发送方的请求或互斥量。
struct Capacity final {
    int initial{ kInitialLimit };
    int retries{ kRetryLimit };
    std::size_t bytes{};
    std::string busyDevices{ "{" };
    std::string busyRetries{ "{" };
};

ruvia::task<Batch> advance(ruvia::web_worker_context& context, Capacity capacity, common::LiveSubscription& subscription);
ruvia::task<std::uint64_t> persist(ruvia::web_worker_context& context, const std::list<Attempt>& completed);
std::chrono::milliseconds retryDelay(std::int64_t attempts);

} // namespace service::access::delivery
