#pragma once

#include <array>
#include <cstdint>
#include <functional>
#include <mutex>

#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/features/open_access/delivery_store.h"
#include "service/infra/worker/work_signal.h"

namespace service::access::delivery {

// 只有挑选下一批需要串行。各 Worker 的请求、回执和网络连接始终留在本地。
struct Window final {
    struct Slot final {
        std::shared_ptr<const Delivery> event;
        std::size_t bytes{};
        bool retry{};
    };

    infra::WorkSignal signal{ true };
    std::mutex mutex;
    std::array<Slot, kInitialLimit + kRetryLimit> slots{};

    [[nodiscard]] Capacity capacity();
    void reserve(std::list<Attempt>& attempts);
    void release(std::list<Attempt>& attempts);
};

using Settled = std::function<void(std::uint64_t published, bool retryFinished)>;
ruvia::task<void> dispatch(ruvia::web_worker_context& context, Window& window, ruvia::stop_token stop, Settled settled);

} // namespace service::access::delivery
