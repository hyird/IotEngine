#pragma once

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <exception>
#include <memory>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/redis_executor.h>
#include <ruvia/redis_subscription.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/task_group.h>
#include <ruvia/worker_timer.h>

#include "service/common/live/live.port.h"
#include "service/common/messaging/redis_scope.h"
#include "service/infra/logging/log.h"
#include "service/infra/worker/completion.h"
#include "service/infra/worker/wake.h"

namespace service::infra {

ruvia::task<void> forwardConsumerNotifications(
    ruvia::redis_executor redis,
    ruvia::worker_ref worker,
    std::vector<std::string> channels,
    std::size_t extraStart,
    bool* externalWake,
    WakeLatch& wake,
    WorkerCompletionSender<std::exception_ptr> ready,
    ruvia::stop_token stop
);

// Service and Collector Workers share the existing connection. Standalone
// loops without a Worker port own and join their notification reader.
template <typename Operation>
ruvia::task<void> withConsumerNotifications(
    ruvia::redis_executor redis,
    const service::message::RedisChannelScope& scope,
    ruvia::worker_ref worker,
    std::shared_ptr<common::LivePort> hub,
    std::span<const std::string> streams,
    std::string_view group,
    ruvia::stop_token stop,
    Operation operation,
    std::span<const std::string> extraChannels = {},
    bool* externalWake = nullptr
) {
    std::vector<std::string> channels;
    channels.reserve(streams.size() * 2 + extraChannels.size());
    for (const auto& stream : streams) {
        channels.push_back(service::message::consumer::inputChannel(scope, stream));
        channels.push_back(service::message::consumer::deadlineChannel(scope, stream, group));
    }
    const auto extraStart = channels.size();
    channels.insert(channels.end(), extraChannels.begin(), extraChannels.end());
    if (hub) {
        WakeLatch wake(worker);
        WakeLatch confirmWake(worker);
        const auto watcher = hub->watch(
            std::move(channels),
            [&wake, externalWake, extraChannels](std::string_view channel, std::string_view) {
                if (externalWake && std::ranges::find(extraChannels, channel) != extraChannels.end()) {
                    *externalWake = true;
                }
                wake.notify();
            },
            [&wake, &confirmWake, externalWake](bool ready) {
                confirmWake.notify();
                if (ready) {
                    if (externalWake) {
                        *externalWake = true;
                    }
                    wake.notify();
                }
            }
        );
        while (!watcher->confirmed()) {
            if (stop.stop_requested()) {
                throw std::runtime_error("consumer subscription startup interrupted");
            }
            const auto status = co_await confirmWake.wait({ .stop_token_ = stop });
            if (status != ruvia::wait_status::value) {
                throw std::runtime_error("consumer subscription startup interrupted");
            }
        }
        if (externalWake) {
            *externalWake = true;
        }
        wake.notify();
        co_await operation(wake);
        co_return;
    }

    WakeLatch wake(worker);
    auto [ready, initialized] = makeWorkerCompletion<std::exception_ptr>(worker);
    ruvia::task_group tasks(worker);
    const ruvia::stop_group combined({ stop, tasks.token() });
    tasks.spawn(forwardConsumerNotifications(std::move(redis), worker, std::move(channels), extraStart, externalWake, wake, std::move(ready), combined.token()));
    std::exception_ptr failure;
    try {
        auto result = co_await initialized.wait({ .stop_token_ = combined.token() });
        if (!result.has_value()) {
            throw std::runtime_error("consumer subscription startup interrupted");
        }
        if (auto error = std::move(result).take_value()) {
            std::rethrow_exception(error);
        }
        co_await operation(wake);
    } catch (...) {
        failure = std::current_exception();
    }
    tasks.request_stop();
    co_await tasks.join();
    if (failure) {
        std::rethrow_exception(failure);
    }
}

} // namespace service::infra
