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

#include "service/common/live_port.h"
#include "service/common/redis_scope.h"
#include "service/utils/log.h"
#include "service/utils/worker_task.h"

namespace service::live {

inline ruvia::task<void> forwardConsumerNotifications(
    ruvia::redis_executor redis,
    ruvia::worker_ref worker,
    std::vector<std::string> channels,
    std::size_t extraStart,
    bool* externalWake,
    utils::WorkerWake& wake,
    utils::WorkerCompletionSender<std::exception_ptr> ready,
    ruvia::stop_token stop
) {
    bool initialized = false;
    auto backoff = std::chrono::milliseconds(250);
    while (!stop.stop_requested()) {
        bool failed = false;
        try {
            auto subscription = redis.with_options({ .stop_token_ = stop }).subscription();
            std::vector<std::string_view> views(channels.begin(), channels.end());
            co_await subscription.subscribe(views);
            std::size_t confirmed = 0;
            while (confirmed < channels.size()) {
                const auto event = co_await subscription.read();
                if (!event) {
                    if (stop.stop_requested()) {
                        break;
                    }
                    throw std::runtime_error("consumer subscription closed before confirmation");
                }
                if (const auto* confirmation = event->confirmation(); confirmation && confirmation->kind() == ruvia::redis_pubsub_confirmation_kind::subscribed) {
                    ++confirmed;
                }
            }
            if (stop.stop_requested()) {
                break;
            }
            if (!initialized) {
                initialized = true;
                (void)ready.complete(nullptr);
            }
            if (externalWake) {
                *externalWake = true;
            }
            wake.notify(); // Reconnect always drains durable state once.
            backoff = std::chrono::milliseconds(250);
            while (!stop.stop_requested()) {
                const auto event = co_await subscription.read();
                if (!event) {
                    if (stop.stop_requested()) {
                        break;
                    }
                    throw std::runtime_error("consumer subscription disconnected");
                }
                if (const auto* message = event->message()) {
                    if (externalWake && extraStart < channels.size()) {
                        const auto channel = message->channel();
                        for (std::size_t index = extraStart; index < channels.size(); ++index) {
                            if (channels[index] == channel) {
                                *externalWake = true;
                                break;
                            }
                        }
                    }
                    wake.notify(); // Coalesces notifications, not data.
                }
            }
        } catch (...) {
            if (!initialized) {
                (void)ready.complete(std::current_exception());
                wake.close();
                co_return;
            }
            if (!stop.stop_requested()) {
                try {
                    throw;
                } catch (const std::exception& error) {
                    LOG_WARN << "consumer subscription failed: " << error.what();
                } catch (...) {
                    LOG_WARN << "consumer subscription failed: unknown exception";
                }
                failed = true;
            }
        }
        if (failed) {
            (void)co_await ruvia::sleep_for(worker, backoff, stop);
            backoff = std::min(backoff * 2, std::chrono::milliseconds(5000));
        }
    }
    if (!initialized) {
        (void)ready.complete(std::make_exception_ptr(std::runtime_error("consumer subscription startup cancelled")));
    }
    wake.close();
}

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
        utils::WorkerWake wake(worker);
        utils::WorkerWake confirmWake(worker);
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

    utils::WorkerWake wake(worker);
    auto [ready, initialized] = utils::makeWorkerCompletion<std::exception_ptr>(worker);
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

} // namespace service::live
