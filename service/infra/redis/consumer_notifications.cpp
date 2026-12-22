#include "service/infra/redis/consumer_notifications.h"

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

} // namespace service::infra
