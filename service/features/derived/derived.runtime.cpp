#include <chrono>
#include <exception>

#include <ruvia/worker_timer.h>

#include "service/common/messaging/envelope.h"
#include "service/features/derived/timer.processor.h"
#include "service/infra/logging/log.h"

namespace service::derived {

void DerivedRuntime::schedule(const std::string& deviceId, const Checkpoint& checkpoint) {
    const auto before = timers_.empty() ? std::nullopt : std::optional(timers_.begin()->first);
    const auto current = devices_.find(deviceId);
    const auto due = checkpoint.deadline();
    if (current != devices_.end()) {
        if (due && current->second->first == *due) {
            current->second->second = checkpoint.trigger();
            return;
        }
        timers_.erase(current->second);
        devices_.erase(current);
    }
    if (due) {
        devices_.emplace(deviceId, timers_.emplace(*due, checkpoint.trigger()));
    }
    if (wake_ && (timers_.empty() ? before.has_value() : before != timers_.begin()->first)) {
        wake_->notify();
    }
}

ruvia::task<void> DerivedRuntime::run(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop) {
    wake_.emplace(context.worker());
    co_await recover(context, stop);
    ready.markReady();
    while (!stop.stop_requested()) {
        const auto now = message::utcNowMilliseconds();
        if (timers_.empty() || timers_.begin()->first > now) {
            std::optional<std::chrono::milliseconds> timeout;
            if (!timers_.empty()) {
                timeout = std::chrono::milliseconds(timers_.begin()->first - now);
            }
            (void)co_await wake_->wait({ .timeout_ = timeout, .stop_token_ = stop });
            continue;
        }
        try {
            co_await publishDue(context, stop, now);
            continue;
        } catch (const std::exception& error) {
            if (stop.stop_requested()) {
                break;
            }
            LOG_WARN << "derived trigger publication failed: " << error.what();
        }
        // Keep the original deadline and receipt identity on uncertain publication.
        (void)co_await ruvia::sleep_for(context.worker(), std::chrono::milliseconds(250), stop);
    }
    wake_.reset();
}

} // namespace service::derived
