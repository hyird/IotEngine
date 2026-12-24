#include "service/features/edge/session/session.runtime.h"

#include <chrono>
#include <memory>
#include <optional>

#include <ruvia/redis_executor.h>
#include <ruvia/worker_timer.h>

#include "service/common/live/live.message.h"
#include "service/common/live/live.port.h"
#include "service/common/worker/identity.h"
#include "service/features/edge/control/control.processor.h"
#include "service/features/edge/session/session.processor.h"
#include "service/infra/logging/log.h"

namespace service::edge {
namespace {

using namespace std::chrono_literals;

template <typename Expire>
ruvia::task<void> monitorDeadlines(ruvia::web_worker_context& context, infra::WakeLatch& wake, ruvia::stop_token stop, std::string_view name, Expire expire) {
    while (!stop.stop_requested()) {
        std::optional<std::chrono::milliseconds> delay;
        bool failed = false;
        try {
            delay = co_await expire();
        } catch (const std::exception& error) {
            if (stop.stop_requested()) {
                break;
            }
            LOG_ERROR << "edge " << name << " deadline: " << error.what();
            failed = true;
        }
        if (failed) {
            if (co_await ruvia::sleep_for(context.worker(), 1s, stop) != ruvia::sleep_status::elapsed) {
                break;
            }
            continue;
        }
        if (delay && *delay <= 0ms) {
            continue;
        }
        const auto status = co_await wake.wait({ .timeout_ = delay, .stop_token_ = stop });
        if (status != ruvia::wait_status::value && status != ruvia::wait_status::timed_out) {
            break;
        }
    }
}

} // namespace

void SessionDispatchRuntime::start(const infra::WorkerLaunch& launch) {
    tasks_.start(launch, [this](ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop, std::size_t) {
        return run(context, ready, stop);
    });
    if (deadlines_) {
        try {
            deadlines_->start(launch, [this](ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop, std::size_t index) {
                return index == 0 ? expireSessions(context, ready, stop) : expireIo(context, ready, stop);
            });
        } catch (...) {
            tasks_.stop();
            throw;
        }
    }
}

ruvia::task<void> SessionDispatchRuntime::expireSessions(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop) {
    const auto& scope = context.worker_state<std::optional<common::WorkerIdentity>>().value().channels;
    const auto& hub = context.worker_state<std::shared_ptr<common::LivePort>>();
    const auto redis = ruvia::redis(context).with_options({ .stop_token_ = stop });
    infra::WakeLatch wake(context.worker());
    bool armed = false;
    // 空索引不定时轮询。首次接入会发布 edge；已有截止时，新租约一定更晚。
    const auto sessions = hub->watch(
        { message::live::channel(scope, message::live::topic::kEdge) },
        [&](std::string_view, std::string_view) {
            if (!armed) {
                wake.notify();
            }
        },
        [&](bool confirmed) {
            if (confirmed) {
                wake.notify();
            }
        }
    );
    while (!sessions->confirmed()) {
        if (co_await wake.wait({ .stop_token_ = stop }) != ruvia::wait_status::value) {
            co_return;
        }
    }
    ready.markReady();
    co_await monitorDeadlines(context, wake, stop, "session", [&]() -> ruvia::task<std::optional<std::chrono::milliseconds>> {
        armed = false;
        const auto delay = co_await session_state::expireDueSessions(redis, scope);
        armed = delay.has_value();
        co_return delay;
    });
}

ruvia::task<void> SessionDispatchRuntime::expireIo(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop) {
    infra::WakeLatch wake(context.worker());

    struct Detach final {
        infra::WakeLatch*& slot;

        ~Detach() { slot = nullptr; }
    } detach{ ioWake_ };

    ioWake_ = &wake;
    ready.markReady();
    co_await monitorDeadlines(context, wake, stop, "IO", [&] {
        return NodeCommandDispatcher::expirePendingIo(context);
    });
}

ruvia::task<void> SessionDispatchRuntime::run(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop) {
    const auto& scope = context.worker_state<std::optional<common::WorkerIdentity>>().value().channels;
    auto& dispatcher = context.worker_state<SessionDispatcher>();
    const auto wake = std::make_shared<infra::WakeLatch>(context.worker());
    dispatcher.activate(*context.worker_state<std::shared_ptr<SessionDirectory>>(), context.worker(), wake);

    struct SessionCleanup final {
        SessionDispatcher& dispatcher;

        ~SessionCleanup() { dispatcher.clear(); }
    } cleanup{ dispatcher };

    const auto& hub = context.worker_state<std::shared_ptr<common::LivePort>>();
    // 会话缓存节点当前配置，订阅中断期间可能漏掉通知，恢复后全部重读。
    const auto configuration = hub->watch(
        {
            message::live::channel(scope, message::live::topic::kDevice),
            message::live::channel(scope, message::live::topic::kLink),
            message::live::channel(scope, message::live::topic::kProtocol),
        },
        [&dispatcher](std::string_view, std::string_view ids) {
            dispatcher.notifyChanged(message::live::splitIds(ids));
        },
        [&dispatcher](bool confirmed) {
            if (confirmed) {
                dispatcher.notifyChanged({});
            }
        }
    );
    ready.markReady();
    while (!stop.stop_requested() && co_await wake->wait({ .stop_token_ = stop }) == ruvia::wait_status::value) {
        dispatcher.drain();
    }
}

} // namespace service::edge
