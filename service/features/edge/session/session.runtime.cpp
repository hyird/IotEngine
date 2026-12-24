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
ruvia::task<void> monitorDeadlines(ruvia::web_worker_context& context, infra::WorkSignal& signal, infra::StartupSignal& ready, ruvia::stop_token stop, std::string_view name, Expire expire) {
    infra::WorkSignal::Waiter changes(signal, context.worker());
    std::optional<std::chrono::steady_clock::time_point> deadline;
    ready.markReady();
    while (co_await changes.next(stop, deadline)) {
        try {
            const auto delay = co_await expire();
            deadline = delay ? std::optional(std::chrono::steady_clock::now() + *delay) : std::nullopt;
        } catch (const std::exception& error) {
            if (stop.stop_requested()) {
                break;
            }
            LOG_ERROR << "edge " << name << " deadline: " << error.what();
            deadline = std::chrono::steady_clock::now() + 1s;
        }
    }
}

} // namespace

void SessionDispatchRuntime::start(const infra::WorkerLaunch& launch) {
    tasks_.start(launch, [this](ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop, std::size_t task) {
        if (task == 0) {
            return run(context, ready, stop);
        }
        if (task == 1) {
            const auto& scope = context.worker_state<std::optional<common::WorkerIdentity>>().value().channels;
            return monitorDeadlines(context, sessions_, ready, stop, "session", [&scope, redis = ruvia::redis(context).with_options({ .stop_token_ = stop })] {
                return session_state::expireDueSessions(redis, scope);
            });
        }
        return monitorDeadlines(context, io_, ready, stop, "IO", [&context] {
            return NodeCommandDispatcher::expirePendingIo(context);
        });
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
