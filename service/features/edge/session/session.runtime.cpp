#include "service/features/edge/session/session.runtime.h"

#include "service/common/live/live.message.h"
#include "service/common/live/live.port.h"
#include "service/features/edge/control/control.processor.h"
#include "service/features/edge/session/session.processor.h"
#include "service/features/edge/stream.protocol.h"
#include "service/infra/logging/log.h"
#include "service/infra/redis/consumer_notifications.h"
#include "service/infra/redis/streams.h"
#include "service/infra/worker/task_group.h"
#include "service/infra/worker/wake.h"

namespace service::edge {

void SessionDispatchRuntime::start(const infra::WorkerLaunch& launch) {
    tasks_.start(launch, [this](ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop, std::size_t index) {
        return index == 0 ? run(context, ready, stop) : expireSessions(context, ready, stop);
    });
}

ruvia::task<void> SessionDispatchRuntime::expireSessions(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop) {
    ready.markReady();
    const auto redis = ruvia::redis(context).with_options({ .stop_token_ = stop });
    while (!stop.stop_requested()) {
        std::chrono::milliseconds wait;
        try {
            wait = co_await session_state::expireDueSessions(redis, context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels);
        } catch (const std::exception& error) {
            if (stop.stop_requested()) {
                break;
            }
            LOG_ERROR << "edge session deadline: " << error.what();
            wait = std::chrono::seconds(1);
        }
        if (wait.count() > 0) {
            (void)co_await ruvia::sleep_for(context.worker(), wait, stop);
        }
    }
}

ruvia::task<void> SessionDispatchRuntime::run(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop) {
    const auto& identity = context.worker_state<std::optional<common::WorkerIdentity>>().value();
    auto& dispatcher = context.worker_state<SessionDispatcher>();
    const auto redis = ruvia::redis(context).with_options({ .stop_token_ = stop });
    const std::vector<std::string> streams{ service::edge::dispatch::stream(identity.index, identity.instanceId) };
    const std::vector<std::string> extraChannels{
        message::wake::channel(identity.channels, message::wake::kEdgeIoDeadline)
    };
    const auto consumer = "service-edge-dispatcher-" + std::to_string(identity.index);
    co_await infra::redis::ensureGroup(redis, streams.front(), service::edge::dispatch::kGroup);
    dispatcher.activate();

    struct SessionCleanup final {
        SessionDispatcher& dispatcher;

        ~SessionCleanup() { dispatcher.clear(); }
    } cleanup{ dispatcher };

    bool checkExpiry = true;
    const auto& hub = context.worker_state<std::shared_ptr<service::common::LivePort>>();
    // 会话缓存节点当前配置，订阅中断期间可能漏掉通知，恢复后全部重读。
    // 外部 IO 与透传主题随状态上报频繁触发，不监听：其配置变化总会产生新版本，会话在下发时重读。
    const auto configuration = hub->watch(
        {
            message::live::channel(identity.channels, message::live::topic::kDevice),
            message::live::channel(identity.channels, message::live::topic::kLink),
            message::live::channel(identity.channels, message::live::topic::kProtocol),
        },
        [&dispatcher](std::string_view, std::string_view ids) {
            dispatcher.notifyChanged(message::live::splitIds(ids));
        },
        [&dispatcher](bool ready) {
            if (ready) {
                dispatcher.notifyChanged({});
            }
        }
    );
    co_await service::infra::withConsumerNotifications(
        redis,
        identity.channels,
        context.worker(),
        hub,
        streams,
        service::edge::dispatch::kGroup,
        stop,
        [&](service::infra::WakeLatch& notifications) -> ruvia::task<void> {
            ready.markReady();
            bool recovering = true;
            std::optional<std::chrono::steady_clock::time_point> expiresAt;
            while (!stop.stop_requested()) {
                bool failed = false;
                try {
                    if (checkExpiry || (expiresAt && std::chrono::steady_clock::now() >= *expiresAt)) {
                        checkExpiry = false;
                        const auto delay = co_await NodeCommandDispatcher::expirePendingIo(context);
                        expiresAt = delay ? std::optional(ruvia::deadline_after(std::max(std::chrono::milliseconds(1), *delay))) : std::nullopt;
                    }
                    auto batches = co_await infra::redis::consumeGroup(
                        redis,
                        identity.channels,
                        streams,
                        service::edge::dispatch::kGroup,
                        consumer,
                        recovering,
                        notifications,
                        stop,
                        expiresAt,
                        256,
                        std::chrono::minutes(1),
                        false,
                        std::nullopt,
                        &checkExpiry
                    );
                    for (const auto& batch : batches) {
                        for (const auto& item : batch.messages) {
                            const auto event = service::edge::dispatch::eventFrom(item);
                            if (event.kind == service::edge::dispatch::kNodeKind &&
                                !event.nodeId.empty() && !dispatcher.deliver(event.nodeId)) {
                                throw std::runtime_error("edge session wake failed");
                            }
                            co_await infra::redis::acknowledgeAndDelete(redis, identity.channels, batch.stream, service::edge::dispatch::kGroup, item.id);
                        }
                    }
                } catch (const std::exception& error) {
                    if (stop.stop_requested()) {
                        break;
                    }
                    LOG_ERROR << "edge dispatch failed: " << error.what();
                    recovering = true;
                    checkExpiry = true;
                    failed = true;
                }
                if (failed) {
                    (void)co_await ruvia::sleep_for(context.worker(), std::chrono::milliseconds(250), stop);
                }
            }
        },
        extraChannels,
        &checkExpiry
    );
}

} // namespace service::edge
