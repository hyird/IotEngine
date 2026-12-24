#include "service/features/open_access/event_dispatcher.h"

#include <chrono>
#include <exception>
#include <list>
#include <memory>
#include <optional>
#include <string_view>

#include <ruvia/task_group.h>
#include <ruvia/worker_timer.h>

#include "service/common/live/live.message.h"
#include "service/common/live/live.port.h"
#include "service/common/messaging/envelope.h"
#include "service/common/types/uuid.h"
#include "service/common/worker/identity.h"
#include "service/features/open_access/access_audit.h"
#include "service/features/open_access/delivery_store.h"
#include "service/features/open_access/mqtt.transport.h"
#include "service/features/open_access/outbound.transport.h"
#include "service/features/open_access/webhook.transport.h"
#include "service/features/telemetry/latest/latest.processor.h"
#include "service/infra/logging/log.h"
#include "service/infra/worker/task_group.h"
#include "service/infra/worker/uuid_v7.h"

namespace service::access::delivery {
namespace {

ruvia::task<void> send(OutboundTransport& transport, Attempt& item, infra::WakeLatch& wake, ruvia::stop_token stop) {
    const auto& target = item.target;
    if (stop.stop_requested() || (target.expiresAtMs && target.expiresAtMs <= message::utcNowMilliseconds())) {
        // 重新读库结算已过期的授权或重试，不记录未进行的网络请求。
        item.completedAtMs = -1;
    } else {
        if (item.response.error.empty()) {
            if (target.mqtt) {
                MqttPublisher client(transport);
                item.response = co_await client.publish(target, *item.event, stop);
            } else {
                WebhookClient client(transport);
                item.response = co_await client.post(target, *item.event, stop);
            }
        }
        item.completedAtMs = stop.stop_requested() && !item.response.error.empty() ? -1 : message::utcNowMilliseconds();
    }
    wake.notify();
}

// 子任务只在所属 Worker 写自己的槽位。提交中的一批和未完成的请求共用同一容量。
void collectCompleted(ruvia::web_worker_context& context, std::list<Attempt>& active, std::list<Attempt>& completed) {
    for (auto it = active.begin(); it != active.end();) {
        auto current = it++;
        if (current->completedAtMs < 0) {
            active.erase(current);
        } else if (current->completedAtMs > 0) {
            current->logId = infra::nextUuidV7(context.worker_state<common::UuidV7State>());
            completed.splice(completed.end(), active, current);
        }
    }
}

} // namespace

ruvia::task<void> dispatch(ruvia::web_worker_context& context, infra::WakeLatch& wake, ruvia::stop_token stop, std::function<void(std::uint64_t)> published) {
    OutboundTransport transport(context.worker(), context.worker_state<AccessWorker>().allowPrivateOutbound);
    // 仅保留已通过投递授权的实时设备。订阅变化时释放，后续按实际事件重新加入。
    const auto subscription = context.worker_state<telemetry::latest::LiveView>().subscribe();
    const auto& scope = context.worker_state<std::optional<common::WorkerIdentity>>().value().channels;
    const auto watcher = context.worker_state<std::shared_ptr<common::LivePort>>()->watch(
        { message::live::channel(scope, message::live::topic::kDeliveryTarget) },
        [&subscription](std::string_view, std::string_view) {
            subscription->updateVisible({});
        },
        [&subscription](bool) {
            subscription->updateVisible({});
        }
    );
    std::list<Attempt> active;
    std::list<Attempt> completed;
    ruvia::task_group sends(context.worker());
    const ruvia::stop_group lifetime({ stop, sends.token() });
    std::exception_ptr failure;
    try {
        while (!lifetime.token().stop_requested()) {
            bool failed = false;
            try {
                collectCompleted(context, active, completed);
                auto batch = co_await advance(context, active, completed, subscription.get());
                if (batch.published) {
                    published(batch.published);
                }
                if (stop.stop_requested()) {
                    break;
                }
                if (batch.attempts.empty()) {
                    if (!batch.published && !batch.retired) {
                        (void)co_await wake.wait({ .timeout_ = batch.delay, .stop_token_ = lifetime.token() });
                    }
                    continue;
                }
                while (!batch.attempts.empty()) {
                    auto item = batch.attempts.begin();
                    sends.spawn(send(transport, *item, wake, lifetime.token()));
                    active.splice(active.end(), batch.attempts, item);
                }
                // 同批快速回执一起结算，不在刚发出请求时就空查下一批。慢目标只等到本轮截止时间。
                const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(5);
                while (!sends.empty() && !lifetime.token().stop_requested()) {
                    const auto remaining = deadline - std::chrono::steady_clock::now();
                    if (remaining <= std::chrono::steady_clock::duration::zero()) {
                        break;
                    }
                    (void)co_await wake.wait({ .timeout_ = std::chrono::ceil<std::chrono::milliseconds>(remaining), .stop_token_ = lifetime.token() });
                }
            } catch (const std::exception& error) {
                if (infra::workerCancelled(context, error)) {
                    break;
                }
                LOG_WARN << "open access delivery failed: " << error.what();
                failed = !stop.stop_requested();
            }
            // 写入失败保留原结果和日志 ID；不重发已经收到成功回执的网络请求。
            if (failed) {
                (void)co_await ruvia::sleep_for(context.worker(), std::chrono::milliseconds(250), lifetime.token());
            }
        }
    } catch (...) {
        failure = std::current_exception();
    }
    sends.request_stop();
    co_await sends.join();
    // LISTEN 断线仍可结算。Worker 停机时不再使用已取消的连接池，重启按原事件 ID 恢复。
    if (context.worker().accepting()) {
        try {
            collectCompleted(context, active, completed);
            if (!completed.empty()) {
                (void)co_await advance(context, active, completed, nullptr);
            }
        } catch (const std::exception& error) {
            if (!infra::workerCancelled(context, error)) {
                LOG_WARN << "open access delivery settlement interrupted: " << error.what();
            }
        }
    }
    if (failure) {
        std::rethrow_exception(failure);
    }
}

} // namespace service::access::delivery
