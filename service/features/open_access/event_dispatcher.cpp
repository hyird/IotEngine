#include "service/features/open_access/event_dispatcher.h"

#include <algorithm>
#include <chrono>
#include <exception>
#include <list>
#include <memory>
#include <optional>
#include <string_view>
#include <utility>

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

Capacity Window::capacity() {
    Capacity available;
    // 只拼接来自数据库的规范 UUID。查库期间只能归还名额，结算后会再次唤醒。
    const std::lock_guard lock(mutex);
    for (const auto& slot : slots) {
        if (!slot.event) {
            continue;
        }
        available.bytes += slot.bytes;
        --(slot.retry ? available.retries : available.initial);
        auto& busy = slot.retry ? available.busyRetries : available.busyDevices;
        if (busy.size() > 1) {
            busy.push_back(',');
        }
        busy.append(slot.retry ? slot.event->id : slot.event->deviceId);
    }
    return available;
}

void Window::reserve(std::list<Attempt>& attempts) {
    // 读取到占位期间只有当前 Worker 可增加在途数，其他 Worker 可以随时结算。
    const std::lock_guard lock(mutex);
    std::size_t index = 0;
    for (auto& item : attempts) {
        while (slots[index].event) {
            ++index;
        }
        item.slot = index;
        slots[index++] = { item.event, item.bytes(), item.previousAttempts != 0 };
    }
}

void Window::release(std::list<Attempt>& attempts) {
    {
        const std::lock_guard lock(mutex);
        for (const auto& item : attempts) {
            slots[item.slot] = {};
        }
    }
    attempts.clear();
}

namespace {

using Clock = std::chrono::steady_clock;
constexpr auto kRetryWrite = std::chrono::milliseconds(250);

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

// 只在发送所在的 Worker 合并回执。挑选下一批不等网络，也不等其他 Worker 写回。
struct LocalSends final {
    explicit LocalSends(const ruvia::worker_ref& worker) : wake(worker), tasks(worker) {}

    infra::WakeLatch wake;
    ruvia::task_group tasks;
    std::list<Attempt> active;
    std::list<Attempt> completed;
    std::optional<Clock::time_point> flushAt;

    void start(Window& window, OutboundTransport& transport, std::list<Attempt>& attempts, const ruvia::stop_token& stop) {
        window.reserve(attempts);
        try {
            while (!attempts.empty()) {
                auto item = attempts.begin();
                tasks.spawn(send(transport, *item, wake, stop));
                active.splice(active.end(), attempts, item);
            }
        } catch (...) {
            window.release(attempts);
            throw;
        }
        if (!flushAt) {
            flushAt = Clock::now() + std::chrono::milliseconds(5);
            wake.notify();
        }
    }

    void collect(ruvia::web_worker_context& context) {
        for (auto it = active.begin(); it != active.end();) {
            auto current = it++;
            if (!current->completedAtMs) {
                continue;
            }
            if (current->completedAtMs > 0) {
                current->logId = infra::nextUuidV7(context.worker_state<common::UuidV7State>());
            }
            completed.splice(completed.end(), active, current);
        }
    }

    ruvia::task<void> settle(ruvia::web_worker_context& context, Window& window, const Settled& settled, ruvia::stop_token stop) {
        while (!stop.stop_requested()) {
            if (completed.empty()) {
                (void)co_await wake.wait({ .stop_token_ = stop });
                // 除本协程外都是在途发送。首批的截止时间不因后续发送而延后。
                while (flushAt && tasks.size() > 1 && !stop.stop_requested() && Clock::now() < *flushAt) {
                    (void)co_await wake.wait({ .timeout_ = ruvia::operation_timeout(*flushAt), .stop_token_ = stop });
                }
            }
            if (stop.stop_requested()) {
                break;
            }
            const bool refill = std::exchange(flushAt, std::nullopt).has_value();
            try {
                collect(context);
                if (completed.empty()) {
                    // 慢目标只占自己的设备和名额；到本批截止时补查其他设备一次。
                    if (refill) {
                        window.signal.request();
                    }
                    continue;
                }
                const auto count = co_await persist(context, completed);
                const bool retryFinished = std::ranges::any_of(completed, [](const Attempt& item) {
                    return item.previousAttempts && item.completedAtMs > 0 && item.response.error.empty();
                });
                window.release(completed);
                if (!stop.stop_requested()) {
                    window.signal.request();
                }
                if (count || retryFinished) {
                    settled(count, retryFinished);
                }
                continue;
            } catch (const std::exception& error) {
                if (infra::workerCancelled(context, error)) {
                    break;
                }
                LOG_WARN << "open access delivery settlement failed: " << error.what();
            }
            // 提交失败仍占有名额，按原日志 ID 重试，不能重发成功的网络请求。
            (void)co_await ruvia::sleep_for(context.worker(), kRetryWrite, stop);
        }
    }
};

} // namespace

ruvia::task<void> dispatch(ruvia::web_worker_context& context, Window& window, ruvia::stop_token stop, Settled settled) {
    infra::WorkSignal::Waiter waiter(window.signal, context.worker());
    if (!co_await waiter.next(stop)) {
        co_return;
    }
    std::optional<OutboundTransport> transport;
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
    LocalSends sends(context.worker());
    const ruvia::stop_group lifetime({ stop, sends.tasks.token() });
    const auto token = lifetime.token();
    std::exception_ptr failure;
    try {
        std::optional<Clock::time_point> deadline;
        do {
            deadline.reset();
            try {
                waiter.consume();
                auto batch = co_await advance(context, window.capacity(), *subscription);
                if (batch.published || batch.retired) {
                    settled(batch.published, batch.retired);
                }
                if (token.stop_requested()) {
                    break;
                }
                if (!batch.attempts.empty()) {
                    if (!transport) {
                        transport.emplace(context.worker(), context.worker_state<AccessWorker>().allowPrivateOutbound);
                    }
                    if (sends.tasks.empty()) {
                        sends.tasks.spawn(sends.settle(context, window, settled, token));
                    }
                    sends.start(window, *transport, batch.attempts, token);
                } else if (batch.published || batch.retired) {
                    deadline = Clock::now();
                } else if (batch.delay) {
                    deadline = Clock::now() + *batch.delay;
                }
            } catch (const std::exception& error) {
                if (infra::workerCancelled(context, error)) {
                    break;
                }
                LOG_WARN << "open access delivery failed: " << error.what();
                deadline = Clock::now() + kRetryWrite;
            }
        } while (co_await waiter.next(token, deadline));
    } catch (...) {
        failure = std::current_exception();
    }
    sends.tasks.request_stop();
    try {
        co_await sends.tasks.join();
    } catch (...) {
        failure = std::current_exception();
    }
    // 停机先等本地网络与在途写入，再结算成功回执。连接池已停时重启按原事件 ID 恢复。
    if (context.worker().accepting()) {
        try {
            sends.collect(context);
            if (!sends.completed.empty()) {
                (void)co_await persist(context, sends.completed);
            }
        } catch (const std::exception& error) {
            if (!infra::workerCancelled(context, error)) {
                LOG_WARN << "open access delivery settlement interrupted: " << error.what();
            }
        }
    }
    window.release(sends.completed);
    window.release(sends.active);
    if (failure) {
        std::rethrow_exception(failure);
    }
}

} // namespace service::access::delivery
