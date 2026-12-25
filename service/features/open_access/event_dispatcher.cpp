#include "service/features/open_access/event_dispatcher.h"

#include <algorithm>
#include <chrono>
#include <exception>
#include <list>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

#include <ruvia/task_group.h>
#include <ruvia/worker_timer.h>

#include "service/common/messaging/envelope.h"
#include "service/common/types/uuid.h"
#include "service/features/open_access/access_audit.h"
#include "service/features/open_access/delivery_store.h"
#include "service/features/open_access/mqtt.transport.h"
#include "service/features/open_access/outbound.transport.h"
#include "service/features/open_access/webhook.transport.h"
#include "service/infra/database/commit.h"
#include "service/infra/logging/log.h"
#include "service/infra/worker/task_group.h"
#include "service/infra/worker/uuid_v7.h"

namespace service::access::delivery {

Capacity Window::capacity() {
    Capacity available;
    // 只拼接来自数据库的规范 UUID。查库期间只能归还名额，结算后会再次唤醒。
    const auto append = [](std::string& busy, std::string_view id) {
        if (busy.size() > 1) {
            busy.push_back(',');
        }
        busy.append(id);
    };
    const std::lock_guard lock(mutex);
    for (const auto& slot : slots) {
        if (slot.id.empty()) {
            continue;
        }
        available.bytes += slot.bytes;
        if (slot.retryTarget.empty()) {
            --available.initial;
            append(available.busyDevices, slot.id);
        } else {
            --available.retries;
            append(available.busyRetries, slot.id);
            append(available.busyRetryTargets, slot.retryTarget);
        }
    }
    return available;
}

void Window::reserve(std::list<Attempt>& attempts) {
    // 读取到占位期间只有当前 Worker 可增加在途数，其他 Worker 可以随时结算。
    const std::lock_guard lock(mutex);
    std::size_t index = 0;
    for (auto& item : attempts) {
        while (!slots[index].id.empty()) {
            ++index;
        }
        item.slot = index;
        slots[index++] = item.previousAttempts
            ? Slot{ item.event->id, item.target.id, item.bytes() }
            : Slot{ item.event->deviceId, {}, item.bytes() };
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

    void start(Window& window, OutboundTransport& transport, std::list<Attempt>& attempts, const ruvia::stop_token& stop) {
        window.reserve(attempts);
        try {
            while (!attempts.empty()) {
                auto item = attempts.begin();
                // 写回挂起期间不能把新到的退休项混进已经提交的回执批。
                if (item->retire) {
                    active.splice(active.end(), attempts, item);
                    wake.notify();
                } else {
                    tasks.spawn(send(transport, *item, wake, stop));
                    active.splice(active.end(), attempts, item);
                }
            }
        } catch (...) {
            window.release(attempts);
            throw;
        }
    }

    void collect(ruvia::web_worker_context& context) {
        for (auto it = active.begin(); it != active.end();) {
            auto current = it++;
            if (!current->retire && !current->completedAtMs) {
                continue;
            }
            if (current->completedAtMs > 0) {
                current->logId = infra::nextUuidV7(context.worker_state<common::UuidV7State>());
            }
            completed.splice(completed.end(), active, current);
        }
    }

    ruvia::task<void> settle(ruvia::web_worker_context& context, Window& window, const Settled& settled, ruvia::stop_token stop) {
        bool uncertain = false;
        while (!stop.stop_requested()) {
            if (completed.empty()) {
                (void)co_await wake.wait({ .stop_token_ = stop });
                // 只在第一张回执到达后合批，后续回执不延长本批截止。
                const auto flushAt = Clock::now() + std::chrono::milliseconds(5);
                while (tasks.size() > 1 && !stop.stop_requested() && Clock::now() < flushAt) {
                    (void)co_await wake.wait({ .timeout_ = ruvia::operation_timeout(flushAt), .stop_token_ = stop });
                }
            }
            if (stop.stop_requested()) {
                break;
            }
            try {
                collect(context);
                if (completed.empty()) {
                    continue;
                }
                const auto count = co_await persist(context, completed);
                // 重交与原事务写相同的进度键或父事件，只有它结束后才能维护指标和保留期。
                const bool retryFinished = std::exchange(uncertain, false) || std::ranges::any_of(completed, [](const Attempt& item) {
                                               return item.previousAttempts && (item.retire || (item.completedAtMs > 0 && item.response.error.empty()));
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
                uncertain |= infra::database::commitUncertain(std::current_exception());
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
                auto batch = co_await advance(context, window.capacity());
                deadline = batch.deadline;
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
