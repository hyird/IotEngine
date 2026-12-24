#include "service/features/telemetry_flow/fanout.processor.h"

#include <algorithm>
#include <exception>
#include <optional>
#include <span>
#include <stdexcept>
#include <utility>

#include <ruvia/redis_executor.h>

#include "service/common/live/live.message.h"
#include "service/common/messaging/envelope.h"
#include "service/common/worker/identity.h"
#include "service/infra/logging/log.h"
#include "service/infra/redis/commands.h"

namespace service::telemetry {
namespace {

namespace topic = message::live::topic;
using namespace std::chrono_literals;
using Clock = Fanout::Clock;

void notify(live::LiveHub& hub, const message::RedisChannelScope& scope, std::string_view name, std::string_view ids) {
    hub.notifySubscribers(message::live::channel(scope, name), ids == Changes::kEverything ? std::string_view{} : ids);
}

void deliver(ruvia::web_worker_context& context, live::LiveHub& hub, LiveEndpoint::Audience audience, const Changes& changes, std::span<const latest::LiveDelta> deltas) {
    if (audience.generation && !deltas.empty()) {
        context.worker_state<latest::LiveView>().update(deltas, audience.generation);
    }
    const auto& scope = context.worker_state<std::optional<common::WorkerIdentity>>().value().channels;
    if (audience.realtime) {
        notify(hub, scope, topic::kDeviceRealtime, changes.realtime);
    }
    if (audience.history) {
        notify(hub, scope, topic::kDeviceHistory, changes.history);
    }
}

void invalidate(latest::LiveView& view, std::string_view payload) {
    std::vector<std::string> ids;
    if (payload != Changes::kEverything) {
        for (const auto id : message::live::splitIds(payload)) {
            ids.emplace_back(id);
        }
    }
    view.invalidate(ids);
}

ruvia::task<std::optional<Clock::time_point>> connectionDeadline(const ruvia::redis_executor& redis, const message::RedisChannelScope& scope) {
    co_await latest::expireConnections(redis, scope);
    const auto deadline = co_await latest::nextDeadline(redis);
    if (!deadline) {
        co_return std::nullopt;
    }
    const auto now = co_await infra::redis::clockMilliseconds(redis);
    co_return Clock::now() + std::chrono::milliseconds(*deadline - now);
}

} // namespace

bool Fanout::wanted() const {
    return std::ranges::any_of(*endpoints_, &LiveEndpoint::wanted);
}

void Fanout::publish(ruvia::web_worker_context& context, const std::shared_ptr<const Changes>& changes) {
    std::shared_ptr<const Changes> ids;
    for (const auto& endpoint : *endpoints_) {
        auto audience = endpoint.audience(*changes);
        if (audience.empty()) {
            continue;
        }
        if (endpoint.worker.is_current()) {
            if (const auto hub = endpoint.hub.lock()) {
                deliver(context, *hub, audience, *changes, changes->deltas);
            }
            continue;
        }
        // 不能让仅需 ID 的投递通过原批次间接持有所有帧。分离一次，供所有裁剪过的目标共享。
        std::optional<std::vector<latest::LiveDelta>> selected;
        if (!changes->deltas.empty()) {
            if (audience.generation) {
                selected = endpoint.devices->filterDeltas(changes->deltas);
            } else {
                selected.emplace();
            }
            if (selected && selected->empty()) {
                audience.generation = 0;
                if (audience.empty()) {
                    continue;
                }
            }
            if (selected && !ids) {
                ids = std::make_shared<Changes>(Changes{ {}, changes->realtime, changes->history });
            }
        }
        const auto posted = endpoint.worker.post([batch = selected ? ids : changes, selected = std::move(selected), audience, target = endpoint.hub](ruvia::web_worker_context& peer) -> ruvia::task<void> {
            if (const auto hub = target.lock()) {
                deliver(peer, *hub, audience, *batch, selected ? *selected : batch->deltas);
            }
            co_return;
        });
        if (posted == ruvia::post_status::queue_full) {
            endpoint.overflow->signal(audience);
        }
    }
}

ruvia::task<void> Fanout::maintain(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop) {
    const auto& owner = context.worker_state<std::optional<common::WorkerIdentity>>().value();
    const auto& endpoint = endpoints_->at(owner.index);
    const auto hub = endpoint.hub.lock();
    if (!hub) {
        throw std::logic_error("telemetry requires a live hub");
    }
    auto& view = context.worker_state<latest::LiveView>();
    const auto redis = ruvia::redis(context).with_options({ .stop_token_ = stop });
    const auto leases = message::wake::channel(owner.channels, message::wake::kFreshness);
    const auto realtime = message::live::channel(owner.channels, topic::kDeviceRealtime);
    const auto history = message::live::channel(owner.channels, topic::kDeviceHistory);
    const auto device = message::live::channel(owner.channels, topic::kDevice);
    const auto protocol = message::live::channel(owner.channels, topic::kProtocol);
    const auto wake = std::make_shared<infra::WakeLatch>(context.worker());
    endpoint.overflow->bind(context.worker(), wake);

    struct Binding final {
        latest::LiveView& view;

        ~Binding() { view.setWake({}); }
    } binding{ view };

    view.setWake([&wake] {
        wake->notify();
    });

    // 连接截止索引全进程共享，只需一个 Worker 处理；在线截止由各视图独立维护。
    const bool monitorConnections = owner.index == 0;
    bool changed = monitorConnections;
    std::vector<std::string> channels{ realtime, device, protocol };
    if (monitorConnections) {
        channels.push_back(leases);
    }
    const auto watcher = hub->watch(
        std::move(channels),
        [&](std::string_view channel, std::string_view data) {
            if (channel == leases) {
                changed = true;
                wake->notify();
            } else if (endpoint.devices->generation()) {
                if (channel == protocol) {
                    view.invalidate();
                } else {
                    invalidate(view, data);
                }
            }
        },
        [&](bool) {
            // 订阅中断期间可能错过设备或协议变更。
            view.invalidate();
            changed = monitorConnections;
            wake->notify();
        }
    );
    std::optional<Clock::time_point> connection;
    while (!stop.stop_requested()) {
        endpoint.overflow->flush(view, *hub, realtime, history);
        if (!watcher->confirmed()) {
            (void)co_await wake->wait({ .stop_token_ = stop });
            continue;
        }
        const auto expired = view.expire(message::utcNowMilliseconds());
        if (!expired.empty()) {
            hub->notifySubscribers(realtime, message::live::joinIds(expired));
        }
        bool failed = false;
        try {
            if (std::exchange(changed, false) || (connection && *connection <= Clock::now())) {
                connection = co_await connectionDeadline(redis, owner.channels);
            }
        } catch (const std::exception& error) {
            if (stop.stop_requested()) {
                break;
            }
            if (!ready.signalled()) {
                throw;
            }
            LOG_ERROR << "connection expiry failed: " << error.what();
            failed = true;
        }
        if (failed) {
            changed = true;
            (void)co_await wake->wait({ .timeout_ = 250ms, .stop_token_ = stop });
            continue;
        }
        ready.markReady();
        if (changed) {
            continue;
        }
        auto timeout = latest::deadlineWait(message::utcNowMilliseconds(), view.nextDeadline());
        if (connection) {
            const auto remaining = std::chrono::ceil<std::chrono::milliseconds>(*connection - Clock::now());
            timeout = timeout ? (std::min)(*timeout, remaining) : remaining;
        }
        if (timeout && *timeout <= 0ms) {
            continue;
        }
        (void)co_await wake->wait({ .timeout_ = timeout, .stop_token_ = stop });
    }
}

} // namespace service::telemetry
