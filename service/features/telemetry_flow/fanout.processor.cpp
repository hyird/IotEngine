#include "service/features/telemetry_flow/fanout.processor.h"

#include <algorithm>
#include <exception>
#include <span>
#include <stdexcept>
#include <utility>

#include <ruvia/redis_executor.h>

#include "service/common/live/live.message.h"
#include "service/common/telemetry/telemetry.message.h"
#include "service/common/worker/identity.h"
#include "service/infra/logging/log.h"
#include "service/infra/redis/commands.h"

namespace service::telemetry {
namespace {

namespace topic = message::live::topic;
using namespace std::chrono_literals;
using Clock = Fanout::Clock;

constexpr auto kAnnounceInterval = 10s;
constexpr auto kReaderTtl = 30s;
// 通知格式为 实例:实时设备:历史设备；星号表示全部设备。
constexpr auto kEverything = Changes::kEverything;

void notify(live::LiveHub& hub, const message::RedisChannelScope& scope, std::string_view name, std::string_view ids) {
    if (!ids.empty()) {
        hub.notifySubscribers(message::live::channel(scope, name), ids == kEverything ? std::string_view{} : ids);
    }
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
    if (payload != kEverything) {
        for (const auto id : message::live::splitIds(payload)) {
            ids.emplace_back(id);
        }
    }
    view.invalidate(ids);
}

// 其他实例的提交：丢弃本地副本，读者醒来后从库重读。
void receive(live::LiveHub& hub, latest::LiveView& view, const common::WorkerIdentity& owner, std::string_view payload) {
    const auto first = payload.find(':');
    const auto second = first == payload.npos ? payload.npos : payload.find(':', first + 1);
    if (second == payload.npos || payload.substr(0, first) == owner.instanceId) {
        return;
    }
    const auto realtime = payload.substr(first + 1, second - first - 1);
    if (!realtime.empty()) {
        invalidate(view, realtime);
    }
    notify(hub, owner.channels, topic::kDeviceRealtime, realtime);
    notify(hub, owner.channels, topic::kDeviceHistory, payload.substr(second + 1));
}

std::string join(const std::set<std::string, std::less<>>& ids, bool everything) {
    if (everything || ids.size() > message::live::kMaximumIds) {
        return std::string(kEverything);
    }
    std::string result;
    for (const auto& id : ids) {
        if (!result.empty()) {
            result.push_back(',');
        }
        result += id;
    }
    return result;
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
    return remoteReaders_ > Clock::now() || std::ranges::any_of(*endpoints_, [](const auto& endpoint) {
               return endpoint.wanted();
           });
}

void Fanout::publish(ruvia::web_worker_context& context, const std::shared_ptr<const Changes>& changes) {
    bool accepted = true;
    std::shared_ptr<const Changes> ids;
    for (const auto& endpoint : *endpoints_) {
        const auto audience = endpoint.audience(*changes);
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
            if (selected && selected->empty() && !audience.realtime && !audience.history) {
                continue;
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
        accepted = accepted && posted.accepted();
    }
    if ((accepted && remoteReaders_ <= Clock::now()) || !wake_) {
        return;
    }
    outgoing_.includeSelf = outgoing_.includeSelf || !accepted;
    const auto merge = [](auto& pending, std::string_view ids) {
        if (ids.empty() || pending.contains(kEverything)) {
            return;
        }
        if (ids != kEverything) {
            for (const auto id : message::live::splitIds(ids)) {
                pending.emplace(id);
            }
            if (pending.size() <= message::live::kMaximumIds) {
                return;
            }
        }
        pending.clear();
        pending.emplace(kEverything);
    };
    merge(outgoing_.realtime, changes->realtime);
    merge(outgoing_.history, changes->history);
    wake_->notify();
}

ruvia::task<void> Fanout::exchange(const ruvia::redis_executor& redis, const common::WorkerIdentity& owner) {
    if (!outgoing_.empty()) {
        const auto batch = std::exchange(outgoing_, {});
        std::string payload = batch.includeSelf ? std::string{} : owner.instanceId;
        payload.push_back(':');
        payload.append(join(batch.realtime, batch.everything)).push_back(':');
        payload += join(batch.history, batch.everything);
        try {
            (void)co_await redis.publish(owner.channels.name({ message::telemetry::kCommittedChannel }), payload);
        } catch (...) {
            outgoing_.everything = true;
            outgoing_.includeSelf = outgoing_.includeSelf || batch.includeSelf;
            throw;
        }
    }
    if (!endpoints_->at(owner.index).wanted()) {
        // 下一位读者到来时立即声明。
        announcement_ = {};
    } else if (Clock::now() >= announcement_) {
        (void)co_await redis.publish(owner.channels.name({ message::telemetry::kInterestChannel }), owner.instanceId);
        announcement_ = Clock::now() + kAnnounceInterval;
    }
}

ruvia::task<void> Fanout::maintain(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop) {
    const auto& owner = context.worker_state<std::optional<common::WorkerIdentity>>().value();
    const auto hub = endpoints_->at(owner.index).hub.lock();
    if (!hub) {
        throw std::logic_error("telemetry requires a live hub");
    }
    auto& view = context.worker_state<latest::LiveView>();
    const auto redis = ruvia::redis(context).with_options({ .stop_token_ = stop });
    const auto leases = message::wake::channel(owner.channels, message::wake::kFreshness);
    const auto committed = owner.channels.name({ message::telemetry::kCommittedChannel });
    const auto interest = owner.channels.name({ message::telemetry::kInterestChannel });
    const auto realtime = message::live::channel(owner.channels, topic::kDeviceRealtime);
    const auto device = message::live::channel(owner.channels, topic::kDevice);
    const auto protocol = message::live::channel(owner.channels, topic::kProtocol);
    infra::WakeLatch wake(context.worker());
    const auto wakeUp = [&wake] {
        wake.notify();
    };

    struct Binding final {
        Fanout& fanout;
        latest::LiveView& view;
        live::LiveHub& hub;

        ~Binding() {
            fanout.wake_ = nullptr;
            view.setWake({});
            hub.setReaderNotify({});
        }
    } binding{ *this, view, *hub };

    wake_ = &wake;
    view.setWake(wakeUp);
    hub->setReaderNotify(wakeUp);
    bool changed = true;
    const auto watcher = hub->watch(
        { leases, committed, interest, realtime, device, protocol },
        [&](std::string_view channel, std::string_view data) {
            if (channel == leases) {
                changed = true;
                wake.notify();
            } else if (channel == committed) {
                receive(*hub, view, owner, data);
            } else if (channel == interest) {
                if (data == owner.instanceId) {
                    return;
                }
                // 对方声明之前的提交没有通知过它，补一次全部重读。
                if (remoteReaders_ <= Clock::now()) {
                    outgoing_.everything = true;
                    wake.notify();
                }
                remoteReaders_ = Clock::now() + kReaderTtl;
            } else if (channel == protocol) {
                view.invalidate();
            } else {
                invalidate(view, data);
            }
        },
        [&](bool) {
            // 断线期间两个方向的通知都可能丢失：重读本地副本、重新声明，并假定其他实例仍有读者。
            view.invalidate();
            announcement_ = {};
            remoteReaders_ = Clock::now() + kReaderTtl;
            changed = true;
            wake.notify();
        }
    );
    remoteReaders_ = Clock::now() + kReaderTtl;
    std::optional<Clock::time_point> connection;
    while (!stop.stop_requested()) {
        if (!watcher->confirmed()) {
            (void)co_await wake.wait({ .stop_token_ = stop });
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
            co_await exchange(redis, owner);
        } catch (const std::exception& error) {
            if (stop.stop_requested()) {
                break;
            }
            if (!ready.signalled()) {
                throw;
            }
            LOG_ERROR << "telemetry notification failed: " << error.what();
            failed = true;
        }
        if (failed) {
            changed = true;
            (void)co_await wake.wait({ .timeout_ = 250ms, .stop_token_ = stop });
            continue;
        }
        ready.markReady();
        if (changed || !outgoing_.empty()) {
            continue;
        }
        auto deadline = connection;
        const auto earliest = [&deadline](Clock::time_point at) {
            deadline = deadline ? (std::min)(*deadline, at) : at;
        };
        if (announcement_ != Clock::time_point{}) {
            earliest(announcement_);
        }
        if (const auto wait = latest::deadlineWait(message::utcNowMilliseconds(), view.nextDeadline())) {
            earliest(Clock::now() + *wait);
        }
        if (deadline && *deadline <= Clock::now()) {
            continue;
        }
        const auto timeout = deadline ? std::optional(std::chrono::ceil<std::chrono::milliseconds>(*deadline - Clock::now())) : std::nullopt;
        (void)co_await wake.wait({ .timeout_ = timeout, .stop_token_ = stop });
    }
}

} // namespace service::telemetry
