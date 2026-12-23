#include "service/features/telemetry_flow/dispatch.processor.h"

#include <chrono>
#include <optional>
#include <stdexcept>
#include <string_view>
#include <utility>

#include <ruvia/redis_executor.h>
#include <ruvia/worker_timer.h>

#include "service/common/access/access.message.h"
#include "service/common/live/live.message.h"
#include "service/common/telemetry/telemetry.message.h"
#include "service/common/worker/identity.h"
#include "service/features/alert/alert.processor.h"
#include "service/features/open_access/delivery_catalog.h"
#include "service/features/open_access/event_publisher.h"
#include "service/features/telemetry/latest/latest.processor.h"
#include "service/infra/logging/log.h"
#include "service/infra/redis/commands.h"
#include "service/infra/redis/partition_log.h"
#include "service/infra/worker/wake.h"

namespace service::telemetry {
namespace {
namespace topic = message::live::topic;
using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using Input = message::ParsedDeviceMessage;

const common::WorkerIdentity& identity(ruvia::web_worker_context& context) {
    return context.worker_state<std::optional<common::WorkerIdentity>>().value();
}

void notify(live::LiveHub& hub, const message::RedisChannelScope& scope, std::string_view realtime, std::string_view history) {
    if (!realtime.empty()) {
        hub.notifySubscribers(message::live::channel(scope, topic::kDeviceRealtime), realtime);
    }
    if (!history.empty()) {
        hub.notifySubscribers(message::live::channel(scope, topic::kDeviceHistory), history);
    }
}

struct Changes final {
    std::vector<latest::LiveDelta> deltas;
    std::string realtime;
    std::string history;

    void deliver(ruvia::web_worker_context& context, live::LiveHub& hub) const {
        context.worker_state<latest::LiveView>().update(deltas);
        notify(hub, identity(context).channels, realtime, history);
    }
};

// A single immutable delta crosses all local loops. An overloaded target
// falls back to the same ACK notification used between instances.
std::string publish(ruvia::web_worker_context& context, const LiveEndpoints& endpoints, const CommittedBatch& batch) {
    std::string realtime;
    std::string_view previous;
    for (const auto& sample : batch.observations) {
        if (previous == sample.input.deviceId) {
            continue;
        }
        previous = sample.input.deviceId;
        if (!realtime.empty()) {
            realtime.push_back(',');
        }
        realtime.append(previous);
    }
    if (realtime.empty() && batch.history.empty()) {
        return {};
    }
    const auto history = message::live::joinIds(batch.history);
    bool accepted = true;
    std::shared_ptr<const Changes> changes;
    for (const auto& endpoint : endpoints) {
        if (!endpoint.readers->load()) {
            continue;
        }
        if (!changes) {
            auto data = std::make_shared<Changes>();
            data->realtime = realtime;
            data->history = history;
            data->deltas.reserve(batch.observations.size());
            for (const auto& sample : batch.observations) {
                data->deltas.emplace_back(latest::makeDelta(sample));
            }
            changes = std::move(data);
        }
        if (endpoint.worker.is_current()) {
            if (auto hub = endpoint.hub.lock()) {
                changes->deliver(context, *hub);
            }
        } else {
            auto result = endpoint.worker.post([changes, target = endpoint.hub](ruvia::web_worker_context& peer) -> ruvia::task<void> {
                if (auto hub = target.lock()) {
                    changes->deliver(peer, *hub);
                }
                co_return;
            });
            accepted &= result.accepted();
        }
    }
    std::string payload;
    if (accepted) {
        payload = identity(context).instanceId;
    }
    payload.push_back(':');
    payload.append(realtime).push_back(':');
    payload.append(history);
    return payload;
}

void invalidate(latest::LiveView& view, std::string_view payload) {
    std::vector<std::string> ids;
    for (const auto id : message::live::splitIds(payload)) {
        ids.emplace_back(id);
    }
    view.invalidate(ids);
}

void remote(live::LiveHub& hub, latest::LiveView& view, const common::WorkerIdentity& owner, std::string_view payload) {
    const auto first = payload.find(':');
    if (first == payload.npos || payload.substr(0, first) == owner.instanceId) {
        return;
    }
    payload.remove_prefix(first + 1);
    const auto split = payload.find(':');
    if (split == payload.npos) {
        return;
    }
    const auto realtime = payload.substr(0, split);
    if (!realtime.empty()) {
        invalidate(view, realtime);
    }
    notify(hub, owner.channels, realtime, payload.substr(split + 1));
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

ruvia::task<void> Dispatcher::consume(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop) {
    using namespace message::telemetry;
    return infra::redis::consumePartitions(context, kJournal, kJournalGroup, ready, stop, { kAlertRevision, kSyncRevision, message::access::session::kCatalogRevisionKey }, identity(context).channels.name({ kCommittedChannel }), [this, &context, stop](const auto& messages) {
        return apply(context, messages, stop);
    });
}

ruvia::task<std::string> Dispatcher::apply(ruvia::web_worker_context& context, std::span<const message::StreamMessage> messages, ruvia::stop_token stop) {
    auto batch = co_await processor_.apply(context, messages, timers);
    auto payload = publish(context, *endpoints_, batch);
    if (batch.observations.empty()) {
        co_return payload;
    }
    const auto& claim = messages.front();
    co_await alert::metadata::loadRules(context, claim.get("alert_revision"));
    co_await sync_.load(context, claim.get("sync_revision"));
    // The catalogue consumer may not yet have reached this revision. A stale
    // positive is harmless (delivery reauthorizes); a stale negative loses data.
    std::optional<access::delivery::BoundDevices> refreshed;
    if (bindings_.revision != claim.get("delivery_revision")) {
        refreshed = co_await access::delivery::loadBoundDevices(context);
    }
    const auto& targets = refreshed ? *refreshed : bindings_.devices;
    const auto& rules = *context.worker_state<alert::metadata::RuleCache>().rules;
    // 历史和 Live View 已直接读取强类型值。两个需要完整信封的下游共用一次展开。
    if (!rules.empty() || !targets.empty()) {
        for (auto& input : batch.inputs) {
            if (contract::plainReadings(input) && (rules.contains(input.deviceId) || targets.contains(input.deviceId))) {
                contract::normalize(input);
            }
        }
    }
    std::vector<const Input*> alerts;
    std::vector<const Input*> events;
    std::vector<const contract::Observation*> sync;
    bool offline = false;
    for (const auto& sample : batch.observations) {
        const auto& input = sample.input;
        if (const auto it = rules.find(input.deviceId); it != rules.end()) {
            offline |= it->second.offline;
            if (input.eventKind != "activity" || it->second.offline) {
                alerts.push_back(&input);
            }
        }
        if (input.eventKind == "activity") {
            continue;
        }
        if (sync_.watches(input.deviceId)) {
            sync.push_back(&sample);
        }
        if (targets.contains(input.deviceId)) {
            events.push_back(&input);
        }
    }
    if (!alerts.empty()) {
        co_await alert::AlertEvaluator::evaluateTelemetry(context, alerts, offline);
    }
    if (!sync.empty()) {
        co_await sync_.synchronize(context, sync, stop);
    }
    if (!events.empty()) {
        co_await access::event::publishTelemetry(context, events);
    }
    co_return payload;
}

ruvia::task<void> Dispatcher::maintain(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop) {
    const auto& owner = identity(context);
    const auto hub = endpoints_->at(owner.index).hub.lock();
    if (!hub) {
        throw std::logic_error("telemetry requires a live hub");
    }
    auto& view = context.worker_state<latest::LiveView>();
    const auto redis = ruvia::redis(context).with_options({ .stop_token_ = stop });
    const auto leases = message::wake::channel(owner.channels, message::wake::kFreshness);
    const auto committed = owner.channels.name({ message::telemetry::kCommittedChannel });
    const auto marker = committed + ':' + owner.instanceId;
    const auto realtime = message::live::channel(owner.channels, topic::kDeviceRealtime);
    const auto device = message::live::channel(owner.channels, topic::kDevice);
    const auto protocol = message::live::channel(owner.channels, topic::kProtocol);
    infra::WakeLatch wake(context.worker());
    bool changed = true;
    auto watcher = hub->watch({ leases, committed, marker, realtime, device, protocol }, [&owner, &hub, &view, &leases, &committed, &marker, &protocol, &changed, &wake](std::string_view channel, std::string_view data) {
        if (channel == leases) {
            changed = true;
            wake.notify();
        } else if (channel == committed) {
            remote(*hub, view, owner, data);
        } else if (channel == protocol) {
            view.invalidate();
        } else if (channel != marker) {
            invalidate(view, data);
        }
    },
                              [&view, &changed, &wake](bool) {
                                  view.invalidate();
                                  changed = true;
                                  wake.notify();
                              });

    struct ResetWake {
        latest::LiveView& view;

        ~ResetWake() { view.setWake({}); }
    } reset{ view };

    view.setWake([&wake] {
        wake.notify();
    });
    std::optional<Clock::time_point> connection;
    while (!stop.stop_requested()) {
        if (!watcher->confirmed()) {
            (void)co_await wake.wait({ .stop_token_ = stop });
            continue;
        }
        if (changed || (connection && *connection <= Clock::now())) {
            changed = false;
            try {
                connection = co_await connectionDeadline(redis, owner.channels);
            } catch (const std::exception& error) {
                if (stop.stop_requested()) {
                    break;
                }
                if (!ready.signalled()) {
                    throw;
                }
                LOG_ERROR << "connection deadline maintenance failed: " << error.what();
                connection = Clock::now() + 250ms;
            }
            if (changed) {
                continue;
            }
        }
        ready.markReady();
        const auto now = message::utcNowMilliseconds();
        const auto expired = view.expire(now);
        if (!expired.empty()) {
            hub->notifySubscribers(realtime, message::live::joinIds(expired));
        }
        auto timeout = latest::deadlineWait(now, view.nextDeadline());
        if (connection) {
            const auto remaining = std::chrono::ceil<std::chrono::milliseconds>(*connection - Clock::now());
            if (!timeout || remaining < *timeout) {
                timeout = remaining;
            }
        }
        if (timeout && *timeout <= 0ms) {
            continue;
        }
        (void)co_await wake.wait({ .timeout_ = timeout, .stop_token_ = stop });
    }
}
} // namespace service::telemetry
