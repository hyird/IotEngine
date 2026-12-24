#include "service/features/observability/runtime_diagnostics.h"

#include <algorithm>
#include <sstream>
#include <utility>

#include "service/common/messaging/envelope.h"

namespace service::observability {

void RuntimeDiagnostics::identifyWorker(std::size_t index) {
    workerIndex_ = std::to_string(index);
}

void RuntimeDiagnostics::heartbeat(std::chrono::steady_clock::time_point now) {
    std::lock_guard lock(mutex_);
    expires_ = now + 3 * kHeartbeatInterval;
}

void RuntimeDiagnostics::setComponentStatus(std::string name, ComponentState state, std::string detail) {
    std::lock_guard lock(mutex_);
    const auto previous = components_.find(name);
    if (previous != components_.end()) {
        // Failure is terminal for this launch. Neither rollback nor a second
        // failure may replace the original cause or its timestamp.
        const auto& current = previous->second;
        if ((current.state == ComponentState::Failed && state != ComponentState::Starting) ||
            (current.state == state && current.detail == detail)) {
            return;
        }
    }
    components_.insert_or_assign(
        std::move(name),
        ComponentStatus{ state, std::move(detail), message::utcNowMilliseconds() }
    );
}

bool RuntimeDiagnostics::markComponentReady(std::string_view name) {
    // A root can finish on the Worker before its startup waiter resumes.
    std::lock_guard lock(mutex_);
    const auto component = components_.find(name);
    if (component == components_.end() || component->second.state != ComponentState::Starting) {
        return false;
    }
    component->second = { ComponentState::Ready, {}, message::utcNowMilliseconds() };
    return true;
}

void RuntimeDiagnostics::incrementCounter(std::string_view name, std::uint64_t amount) {
    if (amount == 0) {
        return;
    }
    std::lock_guard lock(mutex_);
    const auto it = counters_.lower_bound(name);
    if (it != counters_.end() && it->first == name) {
        it->second += amount;
    } else {
        counters_.emplace_hint(it, name, amount);
    }
}

void RuntimeDiagnostics::setGauge(std::string_view name, std::int64_t value) {
    std::lock_guard lock(mutex_);
    const auto it = gauges_.lower_bound(name);
    if (it != gauges_.end() && it->first == name) {
        it->second = value;
    } else {
        gauges_.emplace_hint(it, name, value);
    }
}

bool RuntimeDiagnostics::setAlertState(std::string name, bool active, std::string detail) {
    std::lock_guard lock(mutex_);
    const auto current = alerts_.find(name);
    if (current != alerts_.end() && current->second.active == active) {
        current->second.detail = std::move(detail);
        return false;
    }
    alerts_.insert_or_assign(
        std::move(name),
        AlertStatus{ active, std::move(detail), message::utcNowMilliseconds() }
    );
    return true;
}

message::worker_metrics::WorkerHealth RuntimeDiagnostics::health(const OutboxSample* sample) const {
    message::worker_metrics::WorkerHealth health;
    std::lock_guard lock(mutex_);
    if (std::chrono::steady_clock::now() >= expires_) {
        health.set<"status">("not_ready");
        (void)health.ensure<"components">();
        return health;
    }
    const bool sampled = sample && sample->worker == workerIndex_;
    const bool queueAlert = sampled && std::ranges::any_of(sample->alerts, [](const auto& entry) {
                                return entry.second.active;
                            });
    health.set<"status">(!areAllComponentsReadyLocked() ? "not_ready" : (hasActiveAlertLocked() || queueAlert) ? "degraded"
                                                                                                               : "ready");
    auto& components = health.ensure<"components">();
    components.reserve(components_.size());
    for (const auto& [name, component] : components_) {
        components.insert_or_assign(name)
            .set<"state">(stateName(component.state))
            .set<"detail">(component.detail)
            .set<"changed_at_ms">(component.changedAtMs);
    }
    auto& alerts = health.ensure<"alerts">();
    alerts.reserve(alerts_.size() + (sampled ? sample->alerts.size() : 0));
    const auto append = [&alerts](const decltype(alerts_)& entries) {
        for (const auto& [name, alert] : entries) {
            alerts.insert_or_assign(name)
                .set<"active">(alert.active)
                .set<"detail">(alert.detail)
                .set<"changed_at_ms">(alert.changedAtMs);
        }
    };
    append(alerts_);
    if (sampled) {
        append(sample->alerts);
    }
    return health;
}

std::string RuntimeDiagnostics::prometheus(std::span<const RuntimeDiagnostics> workers, const OutboxSample* sample) {
    std::ostringstream output;
    output << "# TYPE iot_engine_ready gauge\n"
              "# TYPE iot_engine_component_ready gauge\n"
              "# TYPE iot_engine_alert_active gauge\n"
              "# TYPE iot_engine_active_alerts gauge\n";
    const auto now = message::utcNowMilliseconds();
    for (const auto& worker : workers) {
        std::lock_guard lock(worker.mutex_);
        const auto& index = worker.workerIndex_;
        const bool fresh = std::chrono::steady_clock::now() < worker.expires_;
        output << "iot_engine_ready{worker=\"" << index << "\"} " << (fresh && worker.areAllComponentsReadyLocked() ? 1 : 0) << '\n';
        if (!fresh) {
            continue;
        }
        for (const auto& [name, component] : worker.components_) {
            output << "iot_engine_component_ready{worker=\"" << index << "\",component=\"" << escape(name) << "\"} "
                   << (component.state == ComponentState::Ready ? 1 : 0) << '\n';
        }
        std::size_t activeAlerts = 0;
        const auto appendAlerts = [&](const auto& entries) {
            for (const auto& [name, alert] : entries) {
                output << "iot_engine_alert_active{worker=\"" << index << "\",alert=\"" << escape(name) << "\"} "
                       << (alert.active ? 1 : 0) << '\n';
                activeAlerts += alert.active ? 1 : 0;
            }
        };
        appendAlerts(worker.alerts_);
        if (sample && sample->worker == index) {
            appendAlerts(sample->alerts);
            const auto age = sample->oldestAtMs == 0 ? 0 : (std::max)(std::int64_t{ 0 }, now - sample->oldestAtMs);
            output << "iot_engine_outbox_oldest_age_ms{worker=\"" << index << "\"} " << age << '\n'
                   << "iot_engine_outbox_pending{worker=\"" << index << "\"} " << sample->pending << '\n'
                   << "iot_engine_outbox_dead_lettered{worker=\"" << index << "\"} " << sample->deadLettered << '\n'
                   << "iot_engine_outbox_retention_days{worker=\"" << index << "\"} " << sample->retentionDays << '\n';
        }
        output << "iot_engine_active_alerts{worker=\"" << index << "\"} " << activeAlerts << '\n';
        for (const auto& [name, value] : worker.counters_) {
            output << sanitizeMetric(name) << "{worker=\"" << index << "\"} " << value << '\n';
        }
        for (const auto& [name, value] : worker.gauges_) {
            output << sanitizeMetric(name) << "{worker=\"" << index << "\"} " << value << '\n';
        }
    }
    return std::move(output).str();
}

bool RuntimeDiagnostics::areAllComponentsReadyLocked() const {
    if (components_.empty()) {
        return false;
    }
    for (const auto& [_, component] : components_) {
        if (component.state != ComponentState::Ready) {
            return false;
        }
    }
    return true;
}

bool RuntimeDiagnostics::hasActiveAlertLocked() const {
    for (const auto& [_, alert] : alerts_) {
        if (alert.active) {
            return true;
        }
    }
    return false;
}

std::string_view RuntimeDiagnostics::stateName(ComponentState state) {
    switch (state) {
        case ComponentState::Stopped:
            return "stopped";
        case ComponentState::Starting:
            return "starting";
        case ComponentState::Ready:
            return "ready";
        case ComponentState::Failed:
            return "failed";
    }
    return "unknown";
}

// Prometheus 文本格式的标签只转义反斜杠、双引号和换行。
std::string RuntimeDiagnostics::escape(std::string_view input) {
    std::string output;
    output.reserve(input.size());
    for (const char ch : input) {
        if (ch == '\\' || ch == '\"') {
            output.push_back('\\');
        }
        if (ch == '\n') {
            output += "\\n";
            continue;
        }
        output.push_back(ch);
    }
    return output;
}

std::string RuntimeDiagnostics::sanitizeMetric(std::string_view input) {
    std::string output;
    output.reserve(input.size());
    for (const char ch : input) {
        output.push_back((ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '_' || ch == ':' ? ch : '_');
    }
    return output;
}

} // namespace service::observability
