#include "service/features/observability/runtime_diagnostics.h"

#include <ruvia/model_json.h>

#include "service/common/observability/observability.message.h"

namespace service::observability {

void RuntimeDiagnostics::identifyWorker(std::size_t index) {
    workerIndex_ = std::to_string(index);
}

std::uint64_t RuntimeDiagnostics::revision() const {
    std::lock_guard lock(mutex_);
    return revision_;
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
    ++revision_;
    components_.insert_or_assign(
        std::move(name),
        ComponentStatus{ state, std::move(detail), nowMilliseconds() }
    );
}

bool RuntimeDiagnostics::markComponentReady(std::string_view name) {
    // A root can finish on the Worker before its startup waiter resumes.
    std::lock_guard lock(mutex_);
    const auto component = components_.find(name);
    if (component == components_.end() || component->second.state != ComponentState::Starting) {
        return false;
    }
    component->second = { ComponentState::Ready, {}, nowMilliseconds() };
    ++revision_;
    return true;
}

void RuntimeDiagnostics::incrementCounter(std::string_view name, std::uint64_t amount) {
    std::lock_guard lock(mutex_);
    if (amount == 0) {
        return;
    }
    ++revision_;
    counters_[std::string(name)] += amount;
}

void RuntimeDiagnostics::setGauge(std::string_view name, std::int64_t value) {
    std::lock_guard lock(mutex_);
    const auto previous = gauges_.find(name);
    if (previous != gauges_.end() && previous->second == value) {
        return;
    }
    ++revision_;
    gauges_.insert_or_assign(std::string(name), value);
}

bool RuntimeDiagnostics::setAlertState(std::string name, bool active, std::string detail) {
    std::lock_guard lock(mutex_);
    const auto current = alerts_.find(name);
    if (current != alerts_.end() && current->second.active == active) {
        if (current->second.detail != detail) {
            ++revision_;
        }
        current->second.detail = std::move(detail);
        return false;
    }
    ++revision_;
    alerts_.insert_or_assign(
        std::move(name),
        AlertStatus{ active, std::move(detail), nowMilliseconds() }
    );
    return true;
}

bool RuntimeDiagnostics::areComponentsReady() const {
    std::lock_guard lock(mutex_);
    return areAllComponentsReadyLocked();
}

std::string RuntimeDiagnostics::healthJson() const {
    service::message::worker_metrics::WorkerHealth health;
    {
        std::lock_guard lock(mutex_);
        health.set<"status">(!areAllComponentsReadyLocked() ? "not_ready" : hasActiveAlertLocked() ? "degraded"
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
        alerts.reserve(alerts_.size());
        for (const auto& [name, alert] : alerts_) {
            alerts.insert_or_assign(name)
                .set<"active">(alert.active)
                .set<"detail">(alert.detail)
                .set<"changed_at_ms">(alert.changedAtMs);
        }
    }
    return ruvia::to_json(health);
}

std::string RuntimeDiagnostics::prometheus() const {
    std::lock_guard lock(mutex_);
    std::ostringstream output;
    output << "# TYPE iot_engine_ready gauge\n"
           << "iot_engine_ready " << (areAllComponentsReadyLocked() ? 1 : 0) << "\n";
    output << "# TYPE iot_engine_component_ready gauge\n";
    for (const auto& [name, component] : components_) {
        output << "iot_engine_component_ready{component=\"" << escape(name) << "\"} "
               << (component.state == ComponentState::Ready ? 1 : 0) << "\n";
    }
    output << "# TYPE iot_engine_alert_active gauge\n";
    std::size_t activeAlerts = 0;
    for (const auto& [name, alert] : alerts_) {
        output << "iot_engine_alert_active{alert=\"" << escape(name) << "\"} "
               << (alert.active ? 1 : 0) << "\n";
        activeAlerts += alert.active ? 1 : 0;
    }
    output << "# TYPE iot_engine_active_alerts gauge\n"
           << "iot_engine_active_alerts " << activeAlerts << "\n";
    for (const auto& [name, value] : counters_) {
        output << sanitizeMetric(name) << " " << value << "\n";
    }
    for (const auto& [name, value] : gauges_) {
        output << sanitizeMetric(name) << " " << value << "\n";
    }
    const auto raw = output.str();
    if (workerIndex_.empty()) {
        return raw;
    }
    std::istringstream lines(raw);
    std::ostringstream labelled;
    for (std::string line; std::getline(lines, line);) {
        if (!line.empty() && line.front() != '#') {
            const auto space = line.find(' ');
            const auto brace = line.find('{');
            if (brace != std::string::npos && brace < space) {
                line.insert(brace + 1, "worker=\"" + workerIndex_ + "\",");
            } else if (space != std::string::npos) {
                line.insert(space, "{worker=\"" + workerIndex_ + "\"}");
            }
        }
        labelled << line << '\n';
    }
    return labelled.str();
}

std::int64_t RuntimeDiagnostics::nowMilliseconds() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch()
    )
        .count();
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
