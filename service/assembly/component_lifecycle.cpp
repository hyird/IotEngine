#include "service/assembly/component_lifecycle.h"

namespace service::assembly {

void ComponentLifecycle::add(Component component) {
    if (phase_ != Phase::Registering) {
        throw std::logic_error("component registration is closed");
    }
    if (component.name.empty() || !component.start || !component.stop) {
        throw std::invalid_argument("application component is incomplete");
    }
    if (!names_.insert(component.name).second) {
        throw std::invalid_argument("duplicate application component: " + component.name);
    }
    components_.push_back(std::move(component));
}

void ComponentLifecycle::start() {
    if (phase_ == Phase::Running) {
        return;
    }
    if (phase_ != Phase::Registering) {
        throw std::logic_error("invalid application start phase");
    }
    phase_ = Phase::Starting;
    std::unordered_set<std::string_view> ready;
    const Component* starting = nullptr;
    try {
        started_.reserve(components_.size());
        for (const auto& component : components_) {
            observability_.setComponentStatus(component.name, observability::ComponentState::Starting);
        }
        while (started_.size() != components_.size()) {
            bool progressed = false;
            for (auto& component : components_) {
                if (ready.contains(component.name)) {
                    continue;
                }
                bool dependenciesReady = true;
                for (const auto& dependency : component.dependencies) {
                    if (!names_.contains(dependency)) {
                        throw std::runtime_error("unknown dependency " + dependency + " for component " + component.name);
                    }
                    dependenciesReady = dependenciesReady && ready.contains(dependency);
                }
                if (!dependenciesReady) {
                    continue;
                }
                starting = &component;
                component.start();
                started_.push_back(&component);
                if (phase_ == Phase::Stopping) {
                    throw std::runtime_error("stop requested during component startup");
                }
                if (!observability_.markComponentReady(component.name)) {
                    throw std::runtime_error("component failed during startup: " + component.name);
                }
                ready.insert(component.name);
                starting = nullptr;
                progressed = true;
            }
            if (!progressed) {
                throw std::runtime_error("application component dependency cycle");
            }
        }
        phase_ = Phase::Running;
    } catch (...) {
        // Unstarted dependants did not fail. Only attribute the error to
        // the component whose start was in progress.
        rollback();
        for (const auto& component : components_) {
            if (&component != starting && !ready.contains(component.name)) {
                observability_.setComponentStatus(component.name, observability::ComponentState::Stopped);
            }
        }
        if (starting) {
            try {
                throw;
            } catch (const std::exception& error) {
                observability_.setComponentStatus(starting->name, observability::ComponentState::Failed, error.what());
            } catch (...) {
                observability_.setComponentStatus(starting->name, observability::ComponentState::Failed, "unknown startup failure");
            }
        }
        throw;
    }
}

void ComponentLifecycle::stop() noexcept {
    if (phase_ == Phase::Starting) {
        // A start callback may request shutdown before it has returned.
        phase_ = Phase::Stopping;
    } else if (phase_ == Phase::Running) {
        rollback();
    }
}

void ComponentLifecycle::rollback() noexcept {
    phase_ = Phase::Stopping;
    while (!started_.empty()) {
        auto* component = started_.back();
        started_.pop_back();
        try {
            component->stop();
            observability_.setComponentStatus(component->name, observability::ComponentState::Stopped);
        } catch (const std::exception& error) {
            observability_.setComponentStatus(component->name, observability::ComponentState::Failed, error.what());
        } catch (...) {
            observability_.setComponentStatus(component->name, observability::ComponentState::Failed, "unknown stop failure");
        }
    }
    phase_ = Phase::Stopped;
}

} // namespace service::assembly
