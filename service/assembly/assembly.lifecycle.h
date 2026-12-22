#pragma once

#include <functional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

#include <ruvia/web_worker.h>

#include "service/features/observability/observability.processor.h"
#include "service/infra/logging/log.h"
#include "service/infra/worker/task_group.h"

namespace service::assembly {

struct Component {
    std::string name;
    std::vector<std::string> dependencies;
    std::function<void()> start;
    std::function<void()> stop;
};

class ComponentLifecycle final {
  public:
    explicit ComponentLifecycle(observability::RuntimeDiagnostics& observability)
        : observability_(observability) {}

    ComponentLifecycle(const ComponentLifecycle&) = delete;
    ComponentLifecycle& operator=(const ComponentLifecycle&) = delete;

    void add(Component component);

    template <typename Runtime>
    void addRuntime(std::string name, Runtime& runtime, ruvia::web_worker_ref worker, std::vector<std::string> dependencies) {
        infra::WorkerLaunch launch{
            .worker = std::move(worker),
            .fail = [&diagnostics = observability_, name](std::string_view reason) {
                diagnostics.setComponentStatus(name, observability::ComponentState::Failed, std::string(reason));
                LOG_ERROR << "Worker " << diagnostics.workerIndex() << " component " << name << ": " << reason;
            }
        };
        add(Component{
            .name = std::move(name),
            .dependencies = std::move(dependencies),
            .start = [&runtime, launch = std::move(launch)] {
                runtime.start(launch);
            },
            .stop = [&runtime] {
                runtime.stop();
            } });
    }

    void start();

    void stop() noexcept;

  private:
    void rollback() noexcept;

    enum class Phase { Registering,
                       Starting,
                       Running,
                       Stopping,
                       Stopped };
    Phase phase_ = Phase::Registering;
    observability::RuntimeDiagnostics& observability_;
    std::vector<Component> components_;
    std::unordered_set<std::string> names_;
    std::vector<Component*> started_;
};

} // namespace service::assembly
