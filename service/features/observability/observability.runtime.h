#pragma once

#include <functional>
#include <memory>
#include <stdexcept>
#include <string>
#include <unordered_set>
#include <utility>
#include <vector>

#include <ruvia/web_worker.h>

#include "service/features/observability/observability.processor.h"

namespace service::observability {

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

    void add(Component component);

    template <typename Runtime>
    void addRuntime(std::string name, std::shared_ptr<Runtime> runtime, ruvia::web_worker_ref worker) {
        add(Component{
            .name = std::move(name),
            .start = [runtime, worker] {
                runtime->start(worker);
            },
            .stop = [runtime] {
                runtime->stop();
            } });
    }

    void start();

    void stop() noexcept;

  private:
    observability::RuntimeDiagnostics& observability_;
    std::vector<Component> components_;
    std::unordered_set<std::string> names_;
    std::vector<Component*> started_;
};

} // namespace service::observability
